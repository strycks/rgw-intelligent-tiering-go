// Package main tests CLI entrypoint subcommands, output isolation, and error propagation.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.1, §9.5, §11.2
// Key Invariant: Subcommands only write --out or into --out-dir; fail-closed on invalid input.
// Boundary: Simulator CLI integration tests.

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/artifact"
)

func createMinimalValidSetup(t *testing.T) (expPath, costPath, polPath string) {
	dir := t.TempDir()

	costData, err := os.ReadFile(filepath.Join("..", "..", "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	costPath = filepath.Join(dir, "cost.json")
	if err := os.WriteFile(costPath, costData, 0644); err != nil {
		t.Fatal(err)
	}

	polData, err := os.ReadFile(filepath.Join("..", "..", "examples", "base_policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	polPath = filepath.Join(dir, "policy.json")
	if err := os.WriteFile(polPath, polData, 0644); err != nil {
		t.Fatal(err)
	}

	tinyPath, err := filepath.Abs(filepath.Join("..", "..", "examples", "synthetic", "tiny.json"))
	if err != nil {
		t.Fatal(err)
	}

	expContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v2",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "day_seconds": 86400,
  "warmup_days": 2,
  "train_fraction": 0.6,
  "objective": {
    "minimize": "total_cost",
    "constraints": []
  },
  "alpha_grid": [0.5],
  "refine_rounds": 0,
  "refine_top": 1,
  "refine_points": 2,
  "theta_grid": {
    "min": 0.01,
    "max": 10.0,
    "rel_step": 0.1,
    "max_points": 200
  },
  "k_per_alpha": 1,
  "top_k": 1,
  "min_object_size_candidates": [0],
  "cd": {
    "restarts": 1,
    "max_rounds": 1,
    "seed": 101
  },
  "workers": 1,
  "max_objects": 50,
  "max_records": 1000,
  "max_records": 1000,
  "max_object_days": 100
}`, tinyPath, costPath, polPath)

	expPath = filepath.Join(dir, "experiment.json")
	if err := os.WriteFile(expPath, []byte(expContent), 0644); err != nil {
		t.Fatal(err)
	}

	return expPath, costPath, polPath
}

// TestU_PROP_02 verifies run fails immediately on non-empty out-dir and propose rejects stale proposed_policy.json.
// Spec: §11.2 U-PROP-02, §9.1, §9.5.
func TestU_PROP_02(t *testing.T) {
	expPath, _, polPath := createMinimalValidSetup(t)

	// 1. handleRun into non-empty directory must fail immediately
	nonEmptyDir := t.TempDir()
	canaryPath := filepath.Join(nonEmptyDir, "canary.txt")
	if err := os.WriteFile(canaryPath, []byte("pre-existing data"), 0644); err != nil {
		t.Fatal(err)
	}

	err := handleRun([]string{"--experiment", expPath, "--out-dir", nonEmptyDir})
	if err == nil {
		t.Fatal("expected handleRun to fail on non-empty directory, got nil")
	}
	if !strings.Contains(err.Error(), "not empty") {
		t.Errorf("expected error to mention 'not empty', got %q", err.Error())
	}
	// Verify canary file remains intact
	canaryBytes, err := os.ReadFile(canaryPath)
	if err != nil || string(canaryBytes) != "pre-existing data" {
		t.Errorf("canary file was modified or deleted")
	}

	// 2. handlePropose with infeasible input when out-dir already has proposed_policy.json must fail
	infeasibleDir := t.TempDir()
	stalePolPath := filepath.Join(infeasibleDir, "proposed_policy.json")
	if err := os.WriteFile(stalePolPath, []byte("{\"old\":\"policy\"}"), 0644); err != nil {
		t.Fatal(err)
	}

	infeasibleFull := artifact.FullData{
		Schema:      artifact.SchemaFullV2,
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Candidates: []artifact.CandidateB{
			{
				ID:        "cand_infeasible",
				Alpha:     0.5,
				Theta:     []float64{0.5},
				Feasible:  false,
				Violation: 10.0,
			},
		},
	}
	fullPath := filepath.Join(infeasibleDir, "full.json")
	if err := artifact.WriteJSON(fullPath, &infeasibleFull); err != nil {
		t.Fatal(err)
	}

	infExpContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v2",
  "trace": "trace.csv.gz",
  "cost": "cost.json",
  "base_policy": %q,
  "day_seconds": 86400,
  "warmup_days": 0,
  "train_fraction": 0.5,
  "objective": {"minimize": "total_cost", "constraints": []},
  "alpha_grid": [0.5],
  "refine_rounds": 0,
  "refine_top": 1,
  "refine_points": 2,
  "theta_grid": {"min": 0.01, "max": 10.0, "rel_step": 0.1, "max_points": 200},
  "k_per_alpha": 1,
  "top_k": 1,
  "min_object_size_candidates": [0],
  "cd": {"restarts": 1, "max_rounds": 1, "seed": 1},
  "workers": 1,
  "max_objects": 10,
  "max_records": 1000,
  "max_object_days": 10
}`, polPath)
	infExpPath := filepath.Join(infeasibleDir, "exp.json")
	if err := os.WriteFile(infExpPath, []byte(infExpContent), 0644); err != nil {
		t.Fatal(err)
	}

	err = handlePropose([]string{"--experiment", infExpPath, "--full", fullPath, "--out-dir", infeasibleDir})
	if err == nil {
		t.Fatal("expected handlePropose to fail on stale proposed_policy.json, got nil")
	}
	if !strings.Contains(err.Error(), "stale proposed_policy.json") {
		t.Errorf("expected error to mention 'stale proposed_policy.json', got: %v", err)
	}
}

// TestU_CLI_01 verifies that subcommands fail closed on unwritable outputs and corrupted inputs.
// Spec: §11.2 U-CLI-01.
func TestU_CLI_01(t *testing.T) {
	expPath, _, _ := createMinimalValidSetup(t)
	tmpDir := t.TempDir()

	// Create a regular file that blocks creation of a directory with the same path
	blockingFile := filepath.Join(tmpDir, "blocking_file")
	if err := os.WriteFile(blockingFile, []byte("blocker"), 0644); err != nil {
		t.Fatal(err)
	}
	unwritableOut := filepath.Join(blockingFile, "subfile.json")
	unwritableDir := filepath.Join(blockingFile, "subdir")

	// 1. Test unwritable output paths
	if err := handleOpt([]string{"--experiment", expPath, "--out", unwritableOut}); err == nil {
		t.Error("opt should fail when out path is unwritable")
	}
	if err := handleSweep([]string{"--experiment", expPath, "--opt", expPath, "--out", unwritableOut}); err == nil {
		t.Error("sweep should fail when out path is unwritable")
	}
	if err := handleSimulate([]string{"--experiment", expPath, "--sweep", expPath, "--opt", expPath, "--out", unwritableOut}); err == nil {
		t.Error("simulate should fail when out path is unwritable")
	}
	if err := handlePropose([]string{"--experiment", expPath, "--full", expPath, "--out-dir", unwritableDir}); err == nil {
		t.Error("propose should fail when out-dir is unwritable")
	}
	if err := handleReport([]string{"--run-dir", expPath, "--out", unwritableOut}); err == nil {
		t.Error("report should fail when out path is unwritable")
	}
	if err := handleGen([]string{"--config", expPath, "--out-dir", unwritableDir}); err == nil {
		t.Error("gen should fail when out-dir is unwritable")
	}
	if err := handleRun([]string{"--experiment", expPath, "--out-dir", unwritableDir}); err == nil {
		t.Error("run should fail when out-dir is unwritable")
	}

	// 2. Test corrupted input JSON files
	corruptJSONPath := filepath.Join(tmpDir, "corrupted.json")
	if err := os.WriteFile(corruptJSONPath, []byte("NOT_A_VALID_JSON{{{"), 0644); err != nil {
		t.Fatal(err)
	}

	validOut := filepath.Join(tmpDir, "valid_out.json")
	if err := handleOpt([]string{"--experiment", corruptJSONPath, "--out", validOut}); err == nil {
		t.Error("opt should fail on corrupt experiment JSON")
	}
	if _, err := os.Stat(validOut); err == nil {
		t.Errorf("no output file should be created on error: %s", validOut)
	}

	if err := handleGen([]string{"--config", corruptJSONPath, "--out-dir", filepath.Join(tmpDir, "gen_out")}); err == nil {
		t.Error("gen should fail on corrupt config JSON")
	}
}

// TestU_CLI_02 verifies that subcommands do not write or modify files outside their specified output targets.
// Spec: §11.2 U-CLI-02.
func TestU_CLI_02(t *testing.T) {
	expPath, _, _ := createMinimalValidSetup(t)
	runDir := t.TempDir()

	// Snapshot files before
	beforeFiles := make(map[string]bool)
	_ = filepath.Walk(runDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			beforeFiles[path] = true
		}
		return nil
	})

	outDir := filepath.Join(runDir, "run_output")
	if err := handleRun([]string{"--experiment", expPath, "--out-dir", outDir, "--run-id", "RUN_CLI_02"}); err != nil {
		t.Fatalf("handleRun failed: %v", err)
	}

	// Check files after
	_ = filepath.Walk(runDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			rel, _ := filepath.Rel(runDir, path)
			if !strings.HasPrefix(rel, "run_output") {
				if !beforeFiles[path] {
					t.Errorf("subcommand wrote file outside out-dir: %s", path)
				}
			}
		}
		return nil
	})
}
