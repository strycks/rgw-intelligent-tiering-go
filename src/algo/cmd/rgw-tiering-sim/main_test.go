// SPDX-License-Identifier: LGPL-2.1-or-later

// Package main tests CLI entrypoint subcommands, output isolation, and error propagation.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.1, §9.5, §11.2, docs/PLANS/algo/FIX_v2.md §5.3, §10.3
// Key Invariant: Subcommands only write --out or into --out-dir; fail-closed on invalid input.
// Boundary: Simulator CLI integration tests.

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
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
  "schema": "rgw-tiering-algo/experiment/v3",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096}
  ],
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
  "cd": {
    "restarts": 1,
    "max_rounds": 1,
    "seed": 101
  },
  "workers": 1,
  "max_objects": 50,
  "max_records": 50000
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
		Schema:      artifact.SchemaFullV3,
		Category:    artifact.Category{Name: "4KiB", SizeBytes: 4096},
		Tiers:       []string{"STANDARD", "COLD"},
		InitialTier: "STANDARD",
		Windows:     artifact.OPTWindows{TrainStart: 0, Split: 5, End: 10},
		Candidates: []artifact.CandidateB{
			{
				ID:                 artifact.FormatCandidateID(0.5, []float64{0.5}, 0),
				Alpha:              0.5,
				Theta:              []float64{0.5},
				MinObjectSizeBytes: 0,
				IsBaseline:         true,
				Feasible:           false,
				Violation:          10.0,
				Train:              artifact.WindowMetrics{Total: 100, ColdAccessRatio: []float64{0.1}},
				Test:               artifact.WindowMetrics{Total: 50, ColdAccessRatio: []float64{0.1}},
				LayerA: artifact.LayerAMetrics{
					Train: artifact.WindowMetrics{Total: 100, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.8, 0.2}},
					Test:  artifact.WindowMetrics{Total: 50, ColdAccessRatio: []float64{0.1}, TierFraction: []float64{0.8, 0.2}},
				},
				JobsByPath: map[string]int64{"recalc": 1},
				ByClass:    map[string]artifact.ClassWindowMetrics{},
			},
		},
	}
	fullPath := filepath.Join(infeasibleDir, "full.json")
	if err := artifact.WriteJSON(fullPath, &infeasibleFull); err != nil {
		t.Fatal(err)
	}

	infExpContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v3",
  "trace": "trace.csv.gz",
  "cost": "cost.json",
  "base_policy": %q,
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096}
  ],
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
  "cd": {"restarts": 1, "max_rounds": 1, "seed": 1},
  "workers": 1,
  "max_objects": 10,
  "max_records": 1000
}`, polPath)
	infExpPath := filepath.Join(infeasibleDir, "exp.json")
	if err := os.WriteFile(infExpPath, []byte(infExpContent), 0644); err != nil {
		t.Fatal(err)
	}

	err = handlePropose([]string{"--experiment", infExpPath, "--category", "4KiB", "--full", fullPath, "--out-dir", infeasibleDir})
	if err == nil {
		t.Fatal("expected handlePropose to fail on stale proposed_policy.json, got nil")
	}
	if !strings.Contains(err.Error(), "stale proposed_policy.json") {
		t.Errorf("expected error to mention 'stale proposed_policy.json', got: %v", err)
	}
}

var (
	builtBinOnce sync.Once
	builtBinPath string
	builtBinErr  error
)

func getBuiltBinary(t *testing.T) string {
	t.Helper()
	builtBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "rgw-tiering-sim-bin-*")
		if err != nil {
			builtBinErr = err
			return
		}
		bin := filepath.Join(dir, "rgw-tiering-sim")
		cmd := exec.Command("go", "build", "-o", bin, ".")
		cmd.Dir = "."
		out, err := cmd.CombinedOutput()
		if err != nil {
			builtBinErr = fmt.Errorf("go build failed: %v\noutput: %s", err, string(out))
			return
		}
		builtBinPath = bin
	})
	if builtBinErr != nil {
		t.Fatalf("build binary: %v", builtBinErr)
	}
	return builtBinPath
}

type fsSnapshot struct {
	dirs  map[string]bool
	files map[string]string // relPath -> sha256
}

func takeFSSnapshot(t *testing.T, root string) fsSnapshot {
	t.Helper()
	snap := fsSnapshot{
		dirs:  make(map[string]bool),
		files: make(map[string]string),
	}
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if info.IsDir() {
			snap.dirs[rel] = true
		} else {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			h := sha256.Sum256(data)
			snap.files[rel] = hex.EncodeToString(h[:])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("takeFSSnapshot on %s failed: %v", root, err)
	}
	return snap
}

type cliPipelineSetup struct {
	rootDir    string
	bin        string
	tinyConfig string
	traceDir   string
	costPath   string
	polPath    string
	expPath    string
	optPath    string
	sweepPath  string
	fullPath   string
	propDir    string
	runDir     string
}

func setupCLIPipeline(t *testing.T) *cliPipelineSetup {
	t.Helper()
	bin := getBuiltBinary(t)
	rootDir := t.TempDir()

	tinyPath, err := filepath.Abs(filepath.Join("..", "..", "examples", "synthetic", "tiny.json"))
	if err != nil {
		t.Fatal(err)
	}

	costData, err := os.ReadFile(filepath.Join("..", "..", "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	costPath := filepath.Join(rootDir, "cost.json")
	if err := os.WriteFile(costPath, costData, 0644); err != nil {
		t.Fatal(err)
	}

	polData, err := os.ReadFile(filepath.Join("..", "..", "examples", "base_policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	polPath := filepath.Join(rootDir, "policy.json")
	if err := os.WriteFile(polPath, polData, 0644); err != nil {
		t.Fatal(err)
	}

	// 1. gen
	traceDir := filepath.Join(rootDir, "trace")
	cmdGen := exec.Command(bin, "gen", "--config", tinyPath, "--out-dir", traceDir)
	if out, err := cmdGen.CombinedOutput(); err != nil {
		t.Fatalf("gen failed: %v\noutput: %s", err, string(out))
	}
	tracePath := filepath.Join(traceDir, "trace.csv.gz")

	// 2. experiment inline
	expContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v3",
  "trace": %q,
  "cost": %q,
  "base_policy": %q,
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096}
  ],
  "warmup_days": 2,
  "train_fraction": 0.5,
  "objective": {"minimize": "total_cost", "constraints": []},
  "alpha_grid": [0.3, 0.5],
  "refine_rounds": 0,
  "refine_top": 2,
  "refine_points": 2,
  "theta_grid": {"min": 0.1, "max": 2.0, "rel_step": 1.0, "max_points": 32},
  "k_per_alpha": 2,
  "top_k": 2,
  "cd": {"restarts": 1, "max_rounds": 1, "seed": 7},
  "workers": 1,
  "max_objects": 50,
  "max_records": 50000
}`, tracePath, costPath, polPath)
	expPath := filepath.Join(rootDir, "experiment.json")
	if err := os.WriteFile(expPath, []byte(expContent), 0644); err != nil {
		t.Fatal(err)
	}

	// 3. opt
	optPath := filepath.Join(rootDir, "opt.json")
	cmdOpt := exec.Command(bin, "opt", "--experiment", expPath, "--category", "4KiB", "--out", optPath)
	if out, err := cmdOpt.CombinedOutput(); err != nil {
		t.Fatalf("opt failed: %v\noutput: %s", err, string(out))
	}

	// 4. sweep
	sweepPath := filepath.Join(rootDir, "sweep.json")
	cmdSweep := exec.Command(bin, "sweep", "--experiment", expPath, "--category", "4KiB", "--opt", optPath, "--out", sweepPath)
	if out, err := cmdSweep.CombinedOutput(); err != nil {
		t.Fatalf("sweep failed: %v\noutput: %s", err, string(out))
	}

	// 5. simulate
	fullPath := filepath.Join(rootDir, "full.json")
	cmdSim := exec.Command(bin, "simulate", "--experiment", expPath, "--category", "4KiB", "--sweep", sweepPath, "--opt", optPath, "--out", fullPath)
	if out, err := cmdSim.CombinedOutput(); err != nil {
		t.Fatalf("simulate failed: %v\noutput: %s", err, string(out))
	}

	// 6. propose
	propDir := filepath.Join(rootDir, "proposal")
	cmdProp := exec.Command(bin, "propose", "--experiment", expPath, "--category", "4KiB", "--full", fullPath, "--out-dir", propDir)
	if out, err := cmdProp.CombinedOutput(); err != nil {
		t.Fatalf("propose failed: %v\noutput: %s", err, string(out))
	}

	// 7. run (for report input)
	runDir := filepath.Join(rootDir, "run")
	cmdRun := exec.Command(bin, "run", "--experiment", expPath, "--out-dir", runDir, "--run-id", "RUN_PREP")
	if out, err := cmdRun.CombinedOutput(); err != nil {
		t.Fatalf("run failed: %v\noutput: %s", err, string(out))
	}

	return &cliPipelineSetup{
		rootDir:    rootDir,
		bin:        bin,
		tinyConfig: tinyPath,
		traceDir:   traceDir,
		costPath:   costPath,
		polPath:    polPath,
		expPath:    expPath,
		optPath:    optPath,
		sweepPath:  sweepPath,
		fullPath:   fullPath,
		propDir:    propDir,
		runDir:     runDir,
	}
}

// TestU_CLI_01 verifies that subcommands fail closed on unwritable outputs and corrupted inputs per FIX_v3 §9.3.
// Spec: §11.2 U-CLI-01, FIX_v3 §9.3.
func TestU_CLI_01(t *testing.T) {
	setup := setupCLIPipeline(t)
	bin := setup.bin

	blockerFile := filepath.Join(setup.rootDir, "blocker_regular_file")
	if err := os.WriteFile(blockerFile, []byte("i_am_a_file"), 0644); err != nil {
		t.Fatal(err)
	}
	unwritableChild := filepath.Join(blockerFile, "child_output")

	type subcmdCase struct {
		name string
		args []string
	}

	cases := []subcmdCase{
		{
			name: "gen",
			args: []string{"gen", "--config", setup.tinyConfig, "--out-dir", unwritableChild},
		},
		{
			name: "opt",
			args: []string{"opt", "--experiment", setup.expPath, "--category", "4KiB", "--out", unwritableChild},
		},
		{
			name: "sweep",
			args: []string{"sweep", "--experiment", setup.expPath, "--category", "4KiB", "--opt", setup.optPath, "--out", unwritableChild},
		},
		{
			name: "simulate",
			args: []string{"simulate", "--experiment", setup.expPath, "--category", "4KiB", "--sweep", setup.sweepPath, "--opt", setup.optPath, "--out", unwritableChild},
		},
		{
			name: "propose",
			args: []string{"propose", "--experiment", setup.expPath, "--category", "4KiB", "--full", setup.fullPath, "--out-dir", unwritableChild},
		},
		{
			name: "report",
			args: []string{"report", "--run-dir", setup.runDir, "--out", unwritableChild},
		},
		{
			name: "run",
			args: []string{"run", "--experiment", setup.expPath, "--out-dir", unwritableChild, "--run-id", "RUN_FAIL"},
		},
	}

	for _, sc := range cases {
		t.Run(sc.name, func(t *testing.T) {
			snapBefore := takeFSSnapshot(t, setup.rootDir)

			cmd := exec.Command(bin, sc.args...)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			err := cmd.Run()
			if err == nil {
				t.Fatalf("expected subcommand %s to fail with exit != 0, got success", sc.name)
			}

			errStr := strings.TrimRight(stderr.String(), "\r\n")
			lines := strings.Split(errStr, "\n")
			if len(lines) != 1 {
				t.Fatalf("expected exactly 1 line of stderr for %s, got %d lines:\n%s", sc.name, len(lines), errStr)
			}
			expectedPrefix := "error: " + sc.name
			if !strings.HasPrefix(lines[0], expectedPrefix) {
				t.Errorf("stderr line does not start with %q: %s", expectedPrefix, lines[0])
			}
			if !strings.Contains(lines[0], unwritableChild) {
				t.Errorf("stderr line does not contain out path %q: %s", unwritableChild, lines[0])
			}

			snapAfter := takeFSSnapshot(t, setup.rootDir)
			if !compareSnapshots(t, snapBefore, snapAfter) {
				t.Errorf("filesystem tree modified after failed subcommand %s", sc.name)
			}
		})
	}

	// Case: opt --category nope -> exit != 0
	t.Run("opt_unknown_category", func(t *testing.T) {
		dummyOut := filepath.Join(setup.rootDir, "dummy_opt_out.json")
		cmd := exec.Command(bin, "opt", "--experiment", setup.expPath, "--category", "nope", "--out", dummyOut)
		if err := cmd.Run(); err == nil {
			t.Fatalf("expected opt with unknown category to fail, got success")
		}
		if _, statErr := os.Stat(dummyOut); statErr == nil {
			t.Errorf("out file must not be created on error")
		}
	})

	// Case: simulate with sweep.json cut in half -> exit != 0
	t.Run("simulate_truncated_sweep", func(t *testing.T) {
		sweepRaw, err := os.ReadFile(setup.sweepPath)
		if err != nil {
			t.Fatal(err)
		}
		truncSweepPath := filepath.Join(setup.rootDir, "truncated_sweep.json")
		if err := os.WriteFile(truncSweepPath, sweepRaw[:len(sweepRaw)/2], 0644); err != nil {
			t.Fatal(err)
		}
		dummyOut := filepath.Join(setup.rootDir, "dummy_sim_out.json")
		cmd := exec.Command(bin, "simulate", "--experiment", setup.expPath, "--category", "4KiB",
			"--sweep", truncSweepPath, "--opt", setup.optPath, "--out", dummyOut)
		if err := cmd.Run(); err == nil {
			t.Fatalf("expected simulate with truncated sweep to fail, got success")
		}
		if _, statErr := os.Stat(dummyOut); statErr == nil {
			t.Errorf("out file must not be created on error")
		}
	})
}

// TestU_CLI_02 verifies that subcommands do not write or modify files outside their specified output targets per FIX_v3 §9.3.
// Spec: §11.2 U-CLI-02, FIX_v3 §9.3.
func TestU_CLI_02(t *testing.T) {
	setup := setupCLIPipeline(t)
	bin := setup.bin

	type validSubcmd struct {
		name    string
		outPath string
		isDir   bool
		args    func(out string) []string
	}

	subcmds := []validSubcmd{
		{
			name:    "gen",
			outPath: filepath.Join(setup.rootDir, "target_gen"),
			isDir:   true,
			args: func(out string) []string {
				return []string{"gen", "--config", setup.tinyConfig, "--out-dir", out}
			},
		},
		{
			name:    "opt",
			outPath: filepath.Join(setup.rootDir, "target_opt.json"),
			isDir:   false,
			args: func(out string) []string {
				return []string{"opt", "--experiment", setup.expPath, "--category", "4KiB", "--out", out}
			},
		},
		{
			name:    "sweep",
			outPath: filepath.Join(setup.rootDir, "target_sweep.json"),
			isDir:   false,
			args: func(out string) []string {
				return []string{"sweep", "--experiment", setup.expPath, "--category", "4KiB", "--opt", setup.optPath, "--out", out}
			},
		},
		{
			name:    "simulate",
			outPath: filepath.Join(setup.rootDir, "target_full.json"),
			isDir:   false,
			args: func(out string) []string {
				return []string{"simulate", "--experiment", setup.expPath, "--category", "4KiB", "--sweep", setup.sweepPath, "--opt", setup.optPath, "--out", out}
			},
		},
		{
			name:    "propose",
			outPath: filepath.Join(setup.rootDir, "target_propose"),
			isDir:   true,
			args: func(out string) []string {
				return []string{"propose", "--experiment", setup.expPath, "--category", "4KiB", "--full", setup.fullPath, "--out-dir", out}
			},
		},
		{
			name:    "recency",
			outPath: filepath.Join(setup.rootDir, "target_recency.json"),
			isDir:   false,
			args: func(out string) []string {
				return []string{"recency", "--experiment", setup.expPath, "--category", "4KiB", "--opt", setup.optPath, "--out", out}
			},
		},
		{
			name:    "report",
			outPath: filepath.Join(setup.rootDir, "target_report.md"),
			isDir:   false,
			args: func(out string) []string {
				return []string{"report", "--run-dir", setup.runDir, "--out", out}
			},
		},
		{
			name:    "run",
			outPath: filepath.Join(setup.rootDir, "target_run"),
			isDir:   true,
			args: func(out string) []string {
				return []string{"run", "--experiment", setup.expPath, "--out-dir", out, "--run-id", "RUN_TARGET"}
			},
		},
	}

	for _, sc := range subcmds {
		t.Run(sc.name, func(t *testing.T) {
			snapBefore := takeFSSnapshot(t, setup.rootDir)

			cmdArgs := sc.args(sc.outPath)
			cmd := exec.Command(bin, cmdArgs...)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("subcommand %s failed: %v\noutput: %s", sc.name, err, string(out))
			}

			snapAfter := takeFSSnapshot(t, setup.rootDir)

			targetRel, err := filepath.Rel(setup.rootDir, sc.outPath)
			if err != nil {
				t.Fatalf("filepath.Rel failed: %v", err)
			}

			// Check all added or modified files are strictly within target
			for f := range snapAfter.files {
				if _, exists := snapBefore.files[f]; !exists {
					// New file: must match targetRel exactly or be under targetRel/
					if sc.isDir {
						if !strings.HasPrefix(f, targetRel+string(filepath.Separator)) {
							t.Errorf("subcommand %s added file outside out-dir: %s (target=%s)", sc.name, f, targetRel)
						}
					} else {
						if f != targetRel {
							t.Errorf("subcommand %s added file other than --out: %s (target=%s)", sc.name, f, targetRel)
						}
					}
				} else if snapBefore.files[f] != snapAfter.files[f] {
					t.Errorf("subcommand %s modified pre-existing file: %s", sc.name, f)
				}
			}

			// Check no pre-existing files were deleted
			for f := range snapBefore.files {
				if _, exists := snapAfter.files[f]; !exists {
					t.Errorf("subcommand %s deleted pre-existing file: %s", sc.name, f)
				}
			}

			// Check added directories are strictly targetRel or under targetRel/
			for d := range snapAfter.dirs {
				if !snapBefore.dirs[d] {
					if !strings.HasPrefix(d, targetRel) {
						t.Errorf("subcommand %s created directory outside target: %s", sc.name, d)
					}
				}
			}
		})
	}
}

func compareSnapshots(t *testing.T, s1, s2 fsSnapshot) bool {
	t.Helper()
	if len(s1.dirs) != len(s2.dirs) || len(s1.files) != len(s2.files) {
		return false
	}
	for d := range s1.dirs {
		if !s2.dirs[d] {
			return false
		}
	}
	for f, h1 := range s1.files {
		if h2, ok := s2.files[f]; !ok || h1 != h2 {
			return false
		}
	}
	return true
}

// TestU_CAT_01 verifies independent size category pipelines and determinism per FIX_v2 §10.3.
func TestU_CAT_01(t *testing.T) {
	dir := t.TempDir()

	costData, err := os.ReadFile(filepath.Join("..", "..", "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	costPath := filepath.Join(dir, "cost.json")
	if err := os.WriteFile(costPath, costData, 0644); err != nil {
		t.Fatal(err)
	}

	polData, err := os.ReadFile(filepath.Join("..", "..", "examples", "base_policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	polPath := filepath.Join(dir, "policy.json")
	if err := os.WriteFile(polPath, polData, 0644); err != nil {
		t.Fatal(err)
	}

	tinyPath, err := filepath.Abs(filepath.Join("..", "..", "examples", "synthetic", "tiny.json"))
	if err != nil {
		t.Fatal(err)
	}

	expContentOrderA := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v3",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096},
    {"name": "1MiB", "size_bytes": 1048576},
    {"name": "1GiB", "size_bytes": 1073741824}
  ],
  "warmup_days": 2,
  "train_fraction": 0.6,
  "objective": {
    "minimize": "total_cost",
    "constraints": []
  },
  "alpha_grid": [0.3, 0.6],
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
  "cd": {
    "restarts": 1,
    "max_rounds": 1,
    "seed": 101
  },
  "workers": 1,
  "max_objects": 50,
  "max_records": 50000
}`, tinyPath, costPath, polPath)

	expPathA := filepath.Join(dir, "experimentA.json")
	if err := os.WriteFile(expPathA, []byte(expContentOrderA), 0644); err != nil {
		t.Fatal(err)
	}

	outDirA := filepath.Join(dir, "runA")
	if err := handleRun([]string{"--experiment", expPathA, "--out-dir", outDirA, "--run-id", "RUN_CAT_TEST"}); err != nil {
		t.Fatalf("handleRun A failed: %v", err)
	}

	// 1. Check categories/ directory has exactly 3 folders matching names
	catNames := []string{"4KiB", "1MiB", "1GiB"}
	catSizes := map[string]int64{"4KiB": 4096, "1MiB": 1048576, "1GiB": 1073741824}

	entries, err := os.ReadDir(filepath.Join(outDirA, "categories"))
	if err != nil {
		t.Fatalf("read categories dir: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected 3 category directories, got %d", len(entries))
	}
	for _, e := range entries {
		if catSizes[e.Name()] <= 0 {
			t.Errorf("unexpected category directory %s", e.Name())
		}
	}

	// 2. Check each artifact has matching Category {name, size_bytes}
	for _, name := range catNames {
		expectedSize := catSizes[name]
		cDir := filepath.Join(outDirA, "categories", name)

		var opt artifact.OPTData
		if err := artifact.ReadJSON(filepath.Join(cDir, "opt.json"), &opt, artifact.SchemaOptV3); err != nil {
			t.Fatalf("read opt [%s]: %v", name, err)
		}
		if opt.Category.Name != name || opt.Category.SizeBytes != expectedSize {
			t.Errorf("opt [%s] category mismatch: got %+v", name, opt.Category)
		}

		var sweep artifact.SweepData
		if err := artifact.ReadJSON(filepath.Join(cDir, "sweep.json"), &sweep, artifact.SchemaSweepV3); err != nil {
			t.Fatalf("read sweep [%s]: %v", name, err)
		}
		if sweep.Category.Name != name || sweep.Category.SizeBytes != expectedSize {
			t.Errorf("sweep [%s] category mismatch: got %+v", name, sweep.Category)
		}

		var full artifact.FullData
		if err := artifact.ReadJSON(filepath.Join(cDir, "full.json"), &full, artifact.SchemaFullV3); err != nil {
			t.Fatalf("read full [%s]: %v", name, err)
		}
		if full.Category.Name != name || full.Category.SizeBytes != expectedSize {
			t.Errorf("full [%s] category mismatch: got %+v", name, full.Category)
		}

		var prop artifact.ProposalData
		if err := artifact.ReadJSON(filepath.Join(cDir, "proposal.json"), &prop, artifact.SchemaProposalV2); err != nil {
			t.Fatalf("read proposal [%s]: %v", name, err)
		}
		if prop.Category.Name != name || prop.Category.SizeBytes != expectedSize {
			t.Errorf("proposal [%s] category mismatch: got %+v", name, prop.Category)
		}
	}

	// 3. Check ds.Objects[*].Size for each category = that size (checked through the internal function loadAndAggregateDataset)
	expA, err := config.Load(expPathA)
	if err != nil {
		t.Fatal(err)
	}
	expA.ResolvedTrace = filepath.Join(outDirA, "trace", "trace.csv.gz")
	for _, name := range catNames {
		expectedSize := catSizes[name]
		ds, err := loadAndAggregateDataset(expA, expectedSize)
		if err != nil {
			t.Fatalf("loadAndAggregateDataset [%s]: %v", name, err)
		}
		for i, obj := range ds.Objects {
			if obj.Size != expectedSize {
				t.Fatalf("category %s obj[%d] size %d != %d", name, i, obj.Size, expectedSize)
			}
		}
	}

	// 4. Payback rows = 3 * number of demotion tier pairs
	var pb artifact.PaybackData
	if err := artifact.ReadJSON(filepath.Join(outDirA, "payback.json"), &pb, artifact.SchemaPaybackV2); err != nil {
		t.Fatalf("read payback: %v", err)
	}
	// With 3 tiers (STANDARD, COLD, GLACIER), pairs are (STANDARD->COLD, STANDARD->GLACIER, COLD->GLACIER) = 3 pairs
	expectedPbRows := 3 * 3
	if len(pb.Rows) != expectedPbRows {
		t.Fatalf("payback rows count: got %d, want %d", len(pb.Rows), expectedPbRows)
	}

	// 5. Reorder categories in experiment: byte-identical category artifacts
	expContentOrderB := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v3",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "size_categories": [
    {"name": "1GiB", "size_bytes": 1073741824},
    {"name": "4KiB", "size_bytes": 4096},
    {"name": "1MiB", "size_bytes": 1048576}
  ],
  "warmup_days": 2,
  "train_fraction": 0.6,
  "objective": {
    "minimize": "total_cost",
    "constraints": []
  },
  "alpha_grid": [0.3, 0.6],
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
  "cd": {
    "restarts": 1,
    "max_rounds": 1,
    "seed": 101
  },
  "workers": 1,
  "max_objects": 50,
  "max_records": 50000
}`, tinyPath, costPath, polPath)

	expPathB := filepath.Join(dir, "experimentB.json")
	if err := os.WriteFile(expPathB, []byte(expContentOrderB), 0644); err != nil {
		t.Fatal(err)
	}

	outDirB := filepath.Join(dir, "runB")
	if err := handleRun([]string{"--experiment", expPathB, "--out-dir", outDirB, "--run-id", "RUN_CAT_TEST"}); err != nil {
		t.Fatalf("handleRun B failed: %v", err)
	}

	// Compare each category's artifacts byte-for-byte between Run A and Run B
	for _, name := range catNames {
		for _, artFile := range []string{"opt.json", "sweep.json", "full.json", "proposal.json"} {
			bA, err := os.ReadFile(filepath.Join(outDirA, "categories", name, artFile))
			if err != nil {
				t.Fatalf("read A %s/%s: %v", name, artFile, err)
			}
			bB, err := os.ReadFile(filepath.Join(outDirB, "categories", name, artFile))
			if err != nil {
				t.Fatalf("read B %s/%s: %v", name, artFile, err)
			}
			if !bytes.Equal(bA, bB) {
				t.Fatalf("category %s artifact %s is not byte-identical across category orderings", name, artFile)
			}
		}
	}
}

// TestU_MAN_01 verifies absolute input paths in manifest and fail-closed error on unreadable input per FIX_v2 §7.5, §10.3.
func TestU_MAN_01(t *testing.T) {
	tmpDir := t.TempDir()

	costData, err := os.ReadFile(filepath.Join("..", "..", "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "cost.json"), costData, 0644); err != nil {
		t.Fatal(err)
	}

	polData, err := os.ReadFile(filepath.Join("..", "..", "examples", "base_policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "policy.json"), polData, 0644); err != nil {
		t.Fatal(err)
	}

	csvContent := "object_id,class,y_0,y_1\nobj_0000001,decay,2,1\nobj_0000002,steady,1,0\n"
	csvBytes := []byte(csvContent)
	h := sha256.Sum256(csvBytes)
	shaHex := hex.EncodeToString(h[:])
	metaJSON := fmt.Sprintf(`{"schema":"rgw-tiering-algo/trace/v2","source":"test","n_days":2,"n_objects":2,"trace_sha256":"%s"}`, shaHex)

	if err := os.WriteFile(filepath.Join(tmpDir, "trace.csv"), csvBytes, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "trace.meta.json"), []byte(metaJSON), 0644); err != nil {
		t.Fatal(err)
	}

	expContent := `{
  "schema": "rgw-tiering-algo/experiment/v3",
  "trace": "trace.csv",
  "cost": "cost.json",
  "base_policy": "policy.json",
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096}
  ],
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
  "cd": {"restarts": 1, "max_rounds": 1, "seed": 1},
  "workers": 1,
  "max_objects": 10,
  "max_records": 1000
}`
	if err := os.WriteFile(filepath.Join(tmpDir, "experiment.json"), []byte(expContent), 0644); err != nil {
		t.Fatal(err)
	}

	outDir1 := filepath.Join(tmpDir, "out1")

	origCwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(origCwd)

	if err := os.Chdir(tmpDir); err != nil {
		t.Fatal(err)
	}

	if err := handleRun([]string{"--experiment", "experiment.json", "--out-dir", outDir1, "--run-id", "RUN_MAN_01"}); err != nil {
		t.Fatalf("handleRun 1 failed: %v", err)
	}

	var man artifact.ManifestData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "manifest.json"), &man, artifact.SchemaManifestV3); err != nil {
		t.Fatalf("read manifest: %v", err)
	}

	for k, item := range man.Inputs {
		if !filepath.IsAbs(item.Path) {
			t.Errorf("manifest input %s path %q is not absolute", k, item.Path)
		}
		expectedSHA, err := trace.FileSHA256(item.Path)
		if err != nil {
			t.Fatalf("hash %s: %v", item.Path, err)
		}
		if item.SHA256 != expectedSHA {
			t.Errorf("manifest input %s sha %s != expected %s", k, item.SHA256, expectedSHA)
		}
	}

	// 2. Unreadable cost file
	if os.Geteuid() != 0 {
		costFile := filepath.Join(tmpDir, "cost.json")
		if err := os.Chmod(costFile, 0000); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(costFile, 0644)

		outDir2 := filepath.Join(tmpDir, "out2")
		err = handleRun([]string{"--experiment", "experiment.json", "--out-dir", outDir2, "--run-id", "RUN_MAN_02"})
		if err == nil {
			t.Fatal("expected handleRun to fail on unreadable cost file, got nil")
		}
		if _, statErr := os.Stat(filepath.Join(outDir2, "manifest.json")); statErr == nil {
			t.Fatal("manifest.json must not exist on failed run")
		}
	}
}

// TestU_LOG_01 verifies run logs report the full window from train start and real pair counts per FIX_v3 §9.1.
// Spec: §9.1 U-LOG-01, §8.2.
func TestU_LOG_01(t *testing.T) {
	dir := t.TempDir()

	costData, err := os.ReadFile(filepath.Join("..", "..", "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	costPath := filepath.Join(dir, "cost.json")
	if err := os.WriteFile(costPath, costData, 0644); err != nil {
		t.Fatal(err)
	}

	polData, err := os.ReadFile(filepath.Join("..", "..", "examples", "base_policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	polPath := filepath.Join(dir, "policy.json")
	if err := os.WriteFile(polPath, polData, 0644); err != nil {
		t.Fatal(err)
	}

	tinyPath, err := filepath.Abs(filepath.Join("..", "..", "examples", "synthetic", "tiny.json"))
	if err != nil {
		t.Fatal(err)
	}

	expContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v3",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096}
  ],
  "warmup_days": 2,
  "train_fraction": 0.5,
  "objective": {
    "minimize": "total_cost",
    "constraints": []
  },
  "alpha_grid": [0.3, 0.5],
  "refine_rounds": 0,
  "refine_top": 2,
  "refine_points": 2,
  "theta_grid": {
    "min": 0.1,
    "max": 2.0,
    "rel_step": 1.0,
    "max_points": 32
  },
  "k_per_alpha": 2,
  "top_k": 2,
  "cd": {
    "restarts": 1,
    "max_rounds": 1,
    "seed": 7
  },
  "workers": 1,
  "max_objects": 50,
  "max_records": 50000
}`, tinyPath, costPath, polPath)

	expPath := filepath.Join(dir, "experiment.json")
	if err := os.WriteFile(expPath, []byte(expContent), 0644); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(dir, "out")
	if err := handleRun([]string{"--experiment", expPath, "--out-dir", outDir, "--run-id", "RUN_LOG_01"}); err != nil {
		t.Fatalf("handleRun failed: %v", err)
	}

	// Read opt.json to get S and E
	var optData artifact.OPTData
	if err := artifact.ReadJSON(filepath.Join(outDir, "categories", "4KiB", "opt.json"), &optData, artifact.SchemaOptV3); err != nil {
		t.Fatalf("read opt.json: %v", err)
	}
	s := optData.Windows.Split
	e := optData.Windows.End

	// Read opt.log
	optLogBytes, err := os.ReadFile(filepath.Join(outDir, "logs", "4KiB", "opt.log"))
	if err != nil {
		t.Fatalf("read opt.log: %v", err)
	}
	expectedOptWin := fmt.Sprintf("windows: train=[2,%d) test=[%d,%d) full=[2,%d)", s, s, e, e)
	if !strings.Contains(string(optLogBytes), expectedOptWin) {
		t.Errorf("opt.log expected %q, got:\n%s", expectedOptWin, string(optLogBytes))
	}

	// Read sweep.json
	var sweepData artifact.SweepData
	if err := artifact.ReadJSON(filepath.Join(outDir, "categories", "4KiB", "sweep.json"), &sweepData, artifact.SchemaSweepV3); err != nil {
		t.Fatalf("read sweep.json: %v", err)
	}

	// Read sweep.log
	swLogBytes, err := os.ReadFile(filepath.Join(outDir, "logs", "4KiB", "sweep.log"))
	if err != nil {
		t.Fatalf("read sweep.log: %v", err)
	}
	swLogStr := string(swLogBytes)

	hasPositivePairsTrain := false
	for _, a := range sweepData.Alphas {
		if a.Counts.PairsTrain > 0 {
			hasPositivePairsTrain = true
		}
		expectedPairs := fmt.Sprintf("alpha=%.6g records_train=%d records_test=%d pairs_train=%d pairs_test=%d",
			a.Alpha, a.Counts.RecordsTrain, a.Counts.RecordsTest, a.Counts.PairsTrain, a.Counts.PairsTest)
		if !strings.Contains(swLogStr, expectedPairs) {
			t.Errorf("sweep.log missing expected pairs %q", expectedPairs)
		}
	}
	if !hasPositivePairsTrain {
		t.Errorf("expected at least one alpha with pairs_train > 0")
	}
}

// TestU_CLI_03 tests recency CLI subcommand and run flag per PLAN_v1 §3.2, §3.3, §3.5:
// 1. run with default flags produces recency.json
// 2. recency subcommand with same experiment/opt produces byte-identical output
// 3. invalid --recency-idle-days length fails run before creating any files in out-dir
func TestU_CLI_03(t *testing.T) {
	expPath, _, _ := createMinimalValidSetup(t)
	outDir := filepath.Join(t.TempDir(), "run_rec")

	if err := handleRun([]string{"--experiment", expPath, "--out-dir", outDir, "--run-id", "RUN_REC_01"}); err != nil {
		t.Fatalf("handleRun failed: %v", err)
	}

	runRecPath := filepath.Join(outDir, "categories", "4KiB", "recency.json")
	runRecBytes, err := os.ReadFile(runRecPath)
	if err != nil {
		t.Fatalf("read run recency.json: %v", err)
	}

	// Subcommand recency with matching parameters
	optPath := filepath.Join(outDir, "categories", "4KiB", "opt.json")
	tracePath := filepath.Join(outDir, "trace", "trace.csv.gz")
	cmdRecPath := filepath.Join(t.TempDir(), "cmd_recency.json")

	if err := handleRecency([]string{
		"--experiment", expPath,
		"--category", "4KiB",
		"--opt", optPath,
		"--trace", tracePath,
		"--out", cmdRecPath,
	}); err != nil {
		t.Fatalf("handleRecency failed: %v", err)
	}

	cmdRecBytes, err := os.ReadFile(cmdRecPath)
	if err != nil {
		t.Fatalf("read cmd recency.json: %v", err)
	}

	if !bytes.Equal(runRecBytes, cmdRecBytes) {
		t.Errorf("byte mismatch between run recency.json and subcommand recency.json")
	}

	// Test invalid --recency-idle-days 30 (wrong length: policy has 3 tiers so requires 2 idle days)
	badOutDir := filepath.Join(t.TempDir(), "bad_rec_run")
	err = handleRun([]string{
		"--experiment", expPath,
		"--out-dir", badOutDir,
		"--recency-idle-days", "30",
	})
	if err == nil {
		t.Fatalf("expected handleRun to fail with wrong idle-days length, got nil")
	}

	// Verify out-dir was not created
	if _, statErr := os.Stat(badOutDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected badOutDir not to exist, statErr=%v", statErr)
	}
}
