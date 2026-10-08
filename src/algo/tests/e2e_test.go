// Package tests implements end-to-end and integration verification across the pipeline.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.1, §14.4
// Key Invariant: A9: Deterministic byte-identical outputs across repeated runs with identical inputs.
// Boundary: End-to-end CLI pipeline test verifying artifact repeatability.

package tests

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestU_E2E_01 verifies byte-identical determinism of the entire pipeline on two independent runs.
// Spec: §14.4 U-E2E-01, Invariant A9.
func TestU_E2E_01(t *testing.T) {
	root := findRoot(t)
	tmpDir := t.TempDir()

	binPath := filepath.Join(tmpDir, "rgw-tiering-sim")
	cmdBuild := exec.Command("go", "build", "-o", binPath, "./cmd/rgw-tiering-sim")
	cmdBuild.Dir = root
	if out, err := cmdBuild.CombinedOutput(); err != nil {
		t.Fatalf("failed to build simulator binary: %v\nOutput: %s", err, string(out))
	}

	tinyConfigPath := filepath.Join(root, "examples", "synthetic", "tiny.json")
	costPath := filepath.Join(root, "examples", "cost.aws-us-east-1.json")
	policyPath := filepath.Join(root, "examples", "base_policy.json")

	expContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v1",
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
  "alpha_grid": [0.1, 0.5],
  "refine_top": 1,
  "refine_points": 3,
  "refine_rounds": 1,
  "theta_grid": {
    "kind": "quantile",
    "points": 8,
    "extra": [1.0, 0.25]
  },
  "k_per_alpha": 2,
  "top_k": 3,
  "min_object_size_candidates": [0],
  "cd": {
    "restarts": 1,
    "max_rounds": 2,
    "seed": 101
  },
  "workers": 2,
  "max_objects": 200,
  "max_records": 5000,
  "plot": {
    "plot_grid_max": 32,
    "hist_bins": 10,
    "max_html_bytes": 20971520
  }
}`, tinyConfigPath, costPath, policyPath)

	expFile := filepath.Join(tmpDir, "experiment.json")
	if err := os.WriteFile(expFile, []byte(expContent), 0644); err != nil {
		t.Fatal(err)
	}

	outDir1 := filepath.Join(tmpDir, "run1")
	outDir2 := filepath.Join(tmpDir, "run2")

	runID1 := "RUN_20261007_A"
	runID2 := "RUN_20261007_B"

	runPipeline := func(outDir, runID string) {
		cmd := exec.Command(binPath, "run", "--experiment", expFile, "--out-dir", outDir, "--run-id", runID)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("run failed for %s: %v\nOutput: %s", outDir, err, string(out))
		}
	}

	runPipeline(outDir1, runID1)
	runPipeline(outDir2, runID2)

	// Collect relative paths of all files in outDir1
	var relFiles []string
	err := filepath.WalkDir(outDir1, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(outDir1, path)
		if err != nil {
			return err
		}
		relFiles = append(relFiles, rel)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(relFiles) == 0 {
		t.Fatal("no files produced by pipeline run")
	}

	// Compare each file between run1 and run2
	for _, rel := range relFiles {
		// Skip manifest.json and logs/
		if rel == "manifest.json" || strings.HasPrefix(rel, "logs/") || strings.HasPrefix(rel, "logs\\") {
			continue
		}

		p1 := filepath.Join(outDir1, rel)
		p2 := filepath.Join(outDir2, rel)

		b1, err := os.ReadFile(p1)
		if err != nil {
			t.Fatalf("failed to read %s: %v", p1, err)
		}
		b2, err := os.ReadFile(p2)
		if err != nil {
			t.Fatalf("failed to read %s: %v", p2, err)
		}

		if rel == "report.md" || rel == "report.html" {
			s1 := strings.ReplaceAll(string(b1), runID1, "<RUN_ID>")
			s2 := strings.ReplaceAll(string(b2), runID2, "<RUN_ID>")
			if s1 != s2 {
				lines1 := strings.Split(s1, "\n")
				lines2 := strings.Split(s2, "\n")
				for i := 0; i < len(lines1) && i < len(lines2); i++ {
					if lines1[i] != lines2[i] {
						t.Errorf("Diff at line %d:\nRUN1: %q\nRUN2: %q", i+1, lines1[i], lines2[i])
					}
				}
				if len(lines1) != len(lines2) {
					t.Errorf("Line counts differ: %d vs %d", len(lines1), len(lines2))
				}
				t.Fatalf("file %s is not identical after RUN_ID normalization", rel)
			}
			continue
		}

		// All other files (trace.csv.gz, opt.json, sweep.json, full.json, plots, etc.) must be byte-identical
		if !bytes.Equal(b1, b2) {
			t.Fatalf("file %s is not byte-identical between run1 and run2.\n--- RUN 1 ---\n%s\n--- RUN 2 ---\n%s", rel, string(b1), string(b2))
		}
	}
}

func findRoot(t *testing.T) string {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	for {
		if filepath.Base(dir) == "algo" {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not find algo directory root")
		}
		dir = parent
	}
}
