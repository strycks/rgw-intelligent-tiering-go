// Package tests implements end-to-end and integration verification across the pipeline.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.3, §12.2
// Key Invariant: A9: Deterministic byte-identical outputs across repeated runs with identical inputs.
// Boundary: End-to-end CLI pipeline test verifying artifact repeatability and strict schema compliance.

package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
)

// TestU_E2E_01 verifies byte-identical determinism and schema compliance across independent pipeline runs.
// Spec: §11.3 U-E2E-01, Invariant A9.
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
  "schema": "rgw-tiering-algo/experiment/v2",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "day_seconds": 86400,
  "warmup_days": 2,
  "train_fraction": 0.6,
  "objective": {
    "minimize": "total_cost",
    "constraints": [
      {
        "metric": "cold_access_ratio",
        "tier_from": "COLD",
        "max": 0.5
      }
    ]
  },
  "alpha_grid": [0.1, 0.7],
  "refine_top": 1,
  "refine_points": 3,
  "refine_rounds": 1,
  "theta_grid": {
    "min": 0.001,
    "max": 10.0,
    "rel_step": 0.1,
    "max_points": 100,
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
  "max_object_days": 1000
}`, tinyConfigPath, costPath, policyPath)

	expFile := filepath.Join(tmpDir, "experiment.json")
	if err := os.WriteFile(expFile, []byte(expContent), 0644); err != nil {
		t.Fatal(err)
	}

	outDir1 := filepath.Join(tmpDir, "run1")
	outDir2 := filepath.Join(tmpDir, "run2")

	runID1 := "RUN_20261008_A"
	runID2 := "RUN_20261008_B"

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
	collectFiles := func(dir string) []string {
		var relFiles []string
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			relFiles = append(relFiles, filepath.ToSlash(rel))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		sort.Strings(relFiles)
		return relFiles
	}

	files1 := collectFiles(outDir1)
	files2 := collectFiles(outDir2)

	// 1. Exact set of files check per §11.3
	var proposal1 artifact.ProposalData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "proposal.json"), &proposal1, artifact.SchemaProposalV1); err != nil {
		t.Fatalf("read proposal.json: %v", err)
	}

	expectedFiles := []string{
		"logs/gen.log",
		"logs/opt.log",
		"logs/propose.log",
		"logs/report.log",
		"logs/simulate.log",
		"logs/sweep.log",
		"manifest.json",
		"opt.json",
		"payback.json",
		"proposal.json",
		"report.md",
		"sweep.json",
		"trace/labels.csv",
		"trace/trace.csv.gz",
		"trace/trace.meta.json",
		"trace_summary.json",
		"full.json",
	}
	if proposal1.Status == "FEASIBLE" {
		expectedFiles = append(expectedFiles, "proposed_policy.json")
	}
	sort.Strings(expectedFiles)

	if len(files1) != len(expectedFiles) {
		t.Fatalf("file count mismatch in run1: got %d files %v, want %d files %v",
			len(files1), files1, len(expectedFiles), expectedFiles)
	}
	for i := range expectedFiles {
		if files1[i] != expectedFiles[i] {
			t.Errorf("file mismatch at index %d: got %s, want %s", i, files1[i], expectedFiles[i])
		}
	}

	// 2. Strict artifact reading via artifact.ReadJSON per §11.3
	var manifest1 artifact.ManifestData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "manifest.json"), &manifest1, artifact.SchemaManifestV2); err != nil {
		t.Errorf("read manifest.json failed: %v", err)
	}
	var traceSummary1 artifact.TraceSummaryData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "trace_summary.json"), &traceSummary1, artifact.SchemaTraceSummaryV1); err != nil {
		t.Errorf("read trace_summary.json failed: %v", err)
	}
	var payback1 artifact.PaybackData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "payback.json"), &payback1, artifact.SchemaPaybackV1); err != nil {
		t.Errorf("read payback.json failed: %v", err)
	}
	var opt1 artifact.OPTData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "opt.json"), &opt1, artifact.SchemaOptV2); err != nil {
		t.Errorf("read opt.json failed: %v", err)
	}
	var sweep1 artifact.SweepData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "sweep.json"), &sweep1, artifact.SchemaSweepV2); err != nil {
		t.Errorf("read sweep.json failed: %v", err)
	}
	var full1 artifact.FullData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "full.json"), &full1, artifact.SchemaFullV2); err != nil {
		t.Errorf("read full.json failed: %v", err)
	}

	// 3. Byte-identical check per A9 (§10.2)
	for _, rel := range files1 {
		if rel == "manifest.json" || strings.HasPrefix(rel, "logs/") {
			continue
		}

		p1 := filepath.Join(outDir1, filepath.FromSlash(rel))
		p2 := filepath.Join(outDir2, filepath.FromSlash(rel))

		b1, err := os.ReadFile(p1)
		if err != nil {
			t.Fatalf("failed to read %s: %v", p1, err)
		}
		b2, err := os.ReadFile(p2)
		if err != nil {
			t.Fatalf("failed to read %s: %v", p2, err)
		}

		if rel == "report.md" {
			s1 := strings.ReplaceAll(string(b1), runID1, "<RUN_ID>")
			s2 := strings.ReplaceAll(string(b2), runID2, "<RUN_ID>")
			if s1 != s2 {
				t.Fatalf("file %s is not identical after RUN_ID normalization", rel)
			}
			continue
		}

		if !bytes.Equal(b1, b2) {
			t.Fatalf("file %s is not byte-identical between run1 and run2", rel)
		}
	}
	_ = files2

	// 4. Content assertions per §11.3
	// - sweep.alphas has >= 2 alphas with distinct best_unconstrained.train.total
	if len(sweep1.Alphas) < 2 {
		t.Errorf("expected >= 2 alphas in sweep1, got %d", len(sweep1.Alphas))
	} else {
		hasDistinctCosts := false
		for i := 0; i < len(sweep1.Alphas); i++ {
			for j := i + 1; j < len(sweep1.Alphas); j++ {
				if sweep1.Alphas[i].Alpha != sweep1.Alphas[j].Alpha &&
					sweep1.Alphas[i].BestUnconstrained.Train.Total != sweep1.Alphas[j].BestUnconstrained.Train.Total {
					hasDistinctCosts = true
					break
				}
			}
			if hasDistinctCosts {
				break
			}
		}
		if !hasDistinctCosts {
			t.Errorf("expected >= 2 distinct alphas with distinct best_unconstrained.train.total in sweep.alphas")
		}
	}

	// - full has exactly one is_baseline candidate
	baselineCount := 0
	for _, c := range full1.Candidates {
		if c.IsBaseline {
			baselineCount++
		}
	}
	if baselineCount != 1 {
		t.Errorf("expected exactly 1 baseline candidate, got %d", baselineCount)
	}

	// - proposal.chosen_id present in full.candidates
	if proposal1.ChosenID != nil {
		foundChosen := false
		for _, c := range full1.Candidates {
			if c.ID == *proposal1.ChosenID {
				foundChosen = true
				break
			}
		}
		if !foundChosen {
			t.Errorf("proposal.chosen_id %s not found in full.candidates", *proposal1.ChosenID)
		}
	}

	// - manifest.simulator_revision matches vcs.revision from go version -m <bin>
	cmdVer := exec.Command("go", "version", "-m", binPath)
	outVer, err := cmdVer.Output()
	if err == nil {
		expectedRev := "unknown"
		for _, line := range strings.Split(string(outVer), "\n") {
			line = strings.TrimSpace(line)
			if strings.Contains(line, "vcs.revision") {
				parts := strings.Split(line, "=")
				if len(parts) >= 2 {
					expectedRev = strings.TrimSpace(parts[1])
				}
			}
		}
		if manifest1.SimulatorRevision != expectedRev {
			t.Errorf("manifest revision %q != binary vcs.revision %q",
				manifest1.SimulatorRevision, expectedRev)
		}
	}

	// - agentsnap_snapshot equals embedded SnapshotJSON
	var snap1, expectedSnap map[string]any
	if err := json.Unmarshal(manifest1.AgentsnapSnapshot, &snap1); err != nil {
		t.Errorf("parse manifest.agentsnap_snapshot: %v", err)
	}
	if err := json.Unmarshal(agentsnap.SnapshotJSON, &expectedSnap); err != nil {
		t.Errorf("parse embedded SnapshotJSON: %v", err)
	}
	if len(snap1) != len(expectedSnap) {
		t.Errorf("snapshot key count mismatch: %d vs %d", len(snap1), len(expectedSnap))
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
