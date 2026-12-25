// SPDX-License-Identifier: LGPL-2.1-or-later

// Package tests implements end-to-end and integration verification across the pipeline.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.3, §12.2, docs/PLANS/algo/FIX_v2.md §10.4
// Key Invariant: Exact byte identity between independent runs across size categories; production binary entrypoint.
// Boundary: Full simulator CLI end-to-end verification.

package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
)

func findRoot(t *testing.T) string {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("failed to find algo root")
		}
		dir = parent
	}
}

// TestU_E2E_01 verifies end-to-end repeatability and production binary assertions per FIX_v2 §10.4.
func TestU_E2E_01(t *testing.T) {
	root := findRoot(t)
	tmpDir := t.TempDir()

	binPath := filepath.Join(tmpDir, "rgw-tiering-sim")
	cmdBuild := exec.Command("go", "build", "-o", binPath, "./cmd/rgw-tiering-sim")
	cmdBuild.Dir = root
	if out, err := cmdBuild.CombinedOutput(); err != nil {
		t.Fatalf("failed to build simulator binary: %v\nOutput: %s", err, string(out))
	}

	cmdVer := exec.Command("go", "version", "-m", binPath)
	outVer, err := cmdVer.Output()
	if err != nil {
		t.Fatalf("go version -m failed: %v", err)
	}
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

	tinyConfigPath := filepath.Join(root, "examples", "synthetic", "tiny.json")
	costPath := filepath.Join(root, "examples", "cost.aws-us-east-1.json")
	policyPath := filepath.Join(root, "examples", "base_policy.json")

	expContent := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/experiment/v3",
  "generator_config": %q,
  "cost": %q,
  "base_policy": %q,
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096},
    {"name": "1GiB", "size_bytes": 1073741824}
  ],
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
  "cd": {
    "restarts": 1,
    "max_rounds": 2,
    "seed": 101
  },
  "workers": 2,
  "max_objects": 200,
  "max_records": 50000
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

	// Read proposals for both categories to determine expected files
	var prop4K_1, prop1G_1 artifact.ProposalData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "4KiB", "proposal.json"), &prop4K_1, artifact.SchemaProposalV2); err != nil {
		t.Fatalf("read 4KiB proposal.json: %v", err)
	}
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "1GiB", "proposal.json"), &prop1G_1, artifact.SchemaProposalV2); err != nil {
		t.Fatalf("read 1GiB proposal.json: %v", err)
	}

	expectedFiles := []string{
		"manifest.json",
		"trace/trace.csv.gz",
		"trace/trace.meta.json",
		"trace_summary.json",
		"payback.json",
		"categories/4KiB/opt.json",
		"categories/4KiB/sweep.json",
		"categories/4KiB/full.json",
		"categories/4KiB/proposal.json",
		"categories/4KiB/recency.json",
		"categories/1GiB/opt.json",
		"categories/1GiB/sweep.json",
		"categories/1GiB/full.json",
		"categories/1GiB/proposal.json",
		"categories/1GiB/recency.json",
		"report.md",
		"logs/gen.log",
		"logs/4KiB/opt.log",
		"logs/4KiB/sweep.log",
		"logs/4KiB/simulate.log",
		"logs/4KiB/propose.log",
		"logs/4KiB/recency.log",
		"logs/1GiB/opt.log",
		"logs/1GiB/sweep.log",
		"logs/1GiB/simulate.log",
		"logs/1GiB/propose.log",
		"logs/1GiB/recency.log",
		"logs/report.log",
	}
	if prop4K_1.Status == "FEASIBLE" {
		expectedFiles = append(expectedFiles, "categories/4KiB/proposed_policy.json")
	}
	if prop1G_1.Status == "FEASIBLE" {
		expectedFiles = append(expectedFiles, "categories/1GiB/proposed_policy.json")
	}
	sort.Strings(expectedFiles)

	// Check files1 and files2 match expectedFiles
	checkFiles := func(label string, files []string) {
		if len(files) != len(expectedFiles) {
			t.Fatalf("file count mismatch in %s: got %d files %v, want %d files %v",
				label, len(files), files, len(expectedFiles), expectedFiles)
		}
		for i := range expectedFiles {
			if files[i] != expectedFiles[i] {
				t.Errorf("%s file mismatch at index %d: got %s, want %s", label, i, files[i], expectedFiles[i])
			}
		}
	}
	checkFiles("run1", files1)
	checkFiles("run2", files2)

	// 2. Strict artifact reading via artifact.ReadJSON
	var manifest1 artifact.ManifestData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "manifest.json"), &manifest1, artifact.SchemaManifestV3); err != nil {
		t.Errorf("read manifest.json failed: %v", err)
	}
	var traceSummary1 artifact.TraceSummaryData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "trace_summary.json"), &traceSummary1, artifact.SchemaTraceSummaryV2); err != nil {
		t.Errorf("read trace_summary.json failed: %v", err)
	}
	var payback1 artifact.PaybackData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "payback.json"), &payback1, artifact.SchemaPaybackV2); err != nil {
		t.Errorf("read payback.json failed: %v", err)
	}

	var opt4K_1, opt1G_1 artifact.OPTData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "4KiB", "opt.json"), &opt4K_1, artifact.SchemaOptV3); err != nil {
		t.Errorf("read 4KiB opt.json failed: %v", err)
	}
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "1GiB", "opt.json"), &opt1G_1, artifact.SchemaOptV3); err != nil {
		t.Errorf("read 1GiB opt.json failed: %v", err)
	}

	var sweep4K_1, sweep1G_1 artifact.SweepData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "4KiB", "sweep.json"), &sweep4K_1, artifact.SchemaSweepV3); err != nil {
		t.Errorf("read 4KiB sweep.json failed: %v", err)
	}
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "1GiB", "sweep.json"), &sweep1G_1, artifact.SchemaSweepV3); err != nil {
		t.Errorf("read 1GiB sweep.json failed: %v", err)
	}

	var full4K_1, full1G_1 artifact.FullData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "4KiB", "full.json"), &full4K_1, artifact.SchemaFullV3); err != nil {
		t.Errorf("read 4KiB full.json failed: %v", err)
	}
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "1GiB", "full.json"), &full1G_1, artifact.SchemaFullV3); err != nil {
		t.Errorf("read 1GiB full.json failed: %v", err)
	}

	var rec4K_1, rec1G_1 artifact.RecencyData
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "4KiB", "recency.json"), &rec4K_1, artifact.SchemaRecencyV1); err != nil {
		t.Errorf("read 4KiB recency.json failed: %v", err)
	}
	if err := artifact.ReadJSON(filepath.Join(outDir1, "categories", "1GiB", "recency.json"), &rec1G_1, artifact.SchemaRecencyV1); err != nil {
		t.Errorf("read 1GiB recency.json failed: %v", err)
	}

	// 3. Byte-identical check per A9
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

	// 4. Content assertions per FIX_v2 §10.4
	// - each category sweep.alphas has >= 2 alphas with distinct best_unconstrained.train.total
	checkSweepAlphas := func(name string, sw artifact.SweepData) {
		if len(sw.Alphas) < 2 {
			t.Errorf("[%s] expected >= 2 alphas, got %d", name, len(sw.Alphas))
		} else {
			hasDistinct := false
			for i := 0; i < len(sw.Alphas); i++ {
				for j := i + 1; j < len(sw.Alphas); j++ {
					if sw.Alphas[i].Alpha != sw.Alphas[j].Alpha &&
						sw.Alphas[i].BestUnconstrained.Train.Total != sw.Alphas[j].BestUnconstrained.Train.Total {
						hasDistinct = true
						break
					}
				}
				if hasDistinct {
					break
				}
			}
			if !hasDistinct {
				t.Errorf("[%s] expected distinct best_unconstrained totals across alphas", name)
			}
		}
	}
	checkSweepAlphas("4KiB", sweep4K_1)
	checkSweepAlphas("1GiB", sweep1G_1)

	// - full has exactly one is_baseline candidate for each category
	checkFullBaseline := func(name string, fd artifact.FullData) {
		baseCount := 0
		for _, c := range fd.Candidates {
			if c.IsBaseline {
				baseCount++
			}
		}
		if baseCount != 1 {
			t.Errorf("[%s] expected exactly 1 baseline candidate, got %d", name, baseCount)
		}
	}
	checkFullBaseline("4KiB", full4K_1)
	checkFullBaseline("1GiB", full1G_1)

	// - two categories have distinct opt.train.total
	if opt4K_1.Train.Total == opt1G_1.Train.Total {
		t.Errorf("expected distinct opt.train.total between 4KiB (%v) and 1GiB (%v)",
			opt4K_1.Train.Total, opt1G_1.Train.Total)
	}

	// - manifest.simulator_revision matches vcs.revision
	if manifest1.SimulatorRevision != expectedRev {
		t.Errorf("manifest revision %q != binary vcs.revision %q",
			manifest1.SimulatorRevision, expectedRev)
	}

	// - agentsnap_snapshot equals embedded SnapshotJSON per FIX_v3 §9.2
	var expSnap artifact.AgentSnapshot
	if err := json.Unmarshal(agentsnap.SnapshotJSON, &expSnap); err != nil {
		t.Fatalf("parse embedded SnapshotJSON: %v", err)
	}
	if !reflect.DeepEqual(manifest1.AgentsnapSnapshot, expSnap) {
		t.Errorf("manifest.agentsnap_snapshot does not deep-equal embedded SnapshotJSON")
	}
	// Verify sensitivity
	mutSnap := expSnap
	if len(mutSnap.Files) > 0 {
		mutFiles := make([]artifact.AgentSnapshotFile, len(mutSnap.Files))
		copy(mutFiles, mutSnap.Files)
		mutFiles[0].SHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		mutSnap.Files = mutFiles
		if reflect.DeepEqual(manifest1.AgentsnapSnapshot, mutSnap) {
			t.Errorf("expected reflect.DeepEqual to return false for mutated snapshot")
		}
	}
}
