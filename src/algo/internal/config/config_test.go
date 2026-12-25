// SPDX-License-Identifier: LGPL-2.1-or-later

// Package config tests fail-closed validation of experiment configurations.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.2, §14.4, docs/PLANS/algo/FIX_v1.md §5.2, §11.2, docs/PLANS/algo/FIX_v2.md §5.3, §10.2
// Key Invariant: Fail-closed validation; reject unknown fields, invalid parameter domains, mutual exclusivity violations.
// Boundary: Configuration parser validation tests.

package config_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_CFG_01 tests fail-closed validation on invalid experiment v3 configurations per FIX_v2 §5.3, §10.2.
func TestU_CFG_01(t *testing.T) {
	validJSON := `{
  "schema": "rgw-tiering-algo/experiment/v3",
  "generator_config": "synthetic.json",
  "cost": "cost.json",
  "base_policy": "policy.json",
  "size_categories": [
    {"name": "4KiB", "size_bytes": 4096},
    {"name": "1GiB", "size_bytes": 1073741824}
  ],
  "warmup_days": 1,
  "train_fraction": 0.6,
  "objective": {
    "minimize": "total_cost",
    "constraints": [
      {"metric": "cold_access_ratio", "tier_from": "COLD", "max": 0.05}
    ]
  },
  "alpha_grid": [0.1, 0.5],
  "refine_top": 1,
  "refine_points": 3,
  "refine_rounds": 1,
  "theta_grid": {
    "min": 0.0001,
    "max": 100.0,
    "rel_step": 0.05,
    "max_points": 1024,
    "extra": [1.0]
  },
  "k_per_alpha": 2,
  "top_k": 5,
  "cd": {
    "restarts": 1,
    "max_rounds": 2,
    "seed": 123
  },
  "workers": 2,
  "max_objects": 100,
  "max_records": 1000
}`

	runTest := func(name string, expectedPathSubstr string, jsonMutator func(map[string]any)) {
		t.Run(name, func(t *testing.T) {
			var raw map[string]any
			if err := json.Unmarshal([]byte(validJSON), &raw); err != nil {
				t.Fatal(err)
			}
			jsonMutator(raw)
			bytes, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			tmpDir := t.TempDir()
			expFile := filepath.Join(tmpDir, "experiment.json")
			if err := os.WriteFile(expFile, bytes, 0644); err != nil {
				t.Fatal(err)
			}
			_, err = config.Load(expFile)
			if err == nil {
				t.Fatalf("expected error for case %q, but got nil", name)
			}
			if expectedPathSubstr != "" && !strings.Contains(err.Error(), expectedPathSubstr) {
				t.Errorf("error %q does not contain expected path substring %q", err.Error(), expectedPathSubstr)
			}
		})
	}

	// 1. Missing required paths from table §5.3
	runTest("missing_cd_seed", "cd.seed: missing", func(m map[string]any) {
		cd := m["cd"].(map[string]any)
		delete(cd, "seed")
	})
	runTest("missing_theta_grid_rel_step", "theta_grid.rel_step: missing", func(m map[string]any) {
		tg := m["theta_grid"].(map[string]any)
		delete(tg, "rel_step")
	})
	runTest("missing_objective_minimize", "objective.minimize: missing", func(m map[string]any) {
		obj := m["objective"].(map[string]any)
		delete(obj, "minimize")
	})
	runTest("missing_size_category_size_bytes", "size_categories[0].size_bytes: missing", func(m map[string]any) {
		sc := m["size_categories"].([]any)
		sc0 := sc[0].(map[string]any)
		delete(sc0, "size_bytes")
	})
	runTest("missing_size_category_name", "size_categories[0].name: missing", func(m map[string]any) {
		sc := m["size_categories"].([]any)
		sc0 := sc[0].(map[string]any)
		delete(sc0, "name")
	})
	runTest("missing_cost", "cost: missing", func(m map[string]any) {
		delete(m, "cost")
	})
	runTest("missing_schema", "schema: missing", func(m map[string]any) {
		delete(m, "schema")
	})
	runTest("missing_base_policy", "base_policy: missing", func(m map[string]any) {
		delete(m, "base_policy")
	})
	runTest("missing_size_categories", "size_categories: missing", func(m map[string]any) {
		delete(m, "size_categories")
	})

	// 2. Null at various levels
	runTest("null_cost", "cost", func(m map[string]any) {
		m["cost"] = nil
	})
	runTest("null_cd_seed", "cd.seed", func(m map[string]any) {
		cd := m["cd"].(map[string]any)
		cd["seed"] = nil
	})
	runTest("null_category_name", "size_categories[0].name", func(m map[string]any) {
		sc := m["size_categories"].([]any)
		sc0 := sc[0].(map[string]any)
		sc0["name"] = nil
	})

	// 3. Unknown keys at various levels
	runTest("unknown_root_key", "extra_bad_key: unknown", func(m map[string]any) {
		m["extra_bad_key"] = "bad"
	})
	runTest("unknown_cd_key", "cd.bad_cd_key: unknown", func(m map[string]any) {
		cd := m["cd"].(map[string]any)
		cd["bad_cd_key"] = 123
	})
	runTest("unknown_theta_key", "theta_grid.bad_theta_key: unknown", func(m map[string]any) {
		tg := m["theta_grid"].(map[string]any)
		tg["bad_theta_key"] = 123
	})

	// 4. Removed obsolete keys
	runTest("removed_day_seconds", "day_seconds: unknown", func(m map[string]any) {
		m["day_seconds"] = 86400
	})
	runTest("removed_min_object_size_candidates", "min_object_size_candidates: unknown", func(m map[string]any) {
		m["min_object_size_candidates"] = []int{0}
	})
	runTest("removed_max_object_days", "max_object_days: unknown", func(m map[string]any) {
		m["max_object_days"] = 100000
	})

	// 5. Trailing data
	t.Run("trailing_data", func(t *testing.T) {
		tmpDir := t.TempDir()
		expFile := filepath.Join(tmpDir, "exp.json")
		os.WriteFile(expFile, []byte(validJSON+" {}"), 0644)
		_, err := config.Load(expFile)
		if err == nil {
			t.Fatal("expected error on trailing data, got nil")
		}
	})

	// 6. Constraint tier_from rules
	runTest("missing_tier_from_cold_ratio", "objective.constraints[0].tier_from: missing", func(m map[string]any) {
		obj := m["objective"].(map[string]any)
		cList := obj["constraints"].([]any)
		c0 := cList[0].(map[string]any)
		delete(c0, "tier_from")
	})
	runTest("tier_from_empty_string_mean_latency", "objective.constraints[0].tier_from: forbidden", func(m map[string]any) {
		obj := m["objective"].(map[string]any)
		obj["constraints"] = []any{
			map[string]any{"metric": "mean_latency_ms", "max": 50, "tier_from": ""},
		}
	})
	runTest("tier_from_cold_mean_latency", "objective.constraints[0].tier_from: forbidden", func(m map[string]any) {
		obj := m["objective"].(map[string]any)
		obj["constraints"] = []any{
			map[string]any{"metric": "mean_latency_ms", "max": 50, "tier_from": "COLD"},
		}
	})

	// 7. Categories validation: duplicate name, duplicate size, regex name, 0 categories, 17 categories
	runTest("category_duplicate_name", "duplicated", func(m map[string]any) {
		m["size_categories"] = []any{
			map[string]any{"name": "4KiB", "size_bytes": 4096},
			map[string]any{"name": "4KiB", "size_bytes": 8192},
		}
	})
	runTest("category_duplicate_size", "duplicated", func(m map[string]any) {
		m["size_categories"] = []any{
			map[string]any{"name": "4KiB_1", "size_bytes": 4096},
			map[string]any{"name": "4KiB_2", "size_bytes": 4096},
		}
	})
	runTest("category_bad_name_regex", "does not match regex", func(m map[string]any) {
		m["size_categories"] = []any{
			map[string]any{"name": "Bad Name with Spaces!", "size_bytes": 4096},
		}
	})
	runTest("category_count_zero", "size_categories must contain 1..16 elements", func(m map[string]any) {
		m["size_categories"] = []any{}
	})
	runTest("category_count_17", "size_categories must contain 1..16 elements", func(m map[string]any) {
		cats := make([]any, 17)
		for i := 0; i < 17; i++ {
			cats[i] = map[string]any{"name": fmt.Sprintf("cat_%d", i), "size_bytes": int64(1000 + i)}
		}
		m["size_categories"] = cats
	})

	// 8. cd.seed: 0 is explicitly OK
	t.Run("cd_seed_zero_explicit_ok", func(t *testing.T) {
		var raw map[string]any
		json.Unmarshal([]byte(validJSON), &raw)
		cd := raw["cd"].(map[string]any)
		cd["seed"] = 0
		bytes, _ := json.Marshal(raw)
		tmpDir := t.TempDir()
		expFile := filepath.Join(tmpDir, "exp.json")
		os.WriteFile(expFile, bytes, 0644)
		exp, err := config.Load(expFile)
		if err != nil {
			t.Fatalf("expected success with cd.seed=0, got: %v", err)
		}
		if exp.CD.Seed != 0 {
			t.Errorf("expected CD.Seed = 0, got %d", exp.CD.Seed)
		}
	})

	// 9. Relative experiment path -> all Resolved* paths are absolute
	t.Run("relative_path_resolved_abs", func(t *testing.T) {
		tmpDir := t.TempDir()
		expFile := filepath.Join(tmpDir, "exp.json")
		os.WriteFile(expFile, []byte(validJSON), 0644)

		// Create relative path
		relPath := filepath.Join(".", filepath.Base(tmpDir), "exp.json")
		// To test, run config.Load with a relative path
		cwd, _ := os.Getwd()
		defer os.Chdir(cwd)
		os.Chdir(filepath.Dir(tmpDir))

		exp, err := config.Load(filepath.Base(tmpDir) + "/exp.json")
		if err != nil {
			t.Fatalf("failed loading relative experiment path: %v", err)
		}
		if !filepath.IsAbs(exp.ResolvedCost) {
			t.Errorf("ResolvedCost %q is not absolute", exp.ResolvedCost)
		}
		if !filepath.IsAbs(exp.ResolvedBasePol) {
			t.Errorf("ResolvedBasePol %q is not absolute", exp.ResolvedBasePol)
		}
		if !filepath.IsAbs(exp.ResolvedGenConfig) {
			t.Errorf("ResolvedGenConfig %q is not absolute", exp.ResolvedGenConfig)
		}
		_ = relPath
	})

	// 10. ResolveObjective and Windows helpers
	t.Run("resolve_objective_and_windows", func(t *testing.T) {
		tmpDir := t.TempDir()
		expFile := filepath.Join(tmpDir, "exp.json")
		os.WriteFile(expFile, []byte(validJSON), 0644)
		exp, err := config.Load(expFile)
		if err != nil {
			t.Fatalf("load valid exp: %v", err)
		}

		pol := policy.Policy{
			Tiers: []policy.Tier{
				{StorageClass: "STANDARD"},
				{StorageClass: "COLD"},
				{StorageClass: "GLACIER"},
			},
		}

		resObj, err := config.ResolveObjective(exp, pol)
		if err != nil {
			t.Fatalf("resolve objective: %v", err)
		}
		if len(resObj.Constraints) != 1 || resObj.Constraints[0].TierFromIdx != 1 {
			t.Errorf("expected TierFromIdx=1, got %+v", resObj.Constraints)
		}

		// Windows check
		meta := trace.Meta{
			NDays: 100,
		}
		win, err := exp.Windows(meta)
		if err != nil {
			t.Fatalf("windows: %v", err)
		}
		if win.Start != 0 || win.TrainStart != 1 || win.End != 100 {
			t.Errorf("windows mismatch: %+v", win)
		}
	})
}
