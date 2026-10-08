// Package config tests fail-closed validation of experiment configurations.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.2, §14.4, docs/PLANS/algo/FIX_v1.md §5.2, §11.2
// Key Invariant: Fail-closed validation; reject unknown fields, invalid parameter domains, mutual exclusivity violations.
// Boundary: Configuration parser validation tests.

package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_CFG_01 tests fail-closed validation on invalid experiment configurations.
// Spec: §14.4 U-CFG-01, FIX_v1 §5.2, §11.2.
func TestU_CFG_01(t *testing.T) {
	validJSON := `{
  "schema": "rgw-tiering-algo/experiment/v2",
  "generator_config": "synthetic.json",
  "cost": "cost.json",
  "base_policy": "policy.json",
  "day_seconds": 86400,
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
  "min_object_size_candidates": [0],
  "cd": {
    "restarts": 1,
    "max_rounds": 2,
    "seed": 123
  },
  "workers": 2,
  "max_objects": 100,
  "max_records": 1000,
  "max_object_days": 100000
}`

	runTest := func(name string, jsonMutator func(string) string) {
		t.Run(name, func(t *testing.T) {
			tmpDir := t.TempDir()
			expFile := filepath.Join(tmpDir, "experiment.json")
			content := jsonMutator(validJSON)
			if err := os.WriteFile(expFile, []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
			_, err := config.Load(expFile)
			if err == nil {
				t.Fatalf("expected error for case %q, but got nil", name)
			}
		})
	}

	// 1. Unknown field
	runTest("unknown_field", func(s string) string {
		return strings.Replace(s, `"schema":`, `"extra_unknown_key": "bad", "schema":`, 1)
	})

	// 2. Missing cost
	runTest("missing_cost", func(s string) string {
		return strings.Replace(s, `"cost": "cost.json",`, ``, 1)
	})

	// 3. Alpha out of (0, 1) bounds: 0.0, 1.5
	runTest("alpha_zero", func(s string) string {
		return strings.Replace(s, `"alpha_grid": [0.1, 0.5]`, `"alpha_grid": [0.0, 0.5]`, 1)
	})
	runTest("alpha_greater_than_one", func(s string) string {
		return strings.Replace(s, `"alpha_grid": [0.1, 0.5]`, `"alpha_grid": [1.5]`, 1)
	})

	// 4. Theta grid validation: min >= max, rel_step <= 0, max_points < 2
	runTest("theta_grid_min_gte_max", func(s string) string {
		return strings.Replace(s, `"min": 0.0001`, `"min": 200.0`, 1)
	})
	runTest("theta_grid_rel_step_le_0", func(s string) string {
		return strings.Replace(s, `"rel_step": 0.05`, `"rel_step": -0.1`, 1)
	})
	runTest("theta_grid_max_points_lt_2", func(s string) string {
		return strings.Replace(s, `"max_points": 1024`, `"max_points": 1`, 1)
	})

	// 5. Mutual exclusivity
	runTest("both_fraction_and_split_day", func(s string) string {
		return strings.Replace(s, `"train_fraction": 0.6,`, `"train_fraction": 0.6, "split_day": 10,`, 1)
	})
	runTest("both_trace_and_generator", func(s string) string {
		return strings.Replace(s, `"generator_config": "synthetic.json",`, `"generator_config": "synthetic.json", "trace": "trace.csv.gz",`, 1)
	})
	runTest("neither_fraction_nor_split_day", func(s string) string {
		return strings.Replace(s, `"train_fraction": 0.6,`, ``, 1)
	})
	runTest("neither_trace_nor_generator", func(s string) string {
		return strings.Replace(s, `"generator_config": "synthetic.json",`, ``, 1)
	})

	// 6. Invalid schema
	runTest("invalid_schema", func(s string) string {
		return strings.Replace(s, `"schema": "rgw-tiering-algo/experiment/v2"`, `"schema": "wrong/v2"`, 1)
	})

	// 7. Trailing data
	runTest("trailing_data", func(s string) string {
		return s + ` {}`
	})

	// 8. Null field
	runTest("null_cost", func(s string) string {
		return strings.Replace(s, `"cost": "cost.json"`, `"cost": null`, 1)
	})

	// 9. Constraint max <= 0
	runTest("constraint_max_zero", func(s string) string {
		return strings.Replace(s, `"max": 0.05`, `"max": 0.0`, 1)
	})

	// 10. Constraint metric checks: tier_from on mean_latency_ms, missing tier_from on cold_access_ratio
	runTest("tier_from_on_mean_latency_ms", func(s string) string {
		return strings.Replace(s, `{"metric": "cold_access_ratio", "tier_from": "COLD", "max": 0.05}`,
			`{"metric": "mean_latency_ms", "tier_from": "COLD", "max": 50}`, 1)
	})
	runTest("missing_tier_from_on_cold_access_ratio", func(s string) string {
		return strings.Replace(s, `"tier_from": "COLD", `, ``, 1)
	})

	// 11. Forbidden keys removed in v2: plot, theta_grid.kind, theta_grid.points
	runTest("forbidden_plot", func(s string) string {
		return strings.Replace(s, `"workers": 2,`, `"workers": 2, "plot": {"plot_grid_max": 32},`, 1)
	})
	runTest("forbidden_theta_kind", func(s string) string {
		return strings.Replace(s, `"min": 0.0001,`, `"min": 0.0001, "kind": "log",`, 1)
	})
	runTest("forbidden_theta_points", func(s string) string {
		return strings.Replace(s, `"min": 0.0001,`, `"min": 0.0001, "points": 32,`, 1)
	})

	// 12. Missing required root keys
	reqKeys := []string{
		"schema", "cost", "base_policy", "day_seconds", "warmup_days",
		"objective", "alpha_grid", "refine_rounds", "refine_top", "refine_points",
		"theta_grid", "k_per_alpha", "top_k", "min_object_size_candidates",
		"cd", "workers", "max_objects", "max_records", "max_object_days",
	}
	for _, k := range reqKeys {
		runTest("missing_req_"+k, func(s string) string {
			var raw map[string]any
			if err := json.Unmarshal([]byte(s), &raw); err != nil {
				t.Fatal(err)
			}
			delete(raw, k)
			out, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			return string(out)
		})
	}

	// 13. Test ResolveObjective and Windows helpers
	t.Run("resolve_objective_and_windows", func(t *testing.T) {
		tmpDir := t.TempDir()
		expFile := filepath.Join(tmpDir, "exp.json")
		if err := os.WriteFile(expFile, []byte(validJSON), 0644); err != nil {
			t.Fatal(err)
		}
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

		// Tier 0 is invalid for cold_access_ratio
		expBad := *exp
		expBad.Objective.Constraints = []config.ConstraintConfig{
			{Metric: "cold_access_ratio", TierFrom: "STANDARD", Max: 0.1},
		}
		if _, err := config.ResolveObjective(&expBad, pol); err == nil {
			t.Fatal("expected error resolving cold_access_ratio with STANDARD (tier 0), got nil")
		}

		// Windows check
		meta := trace.Meta{
			StartDay: 10,
			NDays:    100,
		}
		win, err := exp.Windows(meta)
		if err != nil {
			t.Fatalf("windows: %v", err)
		}
		if win.Start != 10 || win.TrainStart != 11 || win.End != 110 {
			t.Errorf("windows mismatch: %+v", win)
		}
	})
}
