// Package config tests fail-closed validation of experiment configurations.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.2, §14.4
// Key Invariant: Fail-closed validation; reject unknown fields, invalid parameter domains, mutual exclusivity violations.
// Boundary: Configuration parser validation tests.

package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/config"
)

// TestU_CFG_01 tests fail-closed validation on invalid experiment configurations.
// Spec: §14.4 U-CFG-01.
func TestU_CFG_01(t *testing.T) {
	validJSON := `{
  "schema": "rgw-tiering-algo/experiment/v1",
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
    "kind": "quantile",
    "points": 10,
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
  "plot": {
    "plot_grid_max": 32,
    "hist_bins": 10,
    "max_html_bytes": 10000000
  }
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

	// 3. Alpha out of (0, 1) bounds: 0.0
	runTest("alpha_zero", func(s string) string {
		return strings.Replace(s, `"alpha_grid": [0.1, 0.5]`, `"alpha_grid": [0.0, 0.5]`, 1)
	})

	// 4. Alpha out of (0, 1) bounds: 1.5
	runTest("alpha_greater_than_one", func(s string) string {
		return strings.Replace(s, `"alpha_grid": [0.1, 0.5]`, `"alpha_grid": [1.5]`, 1)
	})

	// 5. Theta grid points <= 0
	runTest("theta_grid_negative_points", func(s string) string {
		return strings.Replace(s, `"points": 10`, `"points": -1`, 1)
	})

	// 6. Theta grid extra point <= 0
	runTest("theta_grid_extra_negative", func(s string) string {
		return strings.Replace(s, `"extra": [1.0]`, `"extra": [-0.5]`, 1)
	})

	// 7. Both train_fraction and split_day specified
	runTest("both_fraction_and_split_day", func(s string) string {
		return strings.Replace(s, `"train_fraction": 0.6,`, `"train_fraction": 0.6, "split_day": 10,`, 1)
	})

	// 8. Both trace and generator_config specified
	runTest("both_trace_and_generator", func(s string) string {
		return strings.Replace(s, `"generator_config": "synthetic.json",`, `"generator_config": "synthetic.json", "trace": "trace.csv.gz",`, 1)
	})

	// 9. Unknown schema
	runTest("invalid_schema", func(s string) string {
		return strings.Replace(s, `"schema": "rgw-tiering-algo/experiment/v1"`, `"schema": "wrong/v1"`, 1)
	})
}
