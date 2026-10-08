// Package fast tests dataset window splitting, score continuity across split boundaries, and config validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.3, §14.3, docs/PLANS/algo/FIX_v1.md §5.2, §11.2
// Key Invariant: Unbroken EWMA state continuity across split boundary; additive window cost partitioning.
// Boundary: Unit tests for train/test partitioning rules and split configurations.

package fast_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// ValidateSplitConfig verifies that train_fraction and split_day are mutually exclusive and at least one is provided.
func ValidateSplitConfig(trainFraction float64, splitDay int64) error {
	hasFrac := trainFraction > 0
	hasDay := splitDay > 0
	if hasFrac && hasDay {
		return fmt.Errorf("train_fraction and split_day cannot both be specified")
	}
	if !hasFrac && !hasDay {
		return fmt.Errorf("must specify either train_fraction or split_day")
	}
	return nil
}

// TestU_SPLIT_01 verifies additive window partitioning: warmup + train + test = full cost.
func TestU_SPLIT_01(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	thetas := []float64{1.0, 0.25}
	alpha := 0.3

	rng := rand.New(rand.NewPCG(543, 210))
	obj := makeRandomObject("obj", 30, rng)

	startDay := int64(0)
	warmup := int64(5)
	splitDay := int64(18)
	endDay := int64(30)

	// 1. Train and test windows
	trainRecs, testRecs, trainTrans, testTrans := fast.ReplayObjectAlpha(obj, alpha, startDay, warmup, splitDay, endDay, 0)

	totTrain, _, _, _, _, _, _ := fast.BruteForceMetrics(trainRecs, trainTrans, thetas, cm, tierOrder)
	totTest, _, _, _, _, _, _ := fast.BruteForceMetrics(testRecs, testTrans, thetas, cm, tierOrder)

	// 2. Full horizon without warmup
	fullRecs, _, fullTrans, _ := fast.ReplayObjectAlpha(obj, alpha, startDay, warmup, endDay, endDay, 0)
	totFull, _, _, _, _, _, _ := fast.BruteForceMetrics(fullRecs, fullTrans, thetas, cm, tierOrder)

	sumParts := totTrain + totTest
	if math.Abs(sumParts-totFull) > 1e-9 {
		t.Errorf("train (%.4f) + test (%.4f) = %.4f != full (%.4f)", totTrain, totTest, sumParts, totFull)
	}
}

// TestU_SPLIT_02 verifies score is carried across the split boundary without reset.
func TestU_SPLIT_02(t *testing.T) {
	rng := rand.New(rand.NewPCG(888, 999))
	obj := makeRandomObject("obj", 20, rng)
	alpha := 0.4

	splitDay := int64(10)
	trainRecs, testRecs, _, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, splitDay, 20, 0)

	if len(trainRecs) == 0 || len(testRecs) == 0 {
		t.Fatal("empty records in train or test")
	}

	// Score at the first day of test must be > 0 and follow the continuous EWMA chain
	firstTestScore := testRecs[0].Score
	if firstTestScore == 0 {
		t.Error("test window score reset to 0 at split boundary")
	}

	// Compare with single continuous replay
	fullRecs, _, _, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 20, 20, 0)

	// Find record on splitDay in fullRecs
	for _, fr := range fullRecs {
		if fr.Day == testRecs[0].Day {
			if fr.Score != testRecs[0].Score {
				t.Errorf("score mismatch at split boundary day %d: test=%.9f, full=%.9f",
					fr.Day, testRecs[0].Score, fr.Score)
			}
			break
		}
	}
}

// TestU_SPLIT_03 verifies mutual exclusivity of train_fraction and split_day and valid split bounds.
// Spec: §14.3 U-SPLIT-03, FIX_v1 §5.2, §11.2.
func TestU_SPLIT_03(t *testing.T) {
	baseJSON := `{
  "schema": "rgw-tiering-algo/experiment/v2",
  "generator_config": "synthetic.json",
  "cost": "cost.json",
  "base_policy": "policy.json",
  "day_seconds": 86400,
  "warmup_days": 2,
  "objective": {"minimize": "total_cost", "constraints": []},
  "alpha_grid": [0.1],
  "refine_top": 1,
  "refine_points": 1,
  "refine_rounds": 0,
  "theta_grid": {"min": 0.001, "max": 10.0, "rel_step": 0.1, "max_points": 100},
  "k_per_alpha": 1,
  "top_k": 1,
  "min_object_size_candidates": [0],
  "cd": {"restarts": 1, "max_rounds": 1, "seed": 1},
  "workers": 1,
  "max_objects": 10,
  "max_records": 100,
  "max_object_days": 1000
}`

	makeJSON := func(extra string) []byte {
		return []byte(strings.Replace(baseJSON, `"warmup_days": 2,`, `"warmup_days": 2, `+extra+`,`, 1))
	}

	// 1. Both present (even if one is 0 or negative) -> error
	bothCases := []string{
		`"train_fraction": 0.6, "split_day": 100`,
		`"train_fraction": 0.0, "split_day": 100`,
		`"train_fraction": 0.6, "split_day": 0`,
		`"train_fraction": -0.5, "split_day": 100`,
		`"train_fraction": 0.6, "split_day": -10`,
	}
	for _, c := range bothCases {
		if _, err := config.Parse(makeJSON(c), "exp.json"); err == nil {
			t.Errorf("expected error when both present for %s, got nil", c)
		}
	}

	// 2. Neither present -> error
	if _, err := config.Parse(makeJSON(""), "exp.json"); err == nil {
		t.Error("expected error when neither train_fraction nor split_day is present")
	}

	// 3. Exactly one present -> parses
	expFrac, err := config.Parse(makeJSON(`"train_fraction": 0.5`), "exp.json")
	if err != nil {
		t.Fatalf("valid train_fraction failed: %v", err)
	}
	expDay, err := config.Parse(makeJSON(`"split_day": 15`), "exp.json")
	if err != nil {
		t.Fatalf("valid split_day failed: %v", err)
	}

	// 4. split outside (trainStart, end)
	// meta: start=10, n_days=10 -> end=20. warmup=2 -> trainStart=12.
	meta := trace.Meta{StartDay: 10, NDays: 10}

	// Valid split_day=15 (12 < 15 < 20)
	if _, err := expDay.Windows(meta); err != nil {
		t.Errorf("expected valid window for split_day=15, got %v", err)
	}

	// Invalid split_day <= trainStart: split_day=12 or 10
	expDayLe := *expDay
	expDayLe.SplitDay = 12
	if _, err := expDayLe.Windows(meta); err == nil {
		t.Error("expected error when split_day == trainStart")
	}

	expDayLt := *expDay
	expDayLt.SplitDay = 10
	if _, err := expDayLt.Windows(meta); err == nil {
		t.Error("expected error when split_day < trainStart")
	}

	// Invalid split_day >= end: split_day=20 or 25
	expDayGe := *expDay
	expDayGe.SplitDay = 20
	if _, err := expDayGe.Windows(meta); err == nil {
		t.Error("expected error when split_day == end")
	}

	expDayGt := *expDay
	expDayGt.SplitDay = 25
	if _, err := expDayGt.Windows(meta); err == nil {
		t.Error("expected error when split_day > end")
	}

	// Valid train_fraction: 0.5 -> floor((20-12)*0.5) = 4 -> split = 16. (12 < 16 < 20)
	if win, err := expFrac.Windows(meta); err != nil || win.Split != 16 {
		t.Errorf("expected split=16, got win=%+v, err=%v", win, err)
	}
}
