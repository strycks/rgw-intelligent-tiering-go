// Package fast tests dataset window splitting, score continuity across split boundaries, and config validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9.3, §14.3
// Key Invariant: Unbroken EWMA state continuity across split boundary; additive window cost partitioning.
// Boundary: Unit tests for train/test partitioning rules and split configurations.

package fast_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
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

// TestU_SPLIT_03 verifies mutual exclusivity of train_fraction and split_day.
func TestU_SPLIT_03(t *testing.T) {
	// Both present -> error
	if err := ValidateSplitConfig(0.6, 100); err == nil {
		t.Error("expected error when both train_fraction and split_day are provided")
	}

	// Neither present -> error
	if err := ValidateSplitConfig(0.0, 0); err == nil {
		t.Error("expected error when neither train_fraction nor split_day is provided")
	}

	// Exactly one -> valid
	if err := ValidateSplitConfig(0.6, 0); err != nil {
		t.Errorf("unexpected error for valid train_fraction: %v", err)
	}
	if err := ValidateSplitConfig(0.0, 100); err != nil {
		t.Errorf("unexpected error for valid split_day: %v", err)
	}
}
