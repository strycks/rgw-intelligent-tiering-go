// SPDX-License-Identifier: LGPL-2.1-or-later

// Package fast tests window partitioning, score continuity, and split validation rules.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11.4, §14.3, docs/PLANS/algo/FIX_v1.md §5.2, §11.2, docs/PLANS/algo/FIX_v2.md §5.3, §10.2
// Key Invariant: Warmup-train-test cost additivity; score continuity across split boundaries.
// Boundary: Unit tests for dataset horizon splitting.

package fast_test

import (
	"math"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/testoracle"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_SPLIT_01 verifies warmup 3 days: cost(train) + cost(test) of a candidate via fast.Evaluate
// equals oracle cost on [trainStart, end).
func TestU_SPLIT_01(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	thetas := []float64{1.0, 0.25}
	alpha := 0.3
	warmup := int64(3)
	split := int64(10)
	end := int64(15)

	rng := rand.New(rand.NewPCG(543, 210))
	obj := makeRandomObject("obj", int(end), rng)
	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config:  aggregate.Config{StartDay: 0, NDays: end},
	}

	w := config.Windows{Start: 0, TrainStart: warmup, Split: split, End: end}
	evalTrain, evalTest, err := fast.Evaluate(ds, cm, tiers, 0, alpha, thetas, 0, w)
	if err != nil {
		t.Fatalf("Evaluate error: %v", err)
	}

	oracleFull, err := testoracle.SimulateWindow(ds, cm, tiers, 0, alpha, thetas, 0, warmup, end)
	if err != nil {
		t.Fatalf("SimulateWindow error: %v", err)
	}

	sumParts := evalTrain.Total + evalTest.Total
	if math.Abs(sumParts-oracleFull.Total) > 1e-9 {
		t.Errorf("train (%.6f) + test (%.6f) = %.6f != oracle full (%.6f)",
			evalTrain.Total, evalTest.Total, sumParts, oracleFull.Total)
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

	firstTestScore := testRecs[0].Score
	if firstTestScore == 0 {
		t.Error("test window score reset to 0 at split boundary")
	}

	fullRecs, _, _, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 20, 20, 0)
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

// TestU_SPLIT_03 verifies mutual exclusivity of train_fraction and split_day and valid split bounds per FIX_v2 §10.2.
func TestU_SPLIT_03(t *testing.T) {
	meta := trace.Meta{
		NDays: 10,
	}

	tfVal := 0.7
	sd7 := int64(7)
	sd10 := int64(10)
	sd11 := int64(11)
	sd2 := int64(2)
	sd1 := int64(1)
	sd5 := int64(5)

	// 1. Both train_fraction and split_day present -> error
	expBoth := &config.Experiment{
		WarmupDays:    0,
		TrainFraction: &tfVal,
		SplitDay:      &sd7,
	}
	if _, err := expBoth.Windows(meta); err == nil {
		t.Errorf("expected error when both train_fraction and split_day present, got nil")
	}

	// 2. Neither train_fraction nor split_day -> error
	expNeither := &config.Experiment{
		WarmupDays: 0,
	}
	if _, err := expNeither.Windows(meta); err == nil {
		t.Errorf("expected error when neither train_fraction nor split_day present, got nil")
	}

	// 3. Split day >= n_days (split_day == 10 and split_day == 11) -> error
	expAtEnd := &config.Experiment{
		WarmupDays: 2,
		SplitDay:   &sd10,
	}
	if _, err := expAtEnd.Windows(meta); err == nil {
		t.Errorf("expected error when split_day == n_days, got nil")
	}

	expPastEnd := &config.Experiment{
		WarmupDays: 2,
		SplitDay:   &sd11,
	}
	if _, err := expPastEnd.Windows(meta); err == nil {
		t.Errorf("expected error when split_day > n_days, got nil")
	}

	// 4. Split day <= warmup_days (split_day == 2 and split_day == 1 when warmup=2, or split_day <= 5 when warmup=5) -> error
	expAtWarmup := &config.Experiment{
		WarmupDays: 2,
		SplitDay:   &sd2,
	}
	if _, err := expAtWarmup.Windows(meta); err == nil {
		t.Errorf("expected error when split_day == warmup_days, got nil")
	}

	expBeforeWarmup := &config.Experiment{
		WarmupDays: 2,
		SplitDay:   &sd1,
	}
	if _, err := expBeforeWarmup.Windows(meta); err == nil {
		t.Errorf("expected error when split_day < warmup_days, got nil")
	}

	expAtWarmup5 := &config.Experiment{
		WarmupDays: 5,
		SplitDay:   &sd5,
	}
	if _, err := expAtWarmup5.Windows(meta); err == nil {
		t.Errorf("expected error when split_day == warmup_days (5), got nil")
	}

	// 5. Valid split_day
	expValid := &config.Experiment{
		WarmupDays: 2,
		SplitDay:   &sd7,
	}
	w, err := expValid.Windows(meta)
	if err != nil {
		t.Fatalf("unexpected error for valid split_day: %v", err)
	}
	if w.TrainStart != 2 || w.Split != 7 || w.End != 10 {
		t.Errorf("unexpected windows: got %+v", w)
	}
}

func makeRandomObject(id string, numDays int, rng *rand.Rand) *aggregate.Object {
	var accesses []aggregate.DayCount
	for d := 0; d < numDays; d++ {
		if rng.Float64() < 0.4 {
			accesses = append(accesses, aggregate.DayCount{
				Day:   int64(d),
				Count: uint32(1 + rng.IntN(5)),
			})
		}
	}
	return &aggregate.Object{
		ID:        id,
		CreateDay: 0,
		EndDay:    int64(numDays),
		Size:      1048576,
		Accesses:  accesses,
	}
}
