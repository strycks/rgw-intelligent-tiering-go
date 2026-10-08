// Package viterbi tests the Viterbi dynamic programming lower bound and its invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §10, §14.3
// Key Invariant: A6: OPT <= cost of any causal policy; exact agreement with brute-force state search.
// Boundary: Unit tests for Viterbi DP steps, traceback paths, and window boundaries.

package viterbi_test

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/viterbi"
)

func findAlgoRoot(t *testing.T) string {
	t.Helper()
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

// TestU_VIT_01 verifies the note DP table: (3/18, 6/9, 9/10, 12/11), OPT = 11, path: HOT, COLD, COLD, COLD.
func TestU_VIT_01(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	// 1 GiB object with Y = [3, 0, 0, 0] across days 0..3
	oneGiB := int64(1024 * 1024 * 1024)
	obj := &aggregate.Object{
		ID:          "note_obj",
		CreateDay:   0,
		EndDay:      4,
		InitialSize: oneGiB,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 3},
		},
		Sizes: []aggregate.DaySize{
			{Day: 0, SizeBytes: oneGiB},
		},
	}

	tiers := []string{"HOT", "COLD"}
	res := viterbi.SolveObject(obj, cm, tiers, 0, 4, "HOT", false)

	expectedDP := [][]float64{
		{3.0, 18.0},  // Day 0
		{6.0, 9.0},   // Day 1
		{9.0, 10.0},  // Day 2
		{12.0, 11.0}, // Day 3
	}

	if len(res.Steps) != 4 {
		t.Fatalf("expected 4 steps, got %d", len(res.Steps))
	}

	for d := 0; d < 4; d++ {
		gotHot := res.Steps[d].Costs[0]
		gotCold := res.Steps[d].Costs[1]
		wantHot := expectedDP[d][0]
		wantCold := expectedDP[d][1]

		if math.Abs(gotHot-wantHot) > 1e-9 {
			t.Errorf("Day %d HOT cost = %.4f; want %.4f", d, gotHot, wantHot)
		}
		if math.Abs(gotCold-wantCold) > 1e-9 {
			t.Errorf("Day %d COLD cost = %.4f; want %.4f", d, gotCold, wantCold)
		}
	}

	if math.Abs(res.TotalCost-11.0) > 1e-9 {
		t.Errorf("OPT total cost = %.4f; want 11.0", res.TotalCost)
	}

	expectedPath := []int{0, 1, 1, 1} // HOT, COLD, COLD, COLD
	for d := 0; d < 4; d++ {
		if res.Path[d] != expectedPath[d] {
			t.Errorf("Day %d path tier = %d (%s); want %d (%s)",
				d, res.Path[d], tiers[res.Path[d]], expectedPath[d], tiers[expectedPath[d]])
		}
	}
}

// TestU_VIT_02 verifies same note example cut at day 2 gives OPT = 6 at HOT.
func TestU_VIT_02(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	oneGiB := int64(1024 * 1024 * 1024)
	obj := &aggregate.Object{
		ID:          "note_obj",
		CreateDay:   0,
		EndDay:      4,
		InitialSize: oneGiB,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 3},
		},
		Sizes: []aggregate.DaySize{
			{Day: 0, SizeBytes: oneGiB},
		},
	}

	tiers := []string{"HOT", "COLD"}
	res := viterbi.SolveObject(obj, cm, tiers, 0, 2, "HOT", false)

	if math.Abs(res.TotalCost-6.0) > 1e-9 {
		t.Errorf("OPT cut at day 2 total cost = %.4f; want 6.0", res.TotalCost)
	}
	expectedPath := []int{0, 0} // HOT, HOT
	for d := 0; d < 2; d++ {
		if res.Path[d] != expectedPath[d] {
			t.Errorf("Day %d path = %d; want %d", d, res.Path[d], expectedPath[d])
		}
	}
}

// TestU_VIT_04 verifies T = 3, <= 6 days matches brute-force enumeration of all 3^days paths.
func TestU_VIT_04(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	numDays := 5
	oneMiB := int64(1024 * 1024)

	obj := &aggregate.Object{
		ID:          "test_obj",
		CreateDay:   0,
		EndDay:      int64(numDays),
		InitialSize: oneMiB,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 10},
			{Day: 1, Count: 1},
			{Day: 2, Count: 0},
			{Day: 3, Count: 2},
			{Day: 4, Count: 0},
		},
		Sizes: []aggregate.DaySize{
			{Day: 0, SizeBytes: oneMiB},
		},
	}

	viterbiRes := viterbi.SolveObject(obj, cm, tiers, 0, int64(numDays), "STANDARD", false)

	// Brute-force enumeration of all 3^5 = 243 paths
	minBrute := math.Inf(1)
	var recurse func(dayIdx int, prevTier string, currentCost float64)
	recurse = func(dayIdx int, prevTier string, currentCost float64) {
		if dayIdx == numDays {
			if currentCost < minBrute {
				minBrute = currentCost
			}
			return
		}
		y := uint32(0)
		for _, a := range obj.Accesses {
			if a.Day == int64(dayIdx) {
				y = a.Count
			}
		}

		for _, tName := range tiers {
			mv := cm.MoveCost(oneMiB, prevTier, tName)
			dc := cm.DayCost(oneMiB, tName, y)
			recurse(dayIdx+1, tName, currentCost+mv+dc)
		}
	}

	recurse(0, "STANDARD", 0.0)

	if math.Abs(viterbiRes.TotalCost-minBrute) > 1e-9 {
		t.Errorf("Viterbi cost %.9f != Brute force cost %.9f", viterbiRes.TotalCost, minBrute)
	}
}

// TestU_VIT_05 verifies that mid-life window with free initial tier gives OPT <= OPT with fixed initial tier.
func TestU_VIT_05(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	oneMiB := int64(1024 * 1024)

	obj := &aggregate.Object{
		ID:          "mid_life_obj",
		CreateDay:   0,
		EndDay:      20,
		InitialSize: oneMiB,
		Accesses: []aggregate.DayCount{
			{Day: 10, Count: 5},
			{Day: 12, Count: 1},
		},
		Sizes: []aggregate.DaySize{
			{Day: 0, SizeBytes: oneMiB},
		},
	}

	// Mid-life window [10, 15)
	optFree := viterbi.SolveObject(obj, cm, tiers, 10, 15, "STANDARD", true)
	optFixed := viterbi.SolveObject(obj, cm, tiers, 10, 15, "STANDARD", false)

	if optFree.TotalCost > optFixed.TotalCost+1e-9 {
		t.Errorf("free initial tier OPT (%.4f) should be <= fixed initial tier OPT (%.4f)",
			optFree.TotalCost, optFixed.TotalCost)
	}
}
