// SPDX-License-Identifier: LGPL-2.1-or-later

// Package viterbi tests the Viterbi dynamic programming lower bound and its invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §10, docs/PLANS/algo/FIX_v1.md §5.6, §11.2, docs/PLANS/algo/FIX_v2.md §10.2
// Key Invariant: A6: OPT <= cost of any causal policy; exact agreement with brute-force state search.
// Boundary: Unit tests for Viterbi DP steps, traceback paths, and window boundaries.

package viterbi_test

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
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

	oneGiB := int64(1024 * 1024 * 1024)
	obj := &aggregate.Object{
		ID:        "note_obj",
		CreateDay: 0,
		EndDay:    4,
		Size:      oneGiB,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 3},
		},
	}

	tiers := []string{"HOT", "COLD"}
	res, path := viterbi.SolveObjectPath(obj, cm, tiers, 0, 4, 0, false)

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
		if path[d] != expectedPath[d] {
			t.Errorf("Day %d path tier = %d (%s); want %d (%s)",
				d, path[d], tiers[path[d]], expectedPath[d], tiers[expectedPath[d]])
		}
	}

	// Verify summary mode matches traceback mode
	resSummary := viterbi.SolveObject(obj, cm, tiers, 0, 4, 0, false)
	if math.Abs(resSummary.TotalCost-res.TotalCost) > 1e-9 {
		t.Errorf("summary mode TotalCost = %.4f != traceback %.4f", resSummary.TotalCost, res.TotalCost)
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
		ID:        "note_obj",
		CreateDay: 0,
		EndDay:    4,
		Size:      oneGiB,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 3},
		},
	}

	tiers := []string{"HOT", "COLD"}
	res, path := viterbi.SolveObjectPath(obj, cm, tiers, 0, 2, 0, false)

	if math.Abs(res.TotalCost-6.0) > 1e-9 {
		t.Errorf("OPT cut at day 2 total cost = %.4f; want 6.0", res.TotalCost)
	}
	expectedPath := []int{0, 0} // HOT, HOT
	for d := 0; d < 2; d++ {
		if path[d] != expectedPath[d] {
			t.Errorf("Day %d path = %d; want %d", d, path[d], expectedPath[d])
		}
	}

	resSummary := viterbi.SolveObject(obj, cm, tiers, 0, 2, 0, false)
	if math.Abs(resSummary.TotalCost-res.TotalCost) > 1e-9 {
		t.Errorf("summary mode TotalCost = %.4f != traceback %.4f", resSummary.TotalCost, res.TotalCost)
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
		ID:        "test_obj",
		CreateDay: 0,
		EndDay:    int64(numDays),
		Size:      oneMiB,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 10},
			{Day: 1, Count: 1},
			{Day: 2, Count: 0},
			{Day: 3, Count: 2},
			{Day: 4, Count: 0},
		},
	}

	viterbiRes := viterbi.SolveObject(obj, cm, tiers, 0, int64(numDays), 0, false)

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
		ID:        "mid_life_obj",
		CreateDay: 0,
		EndDay:    20,
		Size:      oneMiB,
		Accesses: []aggregate.DayCount{
			{Day: 10, Count: 5},
			{Day: 12, Count: 1},
		},
	}

	// Mid-life window [10, 15)
	optFree := viterbi.SolveObject(obj, cm, tiers, 10, 15, 0, true)
	optFixed := viterbi.SolveObject(obj, cm, tiers, 10, 15, 0, false)

	if optFree.TotalCost > optFixed.TotalCost+1e-9 {
		t.Errorf("free initial tier OPT (%.4f) should be <= fixed initial tier OPT (%.4f)",
			optFree.TotalCost, optFixed.TotalCost)
	}
}

// TestU_VIT_06 tests warmup 3: object created before trainStart vs object created in train,
// OPT train <= causal policy cost, free initial tier on old object, fixed initial tier on new object,
// and full window superadditivity (full >= train + test).
func TestU_VIT_06(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	oneMiB := int64(1024 * 1024)

	// Object 1: created at day 0 (before trainStart = 3), alive until day 15.
	// Accesses during warmup: 0 accesses.
	objOld := &aggregate.Object{
		ID:        "old_obj",
		CreateDay: 0,
		EndDay:    15,
		Size:      oneMiB,
		Accesses: []aggregate.DayCount{
			{Day: 5, Count: 1},
		},
	}

	// Object 2: created at day 4 (inside train window [3, 10)), alive until day 15.
	objNew := &aggregate.Object{
		ID:        "new_obj",
		CreateDay: 4,
		EndDay:    15,
		Size:      oneMiB,
		Accesses: []aggregate.DayCount{
			{Day: 6, Count: 1},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{objOld, objNew},
		Config:  aggregate.Config{StartDay: 0, NDays: 15},
	}

	trainStart := int64(3)
	split := int64(10)
	end := int64(15)

	trainOpt := viterbi.SolveDataset(ds, cm, tiers, trainStart, split, 0)
	testOpt := viterbi.SolveDataset(ds, cm, tiers, split, end, 0)
	fullOpt := viterbi.SolveDataset(ds, cm, tiers, trainStart, end, 0)

	// Old object in train: c < trainStart -> free = true, move cost at day 3 is 0 if it chooses cold tier
	resOldTrain := viterbi.SolveObject(objOld, cm, tiers, trainStart, split, 0, true)
	resOldFixed := viterbi.SolveObject(objOld, cm, tiers, trainStart, split, 0, false)
	if resOldTrain.TotalCost > resOldFixed.TotalCost+1e-9 {
		t.Errorf("free initial tier for old object should give <= fixed initial tier")
	}

	// New object in train: c >= trainStart -> free = false, begins at initial tier 0 (STANDARD)
	resNewTrainFree := viterbi.SolveObject(objNew, cm, tiers, trainStart, split, 0, true)
	resNewTrainFixed := viterbi.SolveObject(objNew, cm, tiers, trainStart, split, 0, false)
	if resNewTrainFixed.TotalCost < resNewTrainFree.TotalCost-1e-9 {
		t.Errorf("new object fixed should be >= free")
	}

	// Oracle causal policy cost on train:
	// A policy starting at i0 and transitioning causal to GLACIER must pay at least as much as OPT
	var causalPolicyCost float64
	// objOld starts in whatever tier it was demoted to in warmup (e.g. COLD)
	// objNew starts in STANDARD
	causalPolicyCost += cm.DayCost(oneMiB, "COLD", 0)*6 + cm.DayCost(oneMiB, "COLD", 1)         // 7 days of train
	causalPolicyCost += cm.DayCost(oneMiB, "STANDARD", 0)*5 + cm.DayCost(oneMiB, "STANDARD", 1) // 6 days of train for objNew
	if trainOpt.TotalCost > causalPolicyCost+1e-9 {
		t.Errorf("train OPT (%.4f) > causal policy cost (%.4f)", trainOpt.TotalCost, causalPolicyCost)
	}

	// Full window superadditivity: full >= train + test
	// Because test has a free tier choice reset at split, whereas full must maintain continuity
	if fullOpt.TotalCost < trainOpt.TotalCost+testOpt.TotalCost-1e-9 {
		t.Errorf("expected full (%.6f) >= train (%.6f) + test (%.6f)",
			fullOpt.TotalCost, trainOpt.TotalCost, testOpt.TotalCost)
	}
}

// TestU_VIT_07 verifies exact equality between summary mode and traceback mode across 100 random objects,
// TestU_VIT_07 verifies exact equality (==) between summary mode and traceback mode across 100 objects, T in {2,3,4} per FIX_v2 §10.2.
func TestU_VIT_07(t *testing.T) {
	root := findAlgoRoot(t)
	cm3, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	// 4-tier cost model based on cost.aws-us-east-1.json
	costBytes, err := os.ReadFile(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var raw4 map[string]any
	if err := json.Unmarshal(costBytes, &raw4); err != nil {
		t.Fatal(err)
	}
	tiersMap := raw4["tiers"].(map[string]any)
	glacierCopy := make(map[string]any)
	for k, v := range tiersMap["GLACIER"].(map[string]any) {
		glacierCopy[k] = v
	}
	glacierCopy["storage_per_gib_day"] = 5
	glacierCopy["get_per_1000"] = 5000
	glacierCopy["put_per_1000"] = 5000
	glacierCopy["latency_ms"] = 50
	tiersMap["DEEP_ARCHIVE"] = glacierCopy
	transitionsList := raw4["transitions"].([]any)
	for _, tName := range []string{"STANDARD", "COLD", "GLACIER"} {
		transitionsList = append(transitionsList, map[string]any{
			"from": tName, "to": "DEEP_ARCHIVE", "kind": "lifecycle", "per_1000": 3000,
		})
		transitionsList = append(transitionsList, map[string]any{
			"from": "DEEP_ARCHIVE", "to": tName, "kind": "copy", "per_1000": 2000,
		})
	}
	raw4["transitions"] = transitionsList

	cm4Bytes, _ := json.Marshal(raw4)
	tmpDir := t.TempDir()
	cm4Path := filepath.Join(tmpDir, "cost4.json")
	if err := os.WriteFile(cm4Path, cm4Bytes, 0644); err != nil {
		t.Fatal(err)
	}
	cm4, err := cost.Load(cm4Path)
	if err != nil {
		t.Fatalf("load cost4: %v", err)
	}

	tiers2 := []string{"STANDARD", "COLD"}
	tiers3 := []string{"STANDARD", "COLD", "GLACIER"}
	tiers4 := []string{"STANDARD", "COLD", "GLACIER", "DEEP_ARCHIVE"}

	rng := rand.New(rand.NewPCG(2026, 42))

	tCounts := make(map[int]int)

	// 100 random objects, T in {2,3,4} with each T >= 30 objects
	for i := 0; i < 100; i++ {
		var tiers []string
		var cm *cost.Model
		if i < 34 {
			tiers = tiers2
			cm = cm3
		} else if i < 67 {
			tiers = tiers3
			cm = cm3
		} else {
			tiers = tiers4
			cm = cm4
		}
		numTiers := len(tiers)
		tCounts[numTiers]++

		c := int64(rng.IntN(5))
		lifespan := int64(1 + rng.IntN(15))
		e := c + lifespan
		size := int64(1024 * (10 + rng.IntN(1000)))

		var accesses []aggregate.DayCount
		for d := c; d < e; d++ {
			if rng.Float64() < 0.3 {
				accesses = append(accesses, aggregate.DayCount{
					Day:   d,
					Count: uint32(1 + rng.IntN(10)),
				})
			}
		}

		obj := &aggregate.Object{
			ID:        fmt.Sprintf("rand_obj_%d", i),
			CreateDay: c,
			EndDay:    e,
			Size:      size,
			Accesses:  accesses,
		}

		windowStart := int64(rng.IntN(6))
		windowEnd := windowStart + int64(1+rng.IntN(20))
		i0 := rng.IntN(numTiers)
		free := (rng.IntN(2) == 1)

		resSummary := viterbi.SolveObject(obj, cm, tiers, windowStart, windowEnd, i0, free)
		resPath, path := viterbi.SolveObjectPath(obj, cm, tiers, windowStart, windowEnd, i0, free)

		if resSummary.TotalCost != resPath.TotalCost {
			t.Fatalf("obj %d: TotalCost summary (%.17g) != path (%.17g)", i, resSummary.TotalCost, resPath.TotalCost)
		}
		if resSummary.StorageCost != resPath.StorageCost {
			t.Fatalf("obj %d: StorageCost summary (%.17g) != path (%.17g)", i, resSummary.StorageCost, resPath.StorageCost)
		}
		if resSummary.AccessCost != resPath.AccessCost {
			t.Fatalf("obj %d: AccessCost summary (%.17g) != path (%.17g)", i, resSummary.AccessCost, resPath.AccessCost)
		}
		if resSummary.MoveCost != resPath.MoveCost {
			t.Fatalf("obj %d: MoveCost summary (%.17g) != path (%.17g)", i, resSummary.MoveCost, resPath.MoveCost)
		}
		if resSummary.Transitions != resPath.Transitions {
			t.Fatalf("obj %d: Transitions summary (%d) != path (%d)", i, resSummary.Transitions, resPath.Transitions)
		}

		actStart := windowStart
		if obj.CreateDay > actStart {
			actStart = obj.CreateDay
		}
		actEnd := windowEnd
		if obj.EndDay < actEnd {
			actEnd = obj.EndDay
		}
		expectedLen := 0
		if actStart < actEnd {
			expectedLen = int(actEnd - actStart)
		}
		if len(path) != expectedLen {
			t.Fatalf("obj %d: path length %d != expected %d", i, len(path), expectedLen)
		}
	}

	for _, T := range []int{2, 3, 4} {
		if tCounts[T] < 30 {
			t.Fatalf("expected >= 30 objects for T=%d, got %d", T, tCounts[T])
		}
	}
}
