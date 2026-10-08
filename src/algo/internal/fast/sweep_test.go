// Package fast tests fast threshold sweep algorithms, difference arrays, and coordinate descent.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11, §14.3
// Key Invariant: A5: Fast cost equals brute force cost within 1e-9 relative error.
// Boundary: Unit tests comparing fast prefix sum / difference array results with brute force.

package fast_test

import (
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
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

func makeRandomObject(id string, numDays int, rng *rand.Rand) *aggregate.Object {
	obj := &aggregate.Object{
		ID:          id,
		CreateDay:   0,
		EndDay:      int64(numDays),
		InitialSize: 1024 * 1024,
		Sizes:       []aggregate.DaySize{{Day: 0, SizeBytes: 1024 * 1024}},
	}
	for d := 0; d < numDays; d++ {
		if rng.Float64() < 0.6 {
			cnt := uint32(1 + rng.IntN(5))
			obj.Accesses = append(obj.Accesses, aggregate.DayCount{Day: int64(d), Count: cnt})
		}
	}
	return obj
}

// TestU_SW_01 verifies T = 2 fast cost equals brute force across 50 random traces (rel error <= 1e-9).
func TestU_SW_01(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tierOrder := []string{"HOT", "COLD"}
	thetaGrid := []float64{0.1, 0.25, 0.5, 1.0, 2.0, 5.0}
	alpha := 0.3

	rng := rand.New(rand.NewPCG(42, 101))
	for tr := 0; tr < 50; tr++ {
		obj := makeRandomObject("obj", 15, rng)
		recs, _, trans, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 15, 15, 0)
		sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

		ps := fast.BuildPrefixSums(recs, cm, tierOrder)
		mvFast := fast.Build1DMoveDiff(trans, thetaGrid, cm, tierOrder)

		for i, th0 := range thetaGrid {
			th := []float64{th0}
			dFast, _, _, _, _, _ := ps.DayMetrics(recs, th, tierOrder)
			totalFast := dFast + mvFast[i]

			totBrute, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, th, cm, tierOrder)

			if totalFast == 0 && totBrute == 0 {
				continue
			}
			relErr := math.Abs(totalFast-totBrute) / math.Max(totalFast, totBrute)
			if relErr > 1e-9 {
				t.Fatalf("trace %d theta %.2f: fast %.9f != brute %.9f (relErr %.4e)", tr, th0, totalFast, totBrute, relErr)
			}
		}
	}
}

// TestU_SW_02 verifies 1D difference array move cost equals exact brute-force transition count.
func TestU_SW_02(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"HOT", "COLD"}
	thetaGrid := []float64{0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 4.0}
	alpha := 0.4
	rng := rand.New(rand.NewPCG(777, 888))

	for tr := 0; tr < 20; tr++ {
		obj := makeRandomObject("obj", 20, rng)
		recs, _, trans, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 20, 20, 0)

		mvFast := fast.Build1DMoveDiff(trans, thetaGrid, cm, tierOrder)

		for i, th0 := range thetaGrid {
			th := []float64{th0}
			_, _, _, mvBrute, _, _, movesBrute := fast.BruteForceMetrics(recs, trans, th, cm, tierOrder)

			if math.Abs(mvFast[i]-mvBrute) > 1e-9 {
				t.Errorf("trace %d theta %.2f: fast move cost %.4f != brute move cost %.4f (brute moves %d)",
					tr, th0, mvFast[i], mvBrute, movesBrute)
			}
		}
	}
}

// TestU_SW_03 verifies 2D grid cost for T = 3 equals brute force on all valid pairs (rel error <= 1e-9).
func TestU_SW_03(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	thetaGrid := []float64{0.1, 0.5, 1.0, 2.0, 4.0}
	alpha := 0.25
	rng := rand.New(rand.NewPCG(333, 444))

	for tr := 0; tr < 10; tr++ {
		obj := makeRandomObject("obj", 15, rng)
		recs, _, trans, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 15, 15, 0)
		sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

		ps := fast.BuildPrefixSums(recs, cm, tierOrder)
		mv2D := fast.Build2DMoveDiff(trans, thetaGrid, thetaGrid, cm, tierOrder)

		for i := 0; i < len(thetaGrid); i++ {
			for j := 0; j < len(thetaGrid); j++ {
				th0 := thetaGrid[i]
				th1 := thetaGrid[j]
				if th0 <= th1 {
					continue
				}
				th := []float64{th0, th1}
				dFast, _, _, _, _, _ := ps.DayMetrics(recs, th, tierOrder)
				totFast := dFast + mv2D[i][j]

				totBrute, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, th, cm, tierOrder)

				if totFast == 0 && totBrute == 0 {
					continue
				}
				relErr := math.Abs(totFast-totBrute) / math.Max(totFast, totBrute)
				if relErr > 1e-9 {
					t.Fatalf("trace %d thetas (%.2f, %.2f): fast %.9f != brute %.9f", tr, th0, th1, totFast, totBrute)
				}
			}
		}
	}
}

// TestU_SW_04 verifies score exactly matching grid theta belongs to hotter tier (matching policy.Desired).
func TestU_SW_04(t *testing.T) {
	p := fast.MakePolicy([]string{"HOT", "COLD"}, []float64{1.0})
	// s = 1.0 equals min_score of HOT -> should be HOT (tier 0)
	desired := p.Desired(1.0)
	if desired != 0 || p.Tiers[desired].StorageClass != "HOT" {
		t.Errorf("Desired(1.0) = %d (%s); want 0 (HOT)", desired, p.Tiers[desired].StorageClass)
	}
	tierIdx := fast.TierForScore(1.0, []float64{1.0}, 2)
	if tierIdx != 0 {
		t.Errorf("TierForScore(1.0) = %d; want 0", tierIdx)
	}
}

// TestU_SW_05 verifies constraint metrics (cold_access_ratio, mean_latency_ms) match brute force (rel error <= 1e-9).
func TestU_SW_05(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	thetas := []float64{2.0, 0.5}
	alpha := 0.3
	rng := rand.New(rand.NewPCG(555, 666))

	obj := makeRandomObject("obj", 30, rng)
	recs, _, trans, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 30, 30, 0)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

	ps := fast.BuildPrefixSums(recs, cm, tierOrder)
	_, _, _, fastCold, fastLat, _ := ps.DayMetrics(recs, thetas, tierOrder)

	_, _, _, _, bruteCold, bruteLat, _ := fast.BruteForceMetrics(recs, trans, thetas, cm, tierOrder)

	if math.Abs(fastCold-bruteCold) > 1e-9 {
		t.Errorf("cold_access_ratio: fast %.9f != brute %.9f", fastCold, bruteCold)
	}
	if math.Abs(fastLat-bruteLat) > 1e-9 {
		t.Errorf("mean_latency_ms: fast %.9f != brute %.9f", fastLat, bruteLat)
	}
}

// TestU_SW_06 verifies T = 4 coordinate descent cost matches brute force and is monotonic.
func TestU_SW_06(t *testing.T) {
	// Synthesize a 4-tier model
	cm := &cost.Model{
		Tiers: map[string]cost.Tier{
			"T0": {Media: "m", StoragePerGiBDay: 100, GetPer1000: 10, LatencyMs: 5},
			"T1": {Media: "m", StoragePerGiBDay: 50, GetPer1000: 20, LatencyMs: 10},
			"T2": {Media: "m", StoragePerGiBDay: 20, GetPer1000: 50, LatencyMs: 20},
			"T3": {Media: "m", StoragePerGiBDay: 5, GetPer1000: 100, LatencyMs: 50},
		},
		Media: map[string]cost.Media{"m": {IOPerGiB: 100}},
	}
	tierOrder := []string{"T0", "T1", "T2", "T3"}
	grid := []float64{0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0}

	rng := rand.New(rand.NewPCG(1212, 3434))
	obj := makeRandomObject("obj", 20, rng)
	recs, _, trans, _ := fast.ReplayObjectAlpha(obj, 0.3, 0, 0, 20, 20, 0)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

	objConfig := fast.ObjectiveConfig{Minimize: "total_cost"}
	baseThetas := []float64{5.0, 2.0, 0.5}

	cand := fast.CoordinateDescent(recs, trans, grid, cm, tierOrder, objConfig, baseThetas, 3, 5, 42)

	// 1. Verify candidate cost equals brute force
	totBrute, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, cand.Thetas, cm, tierOrder)
	if math.Abs(cand.TotalCostTrain-totBrute) > 1e-9 {
		t.Errorf("CD candidate cost %.9f != brute force %.9f", cand.TotalCostTrain, totBrute)
	}

	// 2. Cost <= initial point
	initCost, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, baseThetas, cm, tierOrder)
	if cand.TotalCostTrain > initCost+1e-9 {
		t.Errorf("CD candidate cost %.4f > initial cost %.4f", cand.TotalCostTrain, initCost)
	}

	// 3. Monotonic thetas: th0 > th1 > th2
	for j := 0; j < len(cand.Thetas)-1; j++ {
		if cand.Thetas[j] <= cand.Thetas[j+1] {
			t.Errorf("theta non-monotonic: theta[%d]=%.2f <= theta[%d]=%.2f",
				j, cand.Thetas[j], j+1, cand.Thetas[j+1])
		}
	}
}

// TestU_SW_07 verifies T = 3 coordinate descent cost >= grid 2D optimum, and grid optimum = brute optimum.
func TestU_SW_07(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	grid := []float64{0.2, 0.5, 1.0, 2.0, 4.0}
	rng := rand.New(rand.NewPCG(987, 654))

	obj := makeRandomObject("obj", 15, rng)
	recs, _, trans, _ := fast.ReplayObjectAlpha(obj, 0.3, 0, 0, 15, 15, 0)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

	objConfig := fast.ObjectiveConfig{Minimize: "total_cost"}
	baseThetas := []float64{2.0, 0.5}

	// Grid 2D optimum
	ps := fast.BuildPrefixSums(recs, cm, tierOrder)
	mv2D := fast.Build2DMoveDiff(trans, grid, grid, cm, tierOrder)
	minGrid := math.Inf(1)
	minBrute := math.Inf(1)

	for i := 0; i < len(grid); i++ {
		for j := 0; j < len(grid); j++ {
			th0 := grid[i]
			th1 := grid[j]
			if th0 <= th1 {
				continue
			}
			th := []float64{th0, th1}
			dFast, _, _, _, _, _ := ps.DayMetrics(recs, th, tierOrder)
			totFast := dFast + mv2D[i][j]
			if totFast < minGrid {
				minGrid = totFast
			}

			totB, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, th, cm, tierOrder)
			if totB < minBrute {
				minBrute = totB
			}
		}
	}

	if math.Abs(minGrid-minBrute) > 1e-9 {
		t.Errorf("grid optimum %.9f != brute optimum %.9f", minGrid, minBrute)
	}

	// Coordinate descent optimum
	cdCand := fast.CoordinateDescent(recs, trans, grid, cm, tierOrder, objConfig, baseThetas, 3, 5, 42)
	if cdCand.TotalCostTrain < minGrid-1e-9 {
		t.Errorf("CD found cost %.9f lower than exhaustive 2D grid optimum %.9f (impossible)", cdCand.TotalCostTrain, minGrid)
	}
}

// TestU_SW_08 verifies object with size < min_object_size_bytes has cost independent of theta.
func TestU_SW_08(t *testing.T) {
	minSize := int64(1048576) // 1 MiB
	smallSize := int64(65536) // 64 KiB < 1 MiB

	obj := &aggregate.Object{
		ID:          "small_obj",
		CreateDay:   0,
		EndDay:      10,
		InitialSize: smallSize,
		Accesses:    []aggregate.DayCount{{Day: 1, Count: 2}},
	}

	// Replay with minObjectSizeBytes = 1048576
	recs, _, trans, _ := fast.ReplayObjectAlpha(obj, 0.3, 0, 0, 10, 10, minSize)

	// Since smallSize < minSize, no records or transitions should be emitted for threshold sweep
	if len(recs) != 0 {
		t.Errorf("expected 0 records for too-small object, got %d", len(recs))
	}
	if len(trans) != 0 {
		t.Errorf("expected 0 transitions for too-small object, got %d", len(trans))
	}
}

// TestU_SW_09 verifies that when no candidate is feasible, has_feasible is false.
func TestU_SW_09(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	grid := []float64{0.5, 1.0, 2.0}

	// Impossible constraint: cold_access_ratio max -1.0
	obj := fast.ObjectiveConfig{
		Minimize: "total_cost",
		Constraints: []fast.ConstraintConfig{
			{Metric: "cold_access_ratio", Max: -1.0},
		},
	}

	rng := rand.New(rand.NewPCG(111, 222))
	testObj := makeRandomObject("obj", 10, rng)
	recs, _, trans, _ := fast.ReplayObjectAlpha(testObj, 0.3, 0, 0, 10, 10, 0)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

	sweepRes := fast.SweepAlphas(
		recs, recs, trans, trans,
		[]float64{0.3}, grid, cm, tierOrder, obj,
		5, 5, 0, 0, 0, 1,
	)

	if sweepRes.HasFeasible {
		t.Error("expected has_feasible = false under impossible constraint")
	}
}
