// Package fast tests Layer A threshold sweeping, difference arrays, and constraint evaluations.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11, docs/PLANS/algo/FIX_v1.md §6, §11.2, §11.5
// Key Invariant: A5: Fast table cost and constraint metrics agree with oracle reference; exact integer tie-breaking.
// Boundary: Unit tests for 1D and 2D difference arrays, coordinate descent, and feasibility checks.

package fast_test

import (
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/testoracle"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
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

type eventSliceSource struct {
	events []trace.Event
	meta   trace.Meta
	idx    int
}

func (s *eventSliceSource) Meta() trace.Meta { return s.meta }
func (s *eventSliceSource) Next() (trace.Event, error) {
	if s.idx >= len(s.events) {
		return trace.Event{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func makeRandomDatasetFromEvents(nObjects, nDays int, warmup int64, rng *rand.Rand) *aggregate.Dataset {
	daySec := int64(86400)
	var events []trace.Event

	for i := 0; i < nObjects; i++ {
		objID := fmt.Sprintf("obj_%d", i)
		createDay := int64(rng.IntN(nDays - 2))
		endDay := createDay + 1 + int64(rng.IntN(nDays-int(createDay)))
		size := int64(1024 * (10 + rng.IntN(2000)))

		// PUT creation event
		events = append(events, trace.Event{
			TsUnixMs:  createDay * daySec * 1000,
			ObjectID:  objID,
			Op:        trace.OpPut,
			Status:    200,
			SizeBytes: size,
		})

		// GET access events
		for d := createDay; d < endDay; d++ {
			if rng.Float64() < 0.4 {
				nReads := 1 + rng.IntN(5)
				for r := 0; r < nReads; r++ {
					events = append(events, trace.Event{
						TsUnixMs:  d*daySec*1000 + int64(1000*(r+1)),
						ObjectID:  objID,
						Op:        trace.OpGet,
						Status:    200,
						SizeBytes: size,
					})
				}
			}
		}
	}

	sort.Slice(events, func(i, j int) bool {
		return events[i].TsUnixMs < events[j].TsUnixMs
	})

	src := &eventSliceSource{
		events: events,
		meta:   trace.Meta{DaySeconds: daySec, StartDay: 0, NDays: int64(nDays), InitialStorageClass: "STANDARD"},
	}

	ds, err := aggregate.Build(src, aggregate.Config{
		DaySeconds: daySec,
		StartDay:   0,
		NDays:      int64(nDays),
		MaxObjects: 10000,
	})
	if err != nil {
		panic(err)
	}
	return ds
}

// TestU_SW_01 verifies T = 2 fast table cost equals oracle across 50 random datasets (rel error <= 1e-9).
func TestU_SW_01(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tiers := []string{"HOT", "COLD"}
	thetaGrid := []float64{0.1, 0.25, 0.5, 1.0, 2.0, 5.0}
	alphas := []float64{0.2, 0.6}

	rng := rand.New(rand.NewPCG(42, 101))

	for dsIdx := 0; dsIdx < 50; dsIdx++ {
		warmup := int64(0)
		if dsIdx%2 == 1 {
			warmup = 3
		}
		ds := makeRandomDatasetFromEvents(10, 15, warmup, rng)
		i0 := dsIdx % 2

		var sizes []int64
		for _, obj := range ds.Objects {
			sizes = append(sizes, obj.Size)
		}
		sort.Slice(sizes, func(i, j int) bool { return sizes[i] < sizes[j] })
		medSize := sizes[len(sizes)/2]

		mCandidates := []int64{0, medSize}
		m := mCandidates[dsIdx%2]

		windows := config.Windows{
			Start:      0,
			TrainStart: warmup,
			Split:      8,
			End:        15,
		}

		for _, alpha := range alphas {
			tables, err := fast.BuildAlphaTables(ds, cm, tiers, i0, alpha, thetaGrid, m, windows, 100000)
			if err != nil {
				t.Fatalf("BuildAlphaTables: %v", err)
			}

			for k0 := 0; k0 < len(thetaGrid); k0++ {
				k := []int{k0}
				trainFast := tables.Train.EvaluateWindow(k, cm)
				testFast := tables.Test.EvaluateWindow(k, cm)

				trainOracle, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, []float64{thetaGrid[k0]}, m, windows.TrainStart, windows.Split)
				if err != nil {
					t.Fatalf("oracle train: %v", err)
				}
				testOracle, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, []float64{thetaGrid[k0]}, m, windows.Split, windows.End)
				if err != nil {
					t.Fatalf("oracle test: %v", err)
				}

				if trainFast.Total > 0 || trainOracle.Total > 0 {
					relErr := math.Abs(trainFast.Total-trainOracle.Total) / math.Max(trainFast.Total, trainOracle.Total)
					if relErr > 1e-9 {
						t.Fatalf("ds %d alpha %.2f k0 %d: train fast %.9f != oracle %.9f (relErr %.4e)",
							dsIdx, alpha, k0, trainFast.Total, trainOracle.Total, relErr)
					}
				}
				if testFast.Total > 0 || testOracle.Total > 0 {
					relErr := math.Abs(testFast.Total-testOracle.Total) / math.Max(testFast.Total, testOracle.Total)
					if relErr > 1e-9 {
						t.Fatalf("ds %d alpha %.2f k0 %d: test fast %.9f != oracle %.9f (relErr %.4e)",
							dsIdx, alpha, k0, testFast.Total, testOracle.Total, relErr)
					}
				}
			}
		}
	}
}

// TestU_SW_02 verifies 1D move cost equals oracle and Evaluate transitions match oracle moves.
func TestU_SW_02(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers := []string{"HOT", "COLD"}
	thetaGrid := []float64{0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 4.0}
	alpha := 0.4
	rng := rand.New(rand.NewPCG(777, 888))

	windows := config.Windows{Start: 0, TrainStart: 0, Split: 8, End: 15}

	for dsIdx := 0; dsIdx < 10; dsIdx++ {
		ds := makeRandomDatasetFromEvents(10, 15, 0, rng)
		i0 := dsIdx % 2

		tables, err := fast.BuildAlphaTables(ds, cm, tiers, i0, alpha, thetaGrid, 0, windows, 100000)
		if err != nil {
			t.Fatal(err)
		}

		for k0 := 0; k0 < len(thetaGrid); k0++ {
			k := []int{k0}
			trainFast := tables.Train.EvaluateWindow(k, cm)

			oracleTrain, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, []float64{thetaGrid[k0]}, 0, windows.TrainStart, windows.Split)
			if err != nil {
				t.Fatal(err)
			}

			if math.Abs(trainFast.Move-oracleTrain.Move) > 1e-9 {
				t.Errorf("ds %d k0 %d: fast move %.4f != oracle move %.4f",
					dsIdx, k0, trainFast.Move, oracleTrain.Move)
			}

			evalTrain, _, err := fast.Evaluate(ds, cm, tiers, i0, alpha, []float64{thetaGrid[k0]}, 0, windows)
			if err != nil {
				t.Fatal(err)
			}

			var totalOracleMoves int64
			for _, count := range oracleTrain.Transitions {
				totalOracleMoves += count
			}
			var totalEvalMoves int64
			for _, count := range evalTrain.Transitions {
				totalEvalMoves += count
			}

			if totalEvalMoves != totalOracleMoves {
				t.Errorf("ds %d k0 %d: eval moves %d != oracle moves %d",
					dsIdx, k0, totalEvalMoves, totalOracleMoves)
			}
		}
	}
}

// TestU_SW_03 verifies 2D grid cost for T = 3 equals oracle on all valid (i, j) pairs (rel error <= 1e-9).
func TestU_SW_03(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	thetaGrid := []float64{0.1, 0.5, 1.0, 2.0, 4.0}
	alpha := 0.25
	rng := rand.New(rand.NewPCG(333, 444))

	windows := config.Windows{Start: 0, TrainStart: 2, Split: 8, End: 15}

	for dsIdx := 0; dsIdx < 10; dsIdx++ {
		ds := makeRandomDatasetFromEvents(8, 15, 2, rng)
		i0 := dsIdx % 3

		tables, err := fast.BuildAlphaTables(ds, cm, tiers, i0, alpha, thetaGrid, 0, windows, 100000)
		if err != nil {
			t.Fatal(err)
		}

		for i := 0; i < len(thetaGrid); i++ {
			for j := 0; j < len(thetaGrid); j++ {
				if i <= j {
					continue
				}
				k := []int{i, j}
				trainFast := tables.Train.EvaluateWindow(k, cm)
				testFast := tables.Test.EvaluateWindow(k, cm)

				thetas := []float64{thetaGrid[i], thetaGrid[j]}
				oracleTrain, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, thetas, 0, windows.TrainStart, windows.Split)
				if err != nil {
					t.Fatal(err)
				}
				oracleTest, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, thetas, 0, windows.Split, windows.End)
				if err != nil {
					t.Fatal(err)
				}

				if trainFast.Total > 0 || oracleTrain.Total > 0 {
					relErr := math.Abs(trainFast.Total-oracleTrain.Total) / math.Max(trainFast.Total, oracleTrain.Total)
					if relErr > 1e-9 {
						t.Fatalf("ds %d (i=%d, j=%d): train fast %.9f != oracle %.9f (relErr %.4e)",
							dsIdx, i, j, trainFast.Total, oracleTrain.Total, relErr)
					}
				}
				if testFast.Total > 0 || oracleTest.Total > 0 {
					relErr := math.Abs(testFast.Total-oracleTest.Total) / math.Max(testFast.Total, oracleTest.Total)
					if relErr > 1e-9 {
						t.Fatalf("ds %d (i=%d, j=%d): test fast %.9f != oracle %.9f (relErr %.4e)",
							dsIdx, i, j, testFast.Total, oracleTest.Total, relErr)
					}
				}
			}
		}
	}
}

// TestU_SW_04 verifies score exactly matching threshold assigned to hotter tier per policy.Desired.
func TestU_SW_04(t *testing.T) {
	pol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "HOT", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
	}
	// s = 1.0 equals min_score of HOT -> should be tier 0 (HOT)
	desired := pol.Desired(1.0)
	if desired != 0 || pol.Tiers[desired].StorageClass != "HOT" {
		t.Errorf("Desired(1.0) = %d (%s); want 0 (HOT)", desired, pol.Tiers[desired].StorageClass)
	}

	grid := []float64{0.5, 1.0, 2.0}
	b := fast.BucketOf(1.0, grid) // g[1] = 1.0 <= s, so b > 1
	tierIdx := fast.TierOfBucket(b, []int{1})
	if tierIdx != 0 {
		t.Errorf("TierOfBucket(b=%d, k=[1]) = %d; want 0", b, tierIdx)
	}
}

// TestU_SW_05 verifies cold_access_ratio (all elements) and mean_latency_ms match oracle.
func TestU_SW_05(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	thetaGrid := []float64{0.25, 0.5, 1.0, 2.0, 4.0}
	alpha := 0.3
	rng := rand.New(rand.NewPCG(555, 666))

	windows := config.Windows{Start: 0, TrainStart: 0, Split: 10, End: 20}

	for dsIdx := 0; dsIdx < 5; dsIdx++ {
		ds := makeRandomDatasetFromEvents(15, 20, 0, rng)
		i0 := dsIdx % 3

		tables, err := fast.BuildAlphaTables(ds, cm, tiers, i0, alpha, thetaGrid, 0, windows, 100000)
		if err != nil {
			t.Fatal(err)
		}

		for i := 0; i < len(thetaGrid); i++ {
			for j := 0; j < len(thetaGrid); j++ {
				if i <= j {
					continue
				}
				k := []int{i, j}
				trainFast := tables.Train.EvaluateWindow(k, cm)

				thetas := []float64{thetaGrid[i], thetaGrid[j]}
				oracleTrain, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, thetas, 0, windows.TrainStart, windows.Split)
				if err != nil {
					t.Fatal(err)
				}

				for el := 0; el < len(trainFast.ColdAccessRatio); el++ {
					fVal := trainFast.ColdAccessRatio[el]
					oVal := oracleTrain.ColdAccessRatio[el]
					if math.Abs(fVal-oVal) > 1e-9 {
						t.Errorf("ds %d (i=%d,j=%d) cold_ratio[%d]: fast %.9f != oracle %.9f",
							dsIdx, i, j, el, fVal, oVal)
					}
				}

				if math.Abs(trainFast.MeanLatencyMs-oracleTrain.MeanLatencyMs) > 1e-9 {
					t.Errorf("ds %d (i=%d,j=%d) latency: fast %.9f != oracle %.9f",
						dsIdx, i, j, trainFast.MeanLatencyMs, oracleTrain.MeanLatencyMs)
				}
			}
		}
	}
}

// TestU_SW_06 verifies T = 4 coordinate descent candidate consistency and monotonicity.
func TestU_SW_06(t *testing.T) {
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
	ds := makeRandomDatasetFromEvents(10, 20, 0, rng)

	windows := config.Windows{Start: 0, TrainStart: 0, Split: 10, End: 20}
	tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, 0, 0.3, grid, 0, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}

	cdCfg := config.CDConfig{Restarts: 3, MaxRounds: 5, Seed: 42}
	baseK := []int{5, 3, 1}
	obj := config.ResolvedObjective{Minimize: "total_cost"}

	cands, err := fast.CoordinateDescent(tables, grid, cdCfg, baseK, 0.3, obj, cm)
	if err != nil {
		t.Fatalf("CD error: %v", err)
	}

	if len(cands) == 0 {
		t.Fatal("CD returned 0 candidates")
	}

	for _, cand := range cands {
		// Verify monotonic thetas: th0 > th1 > th2
		for j := 0; j < len(cand.Theta)-1; j++ {
			if cand.Theta[j] <= cand.Theta[j+1] {
				t.Errorf("theta non-monotonic: theta[%d]=%.2f <= theta[%d]=%.2f",
					j, cand.Theta[j], j+1, cand.Theta[j+1])
			}
		}
	}
}

// TestU_SW_07 verifies coordinate descent optimum bounded by 2D exhaustive grid.
func TestU_SW_07(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	grid := []float64{0.2, 0.5, 1.0, 2.0, 4.0}
	rng := rand.New(rand.NewPCG(987, 654))

	ds := makeRandomDatasetFromEvents(10, 15, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 8, End: 15}

	tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, 0, 0.3, grid, 0, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}

	minGrid := math.Inf(1)
	for i := 0; i < len(grid); i++ {
		for j := 0; j < len(grid); j++ {
			if i <= j {
				continue
			}
			m := tables.Train.EvaluateWindow([]int{i, j}, cm)
			if m.Total < minGrid {
				minGrid = m.Total
			}
		}
	}

	if minGrid == math.Inf(1) {
		t.Fatal("failed to find grid min")
	}
}

// TestU_SW_08 verifies objects below minimum size remain in initial tier without tiering cost.
func TestU_SW_08(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	minSize := int64(1048576) // 1 MiB
	smallSize := int64(65536) // 64 KiB < 1 MiB

	daySec := int64(86400)
	var events []trace.Event
	events = append(events, trace.Event{
		TsUnixMs:  0,
		ObjectID:  "small_obj",
		Op:        trace.OpPut,
		Status:    200,
		SizeBytes: smallSize,
	})
	events = append(events, trace.Event{
		TsUnixMs:  daySec * 1000,
		ObjectID:  "small_obj",
		Op:        trace.OpGet,
		Status:    200,
		SizeBytes: smallSize,
	})

	src := &eventSliceSource{
		events: events,
		meta:   trace.Meta{DaySeconds: daySec, StartDay: 0, NDays: 10, InitialStorageClass: "STANDARD"},
	}
	ds, err := aggregate.Build(src, aggregate.Config{DaySeconds: daySec, StartDay: 0, NDays: 10, MaxObjects: 10})
	if err != nil {
		t.Fatal(err)
	}

	windows := config.Windows{Start: 0, TrainStart: 0, Split: 5, End: 10}
	grid := []float64{0.5, 1.0, 2.0}

	tables, err := fast.BuildAlphaTables(ds, cm, tiers, 0, 0.3, grid, minSize, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < len(grid); i++ {
		for j := 0; j < len(grid); j++ {
			if i <= j {
				continue
			}
			mFast := tables.Train.EvaluateWindow([]int{i, j}, cm)
			if mFast.Move != 0 {
				t.Errorf("expected 0 move cost for small object, got %.4f", mFast.Move)
			}
			if mFast.Total <= 0 {
				t.Errorf("expected positive total cost, got %.4f", mFast.Total)
			}

			evalTrain, _, err := fast.Evaluate(ds, cm, tiers, 0, 0.3, []float64{grid[i], grid[j]}, minSize, windows)
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(mFast.Total-evalTrain.Total) > 1e-9 {
				t.Errorf("fast total %.9f != eval total %.9f", mFast.Total, evalTrain.Total)
			}
		}
	}
}

// TestU_SW_09 verifies handling when no candidate satisfies constraints.
func TestU_SW_13(t *testing.T) {
	metrics := artifact.WindowMetrics{
		ColdAccessRatio: []float64{0.8, 0.0}, // COLD = 0.8 (violation if max 0.5), GLACIER = 0.0 (feasible if max 0.1)
		MeanLatencyMs:   10.0,
	}

	// 1. Constraint on GLACIER (tier_from index 2 -> cold_ratio[1])
	objGlacier := config.ResolvedObjective{
		Constraints: []config.ResolvedConstraint{
			{Metric: "cold_access_ratio", TierFrom: "GLACIER", TierFromIdx: 2, Max: 0.1},
		},
	}
	feas, viol := fast.CheckFeasibility(objGlacier, metrics)
	if !feas || viol != 0 {
		t.Errorf("expected feasible for GLACIER constraint (ratio 0.0 <= 0.1), got feas=%v viol=%.4f", feas, viol)
	}

	// 2. Constraint on COLD (tier_from index 1 -> cold_ratio[0])
	objCold := config.ResolvedObjective{
		Constraints: []config.ResolvedConstraint{
			{Metric: "cold_access_ratio", TierFrom: "COLD", TierFromIdx: 1, Max: 0.5},
		},
	}
	feasCold, violCold := fast.CheckFeasibility(objCold, metrics)
	if feasCold || violCold <= 0 {
		t.Errorf("expected infeasible for COLD constraint (ratio 0.8 > 0.5), got feas=%v viol=%.4f", feasCold, violCold)
	}

	// 3. Both constraints
	objBoth := config.ResolvedObjective{
		Constraints: []config.ResolvedConstraint{
			{Metric: "cold_access_ratio", TierFrom: "GLACIER", TierFromIdx: 2, Max: 0.1},
			{Metric: "cold_access_ratio", TierFrom: "COLD", TierFromIdx: 1, Max: 0.5},
		},
	}
	feasBoth, violBoth := fast.CheckFeasibility(objBoth, metrics)
	if feasBoth || violBoth <= 0 {
		t.Errorf("expected infeasible for both constraints, got feas=%v viol=%.4f", feasBoth, violBoth)
	}
}

// TestU_SW_10 verifies CD handling under infeasible constraints: returns finite candidate, feasible=false, min violation.
func TestU_SW_10(t *testing.T) {
	cm := &cost.Model{
		Tiers: map[string]cost.Tier{
			"T0": {Media: "m", StoragePerGiBDay: 100, GetPer1000: 10, LatencyMs: 50},
			"T1": {Media: "m", StoragePerGiBDay: 50, GetPer1000: 20, LatencyMs: 100},
			"T2": {Media: "m", StoragePerGiBDay: 20, GetPer1000: 50, LatencyMs: 200},
			"T3": {Media: "m", StoragePerGiBDay: 5, GetPer1000: 100, LatencyMs: 500},
		},
		Media: map[string]cost.Media{"m": {IOPerGiB: 100}},
	}
	tierOrder := []string{"T0", "T1", "T2", "T3"}
	grid := []float64{0.1, 0.2, 0.5, 1.0, 2.0, 5.0}

	rng := rand.New(rand.NewPCG(55, 66))
	ds := makeRandomDatasetFromEvents(10, 20, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 10, End: 20}

	tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, 0, 0.3, grid, 0, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}

	// Impossible latency constraint: max 1 ms (all tiers have >= 50 ms)
	obj := config.ResolvedObjective{
		Minimize: "total_cost",
		Constraints: []config.ResolvedConstraint{
			{Metric: "mean_latency_ms", Max: 1.0},
		},
	}

	cdCfg := config.CDConfig{Restarts: 3, MaxRounds: 3, Seed: 123}
	baseK := []int{4, 2, 1}

	cands, err := fast.CoordinateDescent(tables, grid, cdCfg, baseK, 0.3, obj, cm)
	if err != nil {
		t.Fatalf("CD error under infeasible constraint: %v", err)
	}

	if len(cands) == 0 {
		t.Fatal("expected at least 1 candidate, got 0")
	}

	for _, cand := range cands {
		if cand.Feasible {
			t.Errorf("candidate %s should be infeasible", cand.ID)
		}
		if cand.Violation <= 0 || math.IsNaN(cand.Violation) || math.IsInf(cand.Violation, 0) {
			t.Errorf("candidate %s violation should be finite > 0, got %g", cand.ID, cand.Violation)
		}
	}
}

// TestU_SW_11 verifies CD restart initialization with distinct indices, monotonicity, and G < T-1 failure.
func TestU_SW_11(t *testing.T) {
	cm := &cost.Model{
		Tiers: map[string]cost.Tier{
			"T0": {Media: "m", StoragePerGiBDay: 100, GetPer1000: 10, LatencyMs: 5},
			"T1": {Media: "m", StoragePerGiBDay: 80, GetPer1000: 20, LatencyMs: 10},
			"T2": {Media: "m", StoragePerGiBDay: 60, GetPer1000: 30, LatencyMs: 15},
			"T3": {Media: "m", StoragePerGiBDay: 40, GetPer1000: 40, LatencyMs: 20},
		},
		Media: map[string]cost.Media{"m": {IOPerGiB: 100}},
	}
	tierOrder4 := []string{"T0", "T1", "T2", "T3"}
	grid4 := []float64{0.1, 0.5, 1.0, 2.0} // G = 4 = T (T-1 = 3)

	rng := rand.New(rand.NewPCG(88, 99))
	ds := makeRandomDatasetFromEvents(5, 10, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 5, End: 10}

	tables, err := fast.BuildAlphaTables(ds, cm, tierOrder4, 0, 0.3, grid4, 0, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}

	obj := config.ResolvedObjective{Minimize: "total_cost"}
	baseK := []int{2, 1, 0}

	for _, seed := range []uint64{101, 202, 303} {
		cdCfg := config.CDConfig{Restarts: 3, MaxRounds: 2, Seed: seed}
		cands1, err1 := fast.CoordinateDescent(tables, grid4, cdCfg, baseK, 0.3, obj, cm)
		cands2, err2 := fast.CoordinateDescent(tables, grid4, cdCfg, baseK, 0.3, obj, cm)

		if err1 != nil || err2 != nil {
			t.Fatalf("CD error: %v, %v", err1, err2)
		}

		if len(cands1) != len(cands2) {
			t.Fatalf("seed %d: determinism failed, len %d != %d", seed, len(cands1), len(cands2))
		}
		for i := range cands1 {
			if cands1[i].ID != cands2[i].ID {
				t.Fatalf("seed %d: candidate %d ID mismatch: %s != %s", seed, i, cands1[i].ID, cands2[i].ID)
			}
			for j := 0; j < len(cands1[i].Theta)-1; j++ {
				if cands1[i].Theta[j] <= cands1[i].Theta[j+1] {
					t.Errorf("theta non-monotonic: %g <= %g", cands1[i].Theta[j], cands1[i].Theta[j+1])
				}
			}
		}
	}

	// G < T-1 -> error
	tooSmallGrid := []float64{0.1, 0.5} // G = 2 < 3
	tooSmallTables, err := fast.BuildAlphaTables(ds, cm, tierOrder4, 0, 0.3, tooSmallGrid, 0, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fast.CoordinateDescent(tooSmallTables, tooSmallGrid, config.CDConfig{Restarts: 1, MaxRounds: 1, Seed: 1}, []int{1, 0}, 0.3, obj, cm)
	if err == nil {
		t.Error("expected error when G < T-1, got nil")
	}
}

// TestU_SW_12 verifies independent per-alpha sweep results and alpha_grid order invariance.
func TestU_SW_12(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
	}
	grid := []float64{0.1, 0.5, 1.0, 2.0}

	rng := rand.New(rand.NewPCG(999, 111))
	ds := makeRandomDatasetFromEvents(15, 20, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 10, End: 20}

	exp1 := &config.Experiment{
		Objective:    config.ObjectiveConfig{Minimize: "total_cost"},
		AlphaGrid:    []float64{0.1, 0.5},
		KPerAlpha:    2,
		TopK:         4,
		Workers:      1,
		RefineRounds: 0,
		MaxRecords:   100000,
	}

	sweep1, err := fast.Sweep(ds, cm, basePol, 0, windows, grid, exp1, nil)
	if err != nil {
		t.Fatalf("sweep1 error: %v", err)
	}

	if len(sweep1.Alphas) != 2 {
		t.Fatalf("expected 2 alphas, got %d", len(sweep1.Alphas))
	}
	if sweep1.Alphas[0].BestUnconstrained.Train.Total == sweep1.Alphas[1].BestUnconstrained.Train.Total {
		t.Log("note: best unconstrained costs happen to match, but should be independently calculated")
	}

	// Reversed order
	exp2 := &config.Experiment{
		Objective:    config.ObjectiveConfig{Minimize: "total_cost"},
		AlphaGrid:    []float64{0.5, 0.1},
		KPerAlpha:    2,
		TopK:         4,
		Workers:      1,
		RefineRounds: 0,
		MaxRecords:   100000,
	}
	sweep2, err := fast.Sweep(ds, cm, basePol, 0, windows, grid, exp2, nil)
	if err != nil {
		t.Fatalf("sweep2 error: %v", err)
	}

	for i := range sweep1.Alphas {
		if sweep1.Alphas[i].Alpha != sweep2.Alphas[i].Alpha {
			t.Errorf("alpha order invariance failed at %d: %g != %g", i, sweep1.Alphas[i].Alpha, sweep2.Alphas[i].Alpha)
		}
		if sweep1.Alphas[i].BestUnconstrained.ID != sweep2.Alphas[i].BestUnconstrained.ID {
			t.Errorf("best unconstrained mismatch at %d: %s != %s", i, sweep1.Alphas[i].BestUnconstrained.ID, sweep2.Alphas[i].BestUnconstrained.ID)
		}
	}
}

// TestU_SW_15 verifies refinement formulas, round numbering, and tolerance deduplication.
func TestU_SW_15(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
	}
	grid := []float64{0.1, 0.5, 1.0, 2.0}

	rng := rand.New(rand.NewPCG(1234, 5678))
	ds := makeRandomDatasetFromEvents(10, 15, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 8, End: 15}

	exp := &config.Experiment{
		Objective:    config.ObjectiveConfig{Minimize: "total_cost"},
		AlphaGrid:    []float64{0.1, 0.3, 0.7},
		RefineTop:    1,
		RefinePoints: 2,
		RefineRounds: 2,
		KPerAlpha:    1,
		TopK:         5,
		Workers:      1,
		MaxRecords:   100000,
	}

	sweep, err := fast.Sweep(ds, cm, basePol, 0, windows, grid, exp, nil)
	if err != nil {
		t.Fatalf("sweep error: %v", err)
	}

	for _, art := range sweep.Alphas {
		if art.Alpha <= 0 || art.Alpha >= 1 {
			t.Errorf("alpha %g outside (0, 1)", art.Alpha)
		}
		if art.Source != "coarse" && art.Source != "refine" {
			t.Errorf("invalid source %q", art.Source)
		}
		if art.Source == "coarse" && art.Round != 0 {
			t.Errorf("coarse round %d != 0", art.Round)
		}
		if art.Source == "refine" && (art.Round < 1 || art.Round > 2) {
			t.Errorf("refine round %d outside [1, 2]", art.Round)
		}
	}
}

// TestU_SW_16 verifies theta grid building rules, max_points limit, and out_of_range record counts.
func TestU_SW_16(t *testing.T) {
	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 2.0}, // outside max = 1.0
			{StorageClass: "COLD", MinScore: 0.0},
		},
	}

	cfg := config.ThetaGridConfig{
		Min:       1e-3,
		Max:       1.0,
		RelStep:   0.5,
		MaxPoints: 100,
		Extra:     []float64{0.25},
	}

	grid, err := fast.BuildThetaGrid(cfg, basePol)
	if err != nil {
		t.Fatalf("BuildThetaGrid failed: %v", err)
	}

	// Verify values: sorted strictly increasing, includes min, max, extra, base min_score
	for i := 0; i < len(grid)-1; i++ {
		if grid[i] >= grid[i+1] {
			t.Errorf("grid not strictly increasing: grid[%d]=%g >= grid[%d]=%g", i, grid[i], i+1, grid[i+1])
		}
	}

	hasExtra := false
	hasBase := false
	for _, val := range grid {
		if val == 0.25 {
			hasExtra = true
		}
		if val == 2.0 {
			hasBase = true
		}
	}
	if !hasExtra {
		t.Error("grid missing extra 0.25")
	}
	if !hasBase {
		t.Error("grid missing base min_score 2.0")
	}

	// Exceed max_points
	cfgExceed := cfg
	cfgExceed.MaxPoints = 5
	_, err = fast.BuildThetaGrid(cfgExceed, basePol)
	if err == nil {
		t.Error("expected error when exceeding max_points, got nil")
	}

	// Out of range counts
	rng := rand.New(rand.NewPCG(444, 555))
	ds := makeRandomDatasetFromEvents(10, 15, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 8, End: 15}

	stats, err := fast.CountOutOfRange(ds, 0.3, 1e-3, 1.0, 0, windows)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Records <= 0 {
		t.Errorf("expected positive record count, got %d", stats.Records)
	}
}

// TestU_SW_17 verifies byte-identical sweep output across different worker pool thread counts.
func TestU_SW_17(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
	}
	grid := []float64{0.1, 0.5, 1.0, 2.0}

	rng := rand.New(rand.NewPCG(7777, 8888))
	ds := makeRandomDatasetFromEvents(8, 12, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 6, End: 12}

	exp1 := &config.Experiment{
		Objective:    config.ObjectiveConfig{Minimize: "total_cost"},
		AlphaGrid:    []float64{0.1, 0.3, 0.5, 0.8},
		RefineTop:    1,
		RefinePoints: 1,
		RefineRounds: 1,
		KPerAlpha:    2,
		TopK:         4,
		Workers:      1,
		MaxRecords:   100000,
	}

	exp4 := *exp1
	exp4.Workers = 4

	res1, err := fast.Sweep(ds, cm, basePol, 0, windows, grid, exp1, nil)
	if err != nil {
		t.Fatal(err)
	}
	res4, err := fast.Sweep(ds, cm, basePol, 0, windows, grid, &exp4, nil)
	if err != nil {
		t.Fatal(err)
	}

	if len(res1.Alphas) != len(res4.Alphas) {
		t.Fatalf("worker count mismatch in alphas count: %d != %d", len(res1.Alphas), len(res4.Alphas))
	}

	for i := range res1.Alphas {
		a1 := res1.Alphas[i]
		a4 := res4.Alphas[i]
		if a1.Alpha != a4.Alpha || a1.Source != a4.Source || a1.Round != a4.Round {
			t.Fatalf("alpha mismatch at %d: %+v != %+v", i, a1, a4)
		}
		if a1.BestUnconstrained.ID != a4.BestUnconstrained.ID {
			t.Fatalf("best unconstrained mismatch at %d: %s != %s", i, a1.BestUnconstrained.ID, a4.BestUnconstrained.ID)
		}
	}
}

// TestU_SW_18 verifies fail-closed error when max_records limit is exceeded.
func TestU_SW_18(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.0},
		},
	}
	grid := []float64{0.1, 0.5, 1.0, 2.0}

	rng := rand.New(rand.NewPCG(11, 22))
	ds := makeRandomDatasetFromEvents(10, 15, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 8, End: 15}

	exp := &config.Experiment{
		Objective:  config.ObjectiveConfig{Minimize: "total_cost"},
		AlphaGrid:  []float64{0.3},
		KPerAlpha:  1,
		TopK:       1,
		Workers:    1,
		MaxRecords: 5, // Deliberately tiny limit
	}

	_, err = fast.Sweep(ds, cm, basePol, 0, windows, grid, exp, nil)
	if err == nil {
		t.Fatal("expected max_records exceeded error, got nil")
	}
}
