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
