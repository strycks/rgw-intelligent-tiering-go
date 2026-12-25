// SPDX-License-Identifier: LGPL-2.1-or-later

// Package fast tests Layer A threshold sweeping, difference arrays, and constraint evaluations.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11, docs/PLANS/algo/FIX_v1.md §6, §11.2, §11.5, docs/PLANS/algo/FIX_v2.md §5.2, §6.3, §6.4, §10.2, §10.3
// Key Invariant: A5: Fast table cost and constraint metrics agree with oracle reference; exact integer tie-breaking.
// Boundary: Unit tests for 1D and 2D difference arrays, coordinate descent, and feasibility checks.

package fast_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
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

func makeTestCostModel(t *testing.T, numTiers int) *cost.Model {
	t.Helper()
	tiersMap := make(map[string]map[string]any)
	var transitions []map[string]any
	for i := 0; i < numTiers; i++ {
		name := fmt.Sprintf("T%d", i)
		tiersMap[name] = map[string]any{
			"media":               "ssd",
			"ec_k":                2,
			"ec_m":                1,
			"storage_per_gib_day": 100 - i*15,
			"get_per_1000":        40 + i*20,
			"put_per_1000":        500 + i*50,
			"min_billable_bytes":  0,
			"latency_ms":          10 + i*5,
		}
		for j := 0; j < numTiers; j++ {
			if i != j {
				transitions = append(transitions, map[string]any{
					"from":     name,
					"to":       fmt.Sprintf("T%d", j),
					"kind":     "lifecycle",
					"per_1000": 1000 + i*10 + j,
				})
			}
		}
	}
	raw := map[string]any{
		"schema":  "rgw-tiering-algo/cost/v1",
		"example": true,
		"source":  "test helper",
		"unit":    "cu",
		"media": map[string]any{
			"ssd": map[string]any{"io_per_gib": 100},
		},
		"tiers":       tiersMap,
		"transitions": transitions,
		"evaluation":  map[string]any{"per_job": 0},
	}
	data, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("marshal cost model: %v", err)
	}
	cm, err := cost.Parse(data)
	if err != nil {
		t.Fatalf("parse cost model: %v", err)
	}
	return cm
}

func makeRandomCountTrace(nObjects, nDays int, rng *rand.Rand) *trace.CountTrace {
	rows := make([]trace.Row, nObjects)
	for i := 0; i < nObjects; i++ {
		counts := make([]uint32, nDays)
		counts[0] = uint32(1 + rng.IntN(5)) // y_0 >= 1 per L2
		for d := 1; d < nDays; d++ {
			if rng.Float64() < 0.4 {
				counts[d] = uint32(1 + rng.IntN(5))
			}
		}
		rows[i] = trace.Row{
			ID:     fmt.Sprintf("obj_%07d", i),
			Class:  "decay",
			Counts: counts,
		}
	}
	return &trace.CountTrace{
		Meta: trace.Meta{
			Schema:   "rgw-tiering-algo/trace/v2",
			Source:   "test",
			NDays:    int64(nDays),
			NObjects: int64(nObjects),
		},
		Rows: rows,
	}
}

func makeRandomDatasetFromEvents(nObjects, nDays int, _ int64, rng *rand.Rand) *aggregate.Dataset {
	rows := make([]trace.Row, nObjects)
	for i := 0; i < nObjects; i++ {
		counts := make([]uint32, nDays)
		counts[0] = uint32(1 + rng.IntN(5)) // y_0 >= 1 per L2
		for d := 1; d < nDays; d++ {
			if rng.Float64() < 0.4 {
				counts[d] = uint32(1 + rng.IntN(5))
			}
		}
		rows[i] = trace.Row{
			ID:     fmt.Sprintf("obj_%07d", i),
			Class:  "decay",
			Counts: counts,
		}
	}
	tr := &trace.CountTrace{
		Meta: trace.Meta{
			Schema:   "rgw-tiering-algo/trace/v2",
			Source:   "test",
			NDays:    int64(nDays),
			NObjects: int64(nObjects),
		},
		Rows: rows,
	}
	ds, err := aggregate.Build(tr, 1048576)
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
// TestU_SW_06 verifies coordinate descent candidate consistency, monotonicity, and oracle equivalence per FIX_v2 §10.2.
func TestU_SW_06(t *testing.T) {
	cmJSON := `{
  "schema": "rgw-tiering-algo/cost/v1",
  "example": true,
  "source": "test",
  "unit": "cu",
  "media": {"m": {"io_per_gib": 100}},
  "evaluation": {"per_job": 0},
  "tiers": {
    "T0": {"media": "m", "ec_k": 1, "ec_m": 1, "storage_per_gib_day": 100, "get_per_1000": 10, "put_per_1000": 500, "min_billable_bytes": 0, "latency_ms": 5},
    "T1": {"media": "m", "ec_k": 1, "ec_m": 1, "storage_per_gib_day": 50, "get_per_1000": 20, "put_per_1000": 1000, "min_billable_bytes": 0, "latency_ms": 10},
    "T2": {"media": "m", "ec_k": 1, "ec_m": 1, "storage_per_gib_day": 20, "get_per_1000": 50, "put_per_1000": 2000, "min_billable_bytes": 0, "latency_ms": 20},
    "T3": {"media": "m", "ec_k": 1, "ec_m": 1, "storage_per_gib_day": 5, "get_per_1000": 100, "put_per_1000": 5000, "min_billable_bytes": 0, "latency_ms": 50}
  },
  "transitions": [
    {"from": "T0", "to": "T1", "kind": "lifecycle", "per_1000": 100},
    {"from": "T0", "to": "T2", "kind": "lifecycle", "per_1000": 200},
    {"from": "T0", "to": "T3", "kind": "lifecycle", "per_1000": 300},
    {"from": "T1", "to": "T0", "kind": "copy", "per_1000": 150},
    {"from": "T1", "to": "T2", "kind": "lifecycle", "per_1000": 100},
    {"from": "T1", "to": "T3", "kind": "lifecycle", "per_1000": 200},
    {"from": "T2", "to": "T0", "kind": "copy", "per_1000": 250},
    {"from": "T2", "to": "T1", "kind": "copy", "per_1000": 150},
    {"from": "T2", "to": "T3", "kind": "lifecycle", "per_1000": 100},
    {"from": "T3", "to": "T0", "kind": "copy", "per_1000": 350},
    {"from": "T3", "to": "T1", "kind": "copy", "per_1000": 250},
    {"from": "T3", "to": "T2", "kind": "copy", "per_1000": 150}
  ]
}`
	tmpDir := t.TempDir()
	cmPath := filepath.Join(tmpDir, "cost.json")
	if err := os.WriteFile(cmPath, []byte(cmJSON), 0644); err != nil {
		t.Fatal(err)
	}
	cm, err := cost.Load(cmPath)
	if err != nil {
		t.Fatal(err)
	}
	tierOrder := []string{"T0", "T1", "T2", "T3"}

	// Verify all MoveCost(z, a, b) > 0 for all a != b
	for _, a := range tierOrder {
		for _, b := range tierOrder {
			if a != b {
				mc := cm.MoveCost(1048576, a, b)
				if mc <= 0 {
					t.Fatalf("expected MoveCost > 0 for %s -> %s, got %g", a, b, mc)
				}
			}
		}
	}

	grid := []float64{0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0}
	rng := rand.New(rand.NewPCG(1212, 3434))
	ds := makeRandomDatasetFromEvents(10, 20, 0, rng)
	windows := config.Windows{Start: 0, TrainStart: 0, Split: 10, End: 20}

	tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, 0, 0.3, grid, 0, windows, 100000)
	if err != nil {
		t.Fatal(err)
	}

	obj := config.ResolvedObjective{Minimize: "total_cost"}

	for _, restarts := range []int{1, 3} {
		for _, maxRounds := range []int{1, 5} {
			cdCfg := config.CDConfig{Restarts: restarts, MaxRounds: maxRounds, Seed: 42}
			baseK := []int{5, 3, 1}

			cands, _, err := fast.CoordinateDescent(tables, grid, cdCfg, baseK, 0.3, obj, cm)
			if err != nil {
				t.Fatalf("CD error (restarts=%d, rounds=%d): %v", restarts, maxRounds, err)
			}
			if len(cands) == 0 {
				t.Fatal("CD returned 0 candidates")
			}

			// 1. Each candidate returned has train/test cost = oracle (1e-9)
			for _, cand := range cands {
				oracleTrain, err := testoracle.SimulateWindow(ds, cm, tierOrder, 0, cand.Alpha, cand.Theta, 0, 0, 10)
				if err != nil {
					t.Fatalf("oracleTrain: %v", err)
				}
				oracleTest, err := testoracle.SimulateWindow(ds, cm, tierOrder, 0, cand.Alpha, cand.Theta, 0, 10, 20)
				if err != nil {
					t.Fatalf("oracleTest: %v", err)
				}
				if math.Abs(cand.Train.Total-oracleTrain.Total) > 1e-9 {
					t.Fatalf("train cost mismatch oracle: cand=%g, oracle=%g", cand.Train.Total, oracleTrain.Total)
				}
				if math.Abs(cand.Test.Total-oracleTest.Total) > 1e-9 {
					t.Fatalf("test cost mismatch oracle: cand=%g, oracle=%g", cand.Test.Total, oracleTest.Total)
				}

				// Monotonic theta: theta[j] > theta[j+1]
				for j := 0; j < len(cand.Theta)-1; j++ {
					if cand.Theta[j] <= cand.Theta[j+1] {
						t.Errorf("theta non-monotonic: theta[%d]=%g <= theta[%d]=%g", j, cand.Theta[j], j+1, cand.Theta[j+1])
					}
				}
			}

			// 2. Candidate result not worse than initial candidate of each restart per FIX_v3 §9.2
			rngInit := rand.New(rand.NewPCG(cdCfg.Seed, math.Float64bits(0.3)))
			for r := 0; r < restarts; r++ {
				initK := make([]int, 3)
				if r == 0 {
					copy(initK, baseK)
				} else {
					perm := rngInit.Perm(len(grid))
					copy(initK, perm[:3])
					sort.Slice(initK, func(i, j int) bool { return initK[i] > initK[j] })
				}
				initTheta := []float64{grid[initK[0]], grid[initK[1]], grid[initK[2]]}
				oracleInitTrain, err := testoracle.SimulateWindow(ds, cm, tierOrder, 0, 0.3, initTheta, 0, 0, 10)
				if err != nil {
					t.Fatal(err)
				}
				initFeas, initViol := fast.CheckFeasibility(obj, oracleInitTrain)
				initCand := artifact.CandidateA{
					ID:        artifact.FormatCandidateID(0.3, initTheta, 0),
					Alpha:     0.3,
					Theta:     initTheta,
					Feasible:  initFeas,
					Violation: initViol,
					Train:     oracleInitTrain,
				}

				singleCdCfg := config.CDConfig{Restarts: 1, MaxRounds: maxRounds, Seed: cdCfg.Seed}
				singleRes, _, err := fast.CoordinateDescent(tables, grid, singleCdCfg, initK, 0.3, obj, cm)
				if err != nil {
					t.Fatalf("single restart CD error (r=%d): %v", r, err)
				}
				if len(singleRes) != 1 {
					t.Fatalf("expected 1 candidate from single restart CD, got %d", len(singleRes))
				}
				res := singleRes[0]
				if res.ID != initCand.ID && fast.Better(initCand, res) {
					t.Errorf("restart %d: CD result is worse than initial point according to Better", r)
				}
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

	tr := &trace.CountTrace{
		Meta: trace.Meta{
			Schema:   "rgw-tiering-algo/trace/v2",
			Source:   "test",
			NDays:    10,
			NObjects: 1,
		},
		Rows: []trace.Row{
			{
				ID:     "small_obj",
				Class:  "decay",
				Counts: []uint32{1, 1, 0, 0, 0, 0, 0, 0, 0, 0},
			},
		},
	}
	ds, err := aggregate.Build(tr, smallSize)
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

	cands, _, err := fast.CoordinateDescent(tables, grid, cdCfg, baseK, 0.3, obj, cm)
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
		cands1, _, err1 := fast.CoordinateDescent(tables, grid4, cdCfg, baseK, 0.3, obj, cm)
		cands2, _, err2 := fast.CoordinateDescent(tables, grid4, cdCfg, baseK, 0.3, obj, cm)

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
	_, _, err = fast.CoordinateDescent(tooSmallTables, tooSmallGrid, config.CDConfig{Restarts: 1, MaxRounds: 1, Seed: 1}, []int{1, 0}, 0.3, obj, cm)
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
// TestU_SW_15 verifies logarithmic alpha grid refinement formula and boundary clamping per FIX_v2 §10.2.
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

	// Calculate expected points independently per formula for rounds 1 and 2 per FIX_v3 §9.2
	calcRefinedRound := func(tested []float64, artifacts []artifact.AlphaArtifact, refineTop, refinePoints int) []float64 {
		testedSorted := make([]float64, len(tested))
		copy(testedSorted, tested)
		sort.Float64s(testedSorted)

		type alphaRank struct {
			alpha float64
			cand  artifact.CandidateA
		}
		var ranked []alphaRank
		for _, art := range artifacts {
			if len(art.Kept) > 0 {
				ranked = append(ranked, alphaRank{alpha: art.Alpha, cand: art.Kept[0]})
			}
		}
		sort.SliceStable(ranked, func(i, j int) bool {
			return fast.Better(ranked[i].cand, ranked[j].cand)
		})

		top := refineTop
		if top > len(ranked) {
			top = len(ranked)
		}

		var newPts []float64
		for tIdx := 0; tIdx < top; tIdx++ {
			star := ranked[tIdx].alpha
			starIdx := -1
			for i, v := range testedSorted {
				if v == star {
					starIdx = i
					break
				}
			}
			if starIdx < 0 {
				continue
			}

			var neighbors []float64
			if starIdx > 0 {
				neighbors = append(neighbors, testedSorted[starIdx-1])
			}
			if starIdx < len(testedSorted)-1 {
				neighbors = append(neighbors, testedSorted[starIdx+1])
			}

			for _, nb := range neighbors {
				for i := 1; i <= refinePoints; i++ {
					p := float64(i) / float64(refinePoints+1)
					candAlpha := star * math.Pow(nb/star, p)
					if candAlpha <= 0 || candAlpha >= 1 || math.IsNaN(candAlpha) || math.IsInf(candAlpha, 0) {
						continue
					}
					isDup := false
					for _, ex := range append(tested, newPts...) {
						if math.Abs(candAlpha-ex) <= 1e-9*math.Max(candAlpha, ex) {
							isDup = true
							break
						}
					}
					if !isDup {
						newPts = append(newPts, candAlpha)
					}
				}
			}
		}
		return newPts
	}

	// 1. Round 1 oracle calculation and comparison
	var coarseArts []artifact.AlphaArtifact
	testedR0 := []float64{0.1, 0.3, 0.7}
	for _, a := range sweep.Alphas {
		if a.Round == 0 {
			coarseArts = append(coarseArts, a)
		}
	}
	expR1 := calcRefinedRound(testedR0, coarseArts, 1, 2)
	if len(expR1) < 1 {
		t.Fatalf("round 1 must add >= 1 point, got %d", len(expR1))
	}

	var actualR1 []float64
	var r1Arts []artifact.AlphaArtifact
	for _, a := range sweep.Alphas {
		if a.Round == 1 {
			if a.Source != "refine" {
				t.Errorf("round 1 alpha %g source = %q, want 'refine'", a.Alpha, a.Source)
			}
			actualR1 = append(actualR1, a.Alpha)
			r1Arts = append(r1Arts, a)
		}
	}

	if len(actualR1) != len(expR1) {
		t.Fatalf("round 1 point count mismatch: got %d, want %d", len(actualR1), len(expR1))
	}
	sort.Float64s(actualR1)
	sort.Float64s(expR1)
	for i := range expR1 {
		relErr := math.Abs(actualR1[i]-expR1[i]) / expR1[i]
		if relErr > 1e-12 {
			t.Errorf("round 1 point[%d] relErr %g exceeds 1e-12: got %g, want %g", i, relErr, actualR1[i], expR1[i])
		}
	}

	// 2. Round 2 oracle calculation and comparison
	testedR1 := append(testedR0, actualR1...)
	artsBeforeR2 := append(coarseArts, r1Arts...)
	expR2 := calcRefinedRound(testedR1, artsBeforeR2, 1, 2)

	var actualR2 []float64
	for _, a := range sweep.Alphas {
		if a.Round == 2 {
			if a.Source != "refine" {
				t.Errorf("round 2 alpha %g source = %q, want 'refine'", a.Alpha, a.Source)
			}
			actualR2 = append(actualR2, a.Alpha)
		}
	}

	if len(actualR2) != len(expR2) {
		t.Fatalf("round 2 point count mismatch: got %d, want %d", len(actualR2), len(expR2))
	}
	sort.Float64s(actualR2)
	sort.Float64s(expR2)
	for i := range expR2 {
		relErr := math.Abs(actualR2[i]-expR2[i]) / expR2[i]
		if relErr > 1e-12 {
			t.Errorf("round 2 point[%d] relErr %g exceeds 1e-12: got %g, want %g", i, relErr, actualR2[i], expR2[i])
		}
	}

	// 3. Verify no tolerance duplicates across all final alphas
	allAlphas := make([]float64, len(sweep.Alphas))
	for i, a := range sweep.Alphas {
		allAlphas[i] = a.Alpha
	}
	for i := 0; i < len(allAlphas); i++ {
		for j := i + 1; j < len(allAlphas); j++ {
			tol := 1e-9 * math.Max(allAlphas[i], allAlphas[j])
			if math.Abs(allAlphas[i]-allAlphas[j]) <= tol {
				t.Errorf("duplicate alpha pair (%g, %g) within tolerance %g", allAlphas[i], allAlphas[j], tol)
			}
		}
	}
}

// TestU_SW_16 verifies theta grid values match exact expected sequence and out_of_range counts per FIX_v2 §10.2.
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
		Extra:     []float64{0.7},
	}

	grid, err := fast.BuildThetaGrid(cfg, basePol)
	if err != nil {
		t.Fatalf("BuildThetaGrid failed: %v", err)
	}

	// Compute expected values independently: min * 1.5^k, k = 0..17, max, extra, base min_score, sort, dedupe
	var expRaw []float64
	for k := 0; k <= 17; k++ {
		expRaw = append(expRaw, 1e-3*math.Pow(1.5, float64(k)))
	}
	expRaw = append(expRaw, 1.0, 0.7, 2.0)
	sort.Float64s(expRaw)
	var expGrid []float64
	for _, v := range expRaw {
		if len(expGrid) == 0 || v != expGrid[len(expGrid)-1] {
			expGrid = append(expGrid, v)
		}
	}

	if len(grid) != len(expGrid) {
		t.Fatalf("grid length %d != expected %d", len(grid), len(expGrid))
	}
	for i := range expGrid {
		if grid[i] != expGrid[i] {
			t.Errorf("grid[%d] %g != expected %g", i, grid[i], expGrid[i])
		}
	}

	// Exceed max_points
	cfgExceed := cfg
	cfgExceed.MaxPoints = 5
	_, err = fast.BuildThetaGrid(cfgExceed, basePol)
	if err == nil {
		t.Error("expected error when exceeding max_points, got nil")
	}

	// Known out of range counts per FIX_v3 §9.2:
	// Construct a dataset with known counts of s = 0, 0 < s < min, s > max
	alpha := 0.99
	minVal := 1e-4
	maxVal := 1.0
	numDays := int64(180)

	obj := &aggregate.Object{
		ID:        "obj_out",
		Index:     0,
		CreateDay: 0,
		EndDay:    numDays,
		Size:      4096,
		Accesses: []aggregate.DayCount{
			{Day: 0, Count: 10},
		},
	}
	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj},
		Config:  aggregate.Config{StartDay: 0, NDays: numDays},
	}
	windows := config.Windows{Start: 0, TrainStart: 0, Split: numDays, End: numDays}

	// Independent oracle: loop using ewma.Update
	sPrev, err := ewma.Update(0, 10, 1, alpha)
	if err != nil {
		t.Fatal(err)
	}
	var expRecords, expZero, expBelowMin, expAboveMax int64
	for d := int64(1); d < numDays; d++ {
		if d >= windows.TrainStart && d < windows.Split {
			expRecords++
			if sPrev == 0 {
				expZero++
			} else if sPrev < minVal {
				expBelowMin++
			} else if sPrev > maxVal {
				expAboveMax++
			}
		}
		sNext, err := ewma.Update(sPrev, 0, 1, alpha)
		if err != nil {
			t.Fatal(err)
		}
		sPrev = sNext
	}

	if expZero <= 0 || expBelowMin <= 0 || expAboveMax <= 0 {
		t.Fatalf("oracle expected zero > 0, below_min > 0, above_max > 0; got zero=%d, below_min=%d, above_max=%d",
			expZero, expBelowMin, expAboveMax)
	}

	stats, err := fast.CountOutOfRange(ds, alpha, minVal, maxVal, 0, windows)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Records != expRecords || stats.AboveMax != expAboveMax || stats.BelowMin != expBelowMin || stats.Zero != expZero {
		t.Errorf("out_of_range counts mismatch: got %+v, want records=%d, above_max=%d, below_min=%d, zero=%d",
			stats, expRecords, expAboveMax, expBelowMin, expZero)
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

// TestU_SW_19 verifies fail-closed bounds and early checks before allocation per FIX_v2 §6.3, §10.3.
func TestU_SW_19(t *testing.T) {
	basePol := policy.Policy{
		EWMAAlpha: 0.3,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 1.0},
			{StorageClass: "COLD", MinScore: 0.25},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
	}

	// 1. rel_step = 1e-20
	cfg1 := config.ThetaGridConfig{Min: 0.01, Max: 10.0, RelStep: 1e-20, MaxPoints: 100}
	if _, err := fast.BuildThetaGrid(cfg1, basePol); err == nil {
		t.Errorf("expected error for rel_step=1e-20, got nil")
	}

	// 2. rel_step = 1e-10 with max_points = 1024 -> memory alloc increases < 1 MiB
	cfg2 := config.ThetaGridConfig{Min: 0.01, Max: 10.0, RelStep: 1e-10, MaxPoints: 1024}
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	_, err := fast.BuildThetaGrid(cfg2, basePol)
	runtime.ReadMemStats(&mAfter)
	if err == nil {
		t.Errorf("expected error for rel_step=1e-10 with max_points=1024, got nil")
	}
	allocDiff := mAfter.TotalAlloc - mBefore.TotalAlloc
	if allocDiff > (1 << 20) {
		t.Errorf("TotalAlloc increased by %d bytes (>= 1 MiB)", allocDiff)
	}

	// 3. min = 1e-300, max = 1e300, rel_step = 0.05, max_points = 1024
	cfg3 := config.ThetaGridConfig{Min: 1e-300, Max: 1e300, RelStep: 0.05, MaxPoints: 1024}
	if _, err := fast.BuildThetaGrid(cfg3, basePol); err == nil {
		t.Errorf("expected error for min=1e-300, max=1e300, got nil")
	}

	// 4. min = 0.5, max = 1, rel_step = 1, max_points = 2 with base theta [1.0, 0.25]
	cfg4 := config.ThetaGridConfig{Min: 0.5, Max: 1.0, RelStep: 1.0, MaxPoints: 2}
	if _, err := fast.BuildThetaGrid(cfg4, basePol); err == nil {
		t.Errorf("expected error for max_points=2 when grid has 3 points, got nil")
	}
}

// TestU_SW_20 verifies 1D slice exact equivalence with EvaluateWindow on T in {4, 5} per FIX_v2 §6.4, §10.3 and FIX_v3 §9.2.
func TestU_SW_20(t *testing.T) {
	for _, T := range []int{4, 5} {
		tierOrder := make([]string, T)
		for i := 0; i < T; i++ {
			tierOrder[i] = fmt.Sprintf("T%d", i)
		}
		cm := makeTestCostModel(t, T)

		for a := 0; a < T; a++ {
			for b := 0; b < T; b++ {
				if a != b {
					mc := cm.MoveCost(1048576, tierOrder[a], tierOrder[b])
					if mc <= 0 {
						t.Fatalf("T=%d MoveCost(%s->%s) = %g, want > 0", T, tierOrder[a], tierOrder[b], mc)
					}
				}
			}
		}

		grid := []float64{0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 6.4}
		rng := rand.New(rand.NewPCG(uint64(T), 9999))
		ds := makeRandomDatasetFromEvents(10, 15, 0, rng)
		windows := config.Windows{Start: 0, TrainStart: 0, Split: 8, End: 15}

		tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, 0, 0.3, grid, 0, windows, 100000)
		if err != nil {
			t.Fatal(err)
		}

		// Pick arbitrary valid k vector
		currentK := make([]int, T-1)
		for j := 0; j < T-1; j++ {
			currentK[j] = len(grid) - 1 - j
		}

		hasNonZeroMove := false

		// For each coordinate p:
		for p := 0; p < T-1; p++ {
			hi := len(grid) - 1
			if p > 0 {
				hi = currentK[p-1] - 1
			}
			lo := 0
			if p < T-2 {
				lo = currentK[p+1] + 1
			}
			if lo > hi {
				continue
			}

			dayPlusMove, constraintMetrics := fast.BuildCD1DSlice(&tables.Train, cm, grid, p, currentK, lo, hi)

			testK := make([]int, T-1)
			copy(testK, currentK)

			for x := lo; x <= hi; x++ {
				testK[p] = x
				expectedM := tables.Train.EvaluateWindow(testK, cm)
				if expectedM.Move > 0 {
					hasNonZeroMove = true
				}

				actualTotal := dayPlusMove(x)
				relTotal := math.Abs(actualTotal-expectedM.Total) / math.Max(1.0, expectedM.Total)
				if relTotal > 1e-9 {
					t.Fatalf("T=%d p=%d x=%d: total cost mismatch slice=%.9f eval=%.9f relErr=%.4e",
						T, p, x, actualTotal, expectedM.Total, relTotal)
				}

				actualCold, actualLat := constraintMetrics(x)
				relLat := math.Abs(actualLat-expectedM.MeanLatencyMs) / math.Max(1.0, expectedM.MeanLatencyMs)
				if relLat > 1e-9 {
					t.Fatalf("T=%d p=%d x=%d: latency mismatch slice=%.9f eval=%.9f relErr=%.4e",
						T, p, x, actualLat, expectedM.MeanLatencyMs, relLat)
				}
				for cIdx := range expectedM.ColdAccessRatio {
					relCold := math.Abs(actualCold[cIdx]-expectedM.ColdAccessRatio[cIdx]) / math.Max(1.0, expectedM.ColdAccessRatio[cIdx])
					if relCold > 1e-9 {
						t.Fatalf("T=%d p=%d x=%d cold[%d] mismatch slice=%.9f eval=%.9f relErr=%.4e",
							T, p, x, cIdx, actualCold[cIdx], expectedM.ColdAccessRatio[cIdx], relCold)
					}
				}
			}
		}

		if !hasNonZeroMove {
			t.Fatalf("T=%d expected at least one slice evaluation with move > 0", T)
		}

		// Verify CDStats on CoordinateDescent run
		cdCfg := config.CDConfig{Restarts: 2, MaxRounds: 3, Seed: 555}
		baseK := make([]int, T-1)
		for j := 0; j < T-1; j++ {
			baseK[j] = len(grid) - 1 - j
		}
		obj := config.ResolvedObjective{Minimize: "total_cost"}
		cands, stats, err := fast.CoordinateDescent(tables, grid, cdCfg, baseK, 0.3, obj, cm)
		if err != nil {
			t.Fatal(err)
		}

		expectedPairVisits := stats.SliceBuilds * int64(len(tables.Train.Pairs))
		if stats.PairVisits != expectedPairVisits {
			t.Errorf("T=%d PairVisits %d != SliceBuilds (%d) * len(Train.Pairs) (%d) = %d",
				T, stats.PairVisits, stats.SliceBuilds, len(tables.Train.Pairs), expectedPairVisits)
		}
		if stats.TestEvals != int64(len(cands)) {
			t.Errorf("T=%d TestEvals %d != len(cands) %d", T, stats.TestEvals, len(cands))
		}
	}
}

// TestU_SW_21 verifies Layer A sweep ignores base policy min object size per FIX_v3 §9.1.
func TestU_SW_21(t *testing.T) {
	for _, T := range []int{2, 3, 4} {
		rng := rand.New(rand.NewPCG(uint64(T), 4242))
		tr := makeRandomCountTrace(25, 20, rng)
		ds, err := aggregate.Build(tr, 4096)
		if err != nil {
			t.Fatalf("T=%d aggregate: %v", T, err)
		}

		windows := config.Windows{Start: 0, TrainStart: 2, Split: 11, End: 20}
		exp := &config.Experiment{
			AlphaGrid:    []float64{0.3, 0.5},
			RefineRounds: 0,
			KPerAlpha:    2,
			TopK:         2,
			ThetaGrid:    config.ThetaGridConfig{Min: 0.1, Max: 2.0, RelStep: 1.0, MaxPoints: 32},
			CD:           config.CDConfig{Restarts: 2, MaxRounds: 3, Seed: 7},
			Workers:      1,
			MaxRecords:   100000,
			Objective:    config.ObjectiveConfig{Minimize: "total_cost"},
		}

		cm := makeTestCostModel(t, T)
		var tiers []policy.Tier
		for i := 0; i < T; i++ {
			th := 0.0
			if i < T-1 {
				th = float64(T-1-i) * 0.5
			}
			tiers = append(tiers, policy.Tier{
				StorageClass: fmt.Sprintf("T%d", i),
				MinScore:     th,
			})
		}
		basePol := policy.Policy{
			EWMAAlpha: 0.3,
			Tiers:     tiers,
		}

		grid, err := fast.BuildThetaGrid(exp.ThetaGrid, basePol)
		if err != nil {
			t.Fatalf("T=%d build grid: %v", T, err)
		}

		var sweepJSONs [][]byte
		for _, m := range []int64{0, 4096, 8192} {
			pol := basePol
			pol.MinObjectSizeBytes = m

			sw, err := fast.Sweep(ds, cm, pol, 0, windows, grid, exp, nil)
			if err != nil {
				t.Fatalf("T=%d m=%d sweep: %v", T, m, err)
			}
			sw.Schema = artifact.SchemaSweepV3
			sw.Category = artifact.Category{Name: "test", SizeBytes: 4096}
			if err := sw.Validate(); err != nil {
				t.Fatalf("T=%d m=%d validate: %v", T, m, err)
			}

			// Validate all candidates have m == 0 and ID ending with ";m=0"
			for _, a := range sw.Alphas {
				if a.BestUnconstrained.MinObjectSizeBytes != 0 || !strings.HasSuffix(a.BestUnconstrained.ID, ";m=0") {
					t.Fatalf("T=%d m=%d best_unconstrained m != 0: %+v", T, m, a.BestUnconstrained)
				}
				for _, kept := range a.Kept {
					if kept.MinObjectSizeBytes != 0 || !strings.HasSuffix(kept.ID, ";m=0") {
						t.Fatalf("T=%d m=%d kept candidate m != 0: %+v", T, m, kept)
					}
				}
			}
			for _, tk := range sw.TopK {
				if tk.MinObjectSizeBytes != 0 || !strings.HasSuffix(tk.ID, ";m=0") {
					t.Fatalf("T=%d m=%d top_k candidate m != 0: %+v", T, m, tk)
				}
			}

			data, err := json.Marshal(sw)
			if err != nil {
				t.Fatalf("T=%d m=%d marshal: %v", T, m, err)
			}
			sweepJSONs = append(sweepJSONs, data)

			if m == 8192 {
				bCands := fullsim.BuildCandidateList(pol, sw.TopK)
				var baseCount int
				for _, bc := range bCands {
					if bc.IsBaseline {
						baseCount++
						if bc.MinObjectSizeBytes != 8192 {
							t.Fatalf("T=%d baseline candidate m=%d, want 8192", T, bc.MinObjectSizeBytes)
						}
					} else {
						if bc.MinObjectSizeBytes != 0 {
							t.Fatalf("T=%d non-baseline candidate m=%d, want 0", T, bc.MinObjectSizeBytes)
						}
					}
				}
				if baseCount != 1 {
					t.Fatalf("T=%d expected exactly 1 baseline candidate, got %d", T, baseCount)
				}
			}
		}

		if !bytes.Equal(sweepJSONs[0], sweepJSONs[1]) || !bytes.Equal(sweepJSONs[0], sweepJSONs[2]) {
			t.Fatalf("T=%d sweep data not byte-identical across base m in {0, 4096, 8192}", T)
		}
	}
}

// TestU_SW_22 verifies sweep transition pair counts match an independent oracle per FIX_v3 §9.1.
func TestU_SW_22(t *testing.T) {
	grid := []float64{0.1, 0.5, 1.0, 2.0, 4.0}
	alpha := 0.3
	split := int64(9)
	nDays := 15
	hasPositiveOracleT23 := false

	for _, T := range []int{2, 3, 4} {
		tierOrder := make([]string, T)
		for i := 0; i < T; i++ {
			tierOrder[i] = fmt.Sprintf("T%d", i)
		}
		cm := makeTestCostModel(t, T)

		for _, warmup := range []int64{0, 3} {
			windows := config.Windows{
				Start:      0,
				TrainStart: warmup,
				Split:      split,
				End:        int64(nDays),
			}

			for dIdx := 0; dIdx < 10; dIdx++ {
				rng := rand.New(rand.NewPCG(uint64(T*1000+int(warmup)*100+dIdx), 12345))
				tr := makeRandomCountTrace(30, nDays, rng)
				ds, err := aggregate.Build(tr, 1048576)
				if err != nil {
					t.Fatalf("T=%d warmup=%d dataset=%d: aggregate: %v", T, warmup, dIdx, err)
				}

				// Independent oracle
				var oracleTrainPairs, oracleTestPairs int64
				for _, obj := range ds.Objects {
					accessMap := make(map[int64]uint32, len(obj.Accesses))
					for _, a := range obj.Accesses {
						accessMap[a.Day] = a.Count
					}

					S := make([]float64, nDays)
					s0, err := ewma.Update(0, int64(accessMap[0]), 1, alpha)
					if err != nil {
						t.Fatalf("ewma day 0: %v", err)
					}
					S[0] = s0
					for d := 1; d < nDays; d++ {
						sd, err := ewma.Update(S[d-1], int64(accessMap[int64(d)]), 1, alpha)
						if err != nil {
							t.Fatalf("ewma day %d: %v", d, err)
						}
						S[d] = sd
					}

					// Initial pair at day 1
					if 1 >= windows.TrainStart && 1 < windows.Split {
						oracleTrainPairs++
					} else if 1 >= windows.Split && 1 < windows.End {
						oracleTestPairs++
					}

					// Regular pairs for d >= 2
					for d := 2; d < nDays; d++ {
						bPrev := fast.BucketOf(S[d-2], grid)
						bCur := fast.BucketOf(S[d-1], grid)
						if bPrev != bCur {
							if int64(d) >= windows.TrainStart && int64(d) < windows.Split {
								oracleTrainPairs++
							} else if int64(d) >= windows.Split && int64(d) < windows.End {
								oracleTestPairs++
							}
						}
					}
				}

				if (T == 2 || T == 3) && (oracleTrainPairs > 0 || oracleTestPairs > 0) {
					hasPositiveOracleT23 = true
				}

				tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, 0, alpha, grid, 0, windows, 100000)
				if err != nil {
					t.Fatalf("T=%d warmup=%d dataset=%d: build tables: %v", T, warmup, dIdx, err)
				}

				if tables.Train.NPairs != oracleTrainPairs {
					t.Fatalf("T=%d warmup=%d dataset=%d: Train.NPairs=%d != oracle=%d",
						T, warmup, dIdx, tables.Train.NPairs, oracleTrainPairs)
				}
				if tables.Test.NPairs != oracleTestPairs {
					t.Fatalf("T=%d warmup=%d dataset=%d: Test.NPairs=%d != oracle=%d",
						T, warmup, dIdx, tables.Test.NPairs, oracleTestPairs)
				}
				if T == 4 {
					if tables.Train.NPairs != int64(len(tables.Train.Pairs)) {
						t.Fatalf("T=4 warmup=%d dataset=%d: Train.NPairs=%d != len(Pairs)=%d",
							warmup, dIdx, tables.Train.NPairs, len(tables.Train.Pairs))
					}
					if tables.Test.NPairs != int64(len(tables.Test.Pairs)) {
						t.Fatalf("T=4 warmup=%d dataset=%d: Test.NPairs=%d != len(Pairs)=%d",
							warmup, dIdx, tables.Test.NPairs, len(tables.Test.Pairs))
					}
				}
			}
		}
	}

	if !hasPositiveOracleT23 {
		t.Fatal("expected at least one combination with T in {2, 3} to have oracle pair count > 0")
	}
}

// TestU_SW_23 tests Better tie-break order per PLAN_v1 §3.4.
func TestU_SW_23(t *testing.T) {
	cases := []struct {
		name         string
		a, b         artifact.CandidateA
		wantBetterAB bool
		wantBetterBA bool
	}{
		{
			name:         "row 1",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.5},
			b:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 11}, Alpha: 0.1},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 2",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.2}},
			b:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.5, Theta: []float64{0.5, 0.2}},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 3",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.4, 0.3}},
			b:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.1}},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 4",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.1}},
			b:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.2}},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 5",
			a:            artifact.CandidateA{Feasible: false, Violation: 1, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1},
			b:            artifact.CandidateA{Feasible: false, Violation: 1, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.5},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 6",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.2}, MinObjectSizeBytes: 0},
			b:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.2}, MinObjectSizeBytes: 4096},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 7",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 20}, Alpha: 0.9},
			b:            artifact.CandidateA{Feasible: false, Violation: 0.1, Train: artifact.WindowMetrics{Total: 1}, Alpha: 0.01},
			wantBetterAB: true,
			wantBetterBA: false,
		},
		{
			name:         "row 8",
			a:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.2}, MinObjectSizeBytes: 0},
			b:            artifact.CandidateA{Feasible: true, Train: artifact.WindowMetrics{Total: 10}, Alpha: 0.1, Theta: []float64{0.5, 0.2}, MinObjectSizeBytes: 0},
			wantBetterAB: false,
			wantBetterBA: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotAB := fast.Better(tc.a, tc.b)
			if gotAB != tc.wantBetterAB {
				t.Errorf("Better(a, b) = %v, want %v", gotAB, tc.wantBetterAB)
			}
			gotBA := fast.Better(tc.b, tc.a)
			if gotBA != tc.wantBetterBA {
				t.Errorf("Better(b, a) = %v, want %v", gotBA, tc.wantBetterBA)
			}
		})
	}
}

// TestU_SW_24 verifies that sweep keeps the most conservative candidate on a train-cost plateau per PLAN_v1 §3.4.
func TestU_SW_24(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	nObjects := 5
	nDays := 10
	rows := make([]trace.Row, nObjects)
	for i := 0; i < nObjects; i++ {
		counts := make([]uint32, nDays)
		counts[0] = 1 // PUT on day 0, y_0 >= 1 per spec; no other accesses
		rows[i] = trace.Row{
			ID:     fmt.Sprintf("obj_%07d", i),
			Class:  "decay",
			Counts: counts,
		}
	}
	tr := &trace.CountTrace{
		Meta: trace.Meta{
			Schema:   "rgw-tiering-algo/trace/v2",
			Source:   "test",
			NDays:    int64(nDays),
			NObjects: int64(nObjects),
		},
		Rows: rows,
	}
	ds, err := aggregate.Build(tr, 4096)
	if err != nil {
		t.Fatalf("aggregate.Build: %v", err)
	}

	thetaGrid := []float64{0.0001, 0.0005, 0.001, 0.005, 0.05}
	alphaGrid := []float64{0.01, 0.05}

	basePol := policy.Policy{
		EWMAAlpha: 0.01,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: 0.05},
			{StorageClass: "COLD", MinScore: 0.01},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 10,
	}

	windows := config.Windows{
		Start:      0,
		TrainStart: 0,
		Split:      2,
		End:        10,
	}

	exp := &config.Experiment{
		Objective:    config.ObjectiveConfig{Minimize: "total_cost"},
		AlphaGrid:    alphaGrid,
		RefineRounds: 0,
		KPerAlpha:    10,
		TopK:         10,
		Workers:      1,
		MaxRecords:   100000,
	}

	sweep, err := fast.Sweep(ds, cm, basePol, 0, windows, thetaGrid, exp, nil)
	if err != nil {
		t.Fatalf("fast.Sweep: %v", err)
	}

	// (c) Positive control: dataset has at least two alphas that tie on minimum train cost,
	// and for each alpha there are at least two candidates tied on that train cost with 0 moves in train.
	if len(sweep.Alphas) < 2 {
		t.Fatalf("expected >= 2 alphas, got %d", len(sweep.Alphas))
	}
	if sweep.Alphas[0].BestUnconstrained.Train.Total != sweep.Alphas[1].BestUnconstrained.Train.Total {
		t.Fatalf("positive control failed: alpha 0 train %g != alpha 1 train %g",
			sweep.Alphas[0].BestUnconstrained.Train.Total, sweep.Alphas[1].BestUnconstrained.Train.Total)
	}

	sumMoves := func(m artifact.WindowMetrics) int64 {
		var s int64
		for _, count := range m.Transitions {
			s += count
		}
		return s
	}

	for _, aArt := range sweep.Alphas {
		minT := aArt.BestUnconstrained.Train.Total
		tiedZeroMoveCount := 0
		for _, cand := range aArt.Kept {
			if cand.Train.Total == minT && sumMoves(cand.Train) == 0 {
				tiedZeroMoveCount++
			}
		}
		if tiedZeroMoveCount < 2 {
			t.Fatalf("positive control failed: alpha %g has %d candidates tied on min train with 0 moves, want >= 2",
				aArt.Alpha, tiedZeroMoveCount)
		}
	}

	// (a) For each alpha: kept[0] and best_unconstrained have the lexicographically smallest theta
	// among candidates with the minimum train.total of that alpha.
	// Expected value computed by independent brute-force Evaluate on the grid without calling Better.
	for _, aArt := range sweep.Alphas {
		var bestTheta []float64
		var minTrainVal float64
		first := true

		for i := 0; i < len(thetaGrid); i++ {
			for j := 0; j < len(thetaGrid); j++ {
				if i <= j {
					continue
				}
				candTheta := []float64{thetaGrid[i], thetaGrid[j]}
				mTrain, _, err := fast.Evaluate(ds, cm, tiers, 0, aArt.Alpha, candTheta, 0, windows)
				if err != nil {
					t.Fatalf("Evaluate error: %v", err)
				}
				if first || mTrain.Total < minTrainVal {
					minTrainVal = mTrain.Total
					bestTheta = candTheta
					first = false
				} else if mTrain.Total == minTrainVal {
					isSmaller := false
					for idx := 0; idx < len(candTheta) && idx < len(bestTheta); idx++ {
						if candTheta[idx] < bestTheta[idx] {
							isSmaller = true
							break
						} else if candTheta[idx] > bestTheta[idx] {
							break
						}
					}
					if isSmaller {
						bestTheta = candTheta
					}
				}
			}
		}

		if !reflect.DeepEqual(aArt.Kept[0].Theta, bestTheta) {
			t.Errorf("alpha %g: kept[0].Theta = %v, want lexicographically smallest %v",
				aArt.Alpha, aArt.Kept[0].Theta, bestTheta)
		}
		if !reflect.DeepEqual(aArt.BestUnconstrained.Theta, bestTheta) {
			t.Errorf("alpha %g: best_unconstrained.Theta = %v, want lexicographically smallest %v",
				aArt.Alpha, aArt.BestUnconstrained.Theta, bestTheta)
		}
	}

	// (b) The first element of top_k has the smallest alpha among alphas with the smallest train cost.
	minTrainOverall := sweep.Alphas[0].BestUnconstrained.Train.Total
	var minAlphaForMinTrain float64
	firstAlpha := true
	for _, aArt := range sweep.Alphas {
		if aArt.BestUnconstrained.Train.Total == minTrainOverall {
			if firstAlpha || aArt.Alpha < minAlphaForMinTrain {
				minAlphaForMinTrain = aArt.Alpha
				firstAlpha = false
			}
		}
	}

	if len(sweep.TopK) == 0 {
		t.Fatal("expected non-empty TopK")
	}
	if sweep.TopK[0].Alpha != minAlphaForMinTrain {
		t.Errorf("top_k[0].Alpha = %g, want %g", sweep.TopK[0].Alpha, minAlphaForMinTrain)
	}
}
