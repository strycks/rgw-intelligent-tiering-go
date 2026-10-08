package tests

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
	"github.com/strycks/rgw-tiering-algo/internal/testoracle"
	"github.com/strycks/rgw-tiering-algo/internal/viterbi"
)

// TestU_SW_14 verifies initial_storage_class = COLD across Layer A, Layer B and OPT.
// Spec reference: docs/PLANS/algo/FIX_v1.md §11.5 U-SW-14
func TestU_SW_14(t *testing.T) {
	root := findRepoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	tiers := []string{"STANDARD", "COLD", "GLACIER"}
	i0 := 1 // COLD
	alpha := 0.5
	theta := []float64{0.8, 0.1}
	grid := []float64{0.1, 0.8}
	var m int64 = 4096

	// Object 1: normal size 1 MiB, created day 1 (within window [0, 10))
	obj1 := &aggregate.Object{
		ID:        "obj_normal",
		Index:     0,
		Size:      1048576,
		CreateDay: 1,
		EndDay:    10,
		Accesses: []aggregate.DayCount{
			{Day: 1, Count: 20}, // Triggers promotion to STANDARD
		},
	}

	// Object 2: small size 500 bytes (< m), created day 0
	obj2 := &aggregate.Object{
		ID:        "obj_small",
		Index:     1,
		Size:      500,
		CreateDay: 0,
		EndDay:    10,
		Accesses: []aggregate.DayCount{
			{Day: 1, Count: 10},
		},
	}

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{obj1, obj2},
		Config: aggregate.Config{
			StartDay:   0,
			NDays:      10,
			DaySeconds: 86400,
		},
	}

	windows := config.Windows{
		Start:      0,
		TrainStart: 0,
		Split:      5,
		End:        10,
	}

	// 1. Layer A table and Evaluate
	tables, err := fast.BuildAlphaTables(ds, cm, tiers, i0, alpha, grid, m, windows, 100000)
	if err != nil {
		t.Fatalf("BuildAlphaTables: %v", err)
	}
	tableTrain := tables.Train.EvaluateWindow([]int{1, 0}, cm)

	evalTrain, _, err := fast.Evaluate(ds, cm, tiers, i0, alpha, theta, m, windows)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}

	// 2. Independent oracle
	oracleTrain, err := testoracle.SimulateWindow(ds, cm, tiers, i0, alpha, theta, m, 0, 5)
	if err != nil {
		t.Fatalf("testoracle: %v", err)
	}

	if math.Abs(evalTrain.Total-oracleTrain.Total) > 1e-9 {
		t.Fatalf("Layer A Evaluate (%.6f) mismatch oracle (%.6f)", evalTrain.Total, oracleTrain.Total)
	}
	if math.Abs(tableTrain.Total-oracleTrain.Total) > 1e-9 {
		t.Fatalf("Layer A Table (%.6f) mismatch oracle (%.6f)", tableTrain.Total, oracleTrain.Total)
	}

	// First move has correct direction: COLD -> STANDARD
	if evalTrain.Transitions["COLD->STANDARD"] != 1 {
		t.Fatalf("expected COLD->STANDARD transition in Layer A, got: %v", evalTrain.Transitions)
	}

	// 3. Layer B
	basePol := policy.Policy{
		EWMAAlpha: alpha,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", MinScore: theta[0]},
			{StorageClass: "COLD", MinScore: theta[1]},
			{StorageClass: "GLACIER", MinScore: 0.0},
		},
		MinObjectSizeBytes: m,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	cfg := fullsim.SimulationConfig{
		CostModel:           cm,
		BasePolicy:          basePol,
		WarmupDays:          0,
		SplitDay:            5,
		InitialTier:         i0,
		InitialStorageClass: tiers[i0],
		RecordDetails:       true,
	}

	cand := fullsim.Candidate{
		Alpha:              alpha,
		Theta:              theta,
		MinObjectSizeBytes: m,
		DeferDays:          1,
		MaxEvalHorizonDays: 365,
	}

	resB, hist, err := fullsim.RunCandidate(ds, nil, cfg, cand)
	if err != nil {
		t.Fatalf("Layer B RunCandidate: %v", err)
	}

	// Layer B objects start in COLD
	if hist.TierByDay[0][1] != "COLD" {
		t.Fatalf("obj1 day 1 initial tier: got %s, want COLD", hist.TierByDay[0][1])
	}
	if hist.TierByDay[1][0] != "COLD" {
		t.Fatalf("obj2 day 0 initial tier: got %s, want COLD", hist.TierByDay[1][0])
	}

	// Small object stays in COLD for all days
	for d := int64(0); d < 10; d++ {
		if hist.TierByDay[1][d] != "COLD" {
			t.Fatalf("small obj2 on day %d moved out of COLD: %s", d, hist.TierByDay[1][d])
		}
	}

	// First move in Layer B is COLD->STANDARD
	if resB.Transitions["COLD->STANDARD"] != 1 {
		t.Fatalf("expected Layer B COLD->STANDARD transition, got: %v", resB.Transitions)
	}

	// 4. Viterbi OPT
	optSummary := viterbi.SolveDataset(ds, cm, tiers, 0, 5, i0)
	if optSummary.TotalCost > evalTrain.Total+1e-9 {
		t.Fatalf("OPT cost (%.6f) > Layer A cost (%.6f)", optSummary.TotalCost, evalTrain.Total)
	}
	layerBTrainCost := resB.Train.StorageCost + resB.Train.AccessCost + resB.Train.MoveCost
	if optSummary.TotalCost > layerBTrainCost+1e-9 {
		t.Fatalf("OPT cost (%.6f) > Layer B train cost (%.6f)", optSummary.TotalCost, layerBTrainCost)
	}
}

func findRepoRoot(t *testing.T) string {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get current working directory: %v", err)
	}
	algoRoot := cwd
	for {
		if _, err := os.Stat(filepath.Join(algoRoot, "go.mod")); err == nil {
			return algoRoot
		}
		parent := filepath.Dir(algoRoot)
		if parent == algoRoot {
			t.Fatalf("failed to locate algo root containing go.mod")
		}
		algoRoot = parent
	}
}
