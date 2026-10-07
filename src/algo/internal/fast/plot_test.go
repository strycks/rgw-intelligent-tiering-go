// Package fast tests plot file generation, downsampling, and histogram properties.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11.7, §14.3
// Key Invariant: A7: Numbers in plot files equal exact calculations without web client recomputation.
// Boundary: Unit tests verifying plot schema structures, grid cells, and histogram consistency.

package fast_test

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
)

// TestU_PLOT_01 verifies grid cells in plots/alpha/*.json match brute force within 1e-9, and invalid cells are null.
func TestU_PLOT_01(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD", "GLACIER"}
	thetas := []float64{0.5, 1.0, 2.0}
	alpha := 0.3
	rng := rand.New(rand.NewPCG(123, 456))

	obj := makeRandomObject("obj", 10, rng)
	recs, _, trans, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 10, 10, 0)
	sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

	objConfig := fast.ObjectiveConfig{Minimize: "total_cost"}
	sweepRes := fast.SweepAlphas(
		recs, recs, trans, trans,
		[]float64{alpha}, thetas, cm, tierOrder, objConfig,
		5, 5, 0, 0, 0, 1,
	)

	tmpDir := t.TempDir()
	err = fast.GeneratePlots(
		recs, recs, trans, trans,
		sweepRes, thetas, cm, tierOrder, objConfig,
		100.0, 100.0, 10, 10, tmpDir,
	)
	if err != nil {
		t.Fatalf("generate plots: %v", err)
	}

	// Read plots/alpha/0.json
	plotFile := filepath.Join(tmpDir, "plots", "alpha", "0.json")
	data, err := os.ReadFile(plotFile)
	if err != nil {
		t.Fatal(err)
	}

	var pData fast.AlphaPlotData
	if err := json.Unmarshal(data, &pData); err != nil {
		t.Fatal(err)
	}

	if len(pData.Grid2D) != len(thetas) {
		t.Fatalf("grid2d len = %d; want %d", len(pData.Grid2D), len(thetas))
	}

	for i := 0; i < len(thetas); i++ {
		for j := 0; j < len(thetas); j++ {
			cell := pData.Grid2D[i][j]
			th0 := thetas[i]
			th1 := thetas[j]

			if th0 <= th1 {
				if cell != nil {
					t.Errorf("cell (%d, %d) with th0=%.2f <= th1=%.2f should be null, got %+v", i, j, th0, th1, cell)
				}
				continue
			}

			if cell == nil {
				t.Fatalf("valid cell (%d, %d) is null", i, j)
			}

			// Verify train total cost against brute force
			bTot, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, []float64{th0, th1}, cm, tierOrder)
			if math.Abs(cell.Train.Total-bTot) > 1e-9 {
				t.Errorf("cell (%d, %d) train total %.9f != brute %.9f", i, j, cell.Train.Total, bTot)
			}
		}
	}
}

// TestU_PLOT_02 verifies histogram total count equals train record count and bins do not overlap.
func TestU_PLOT_02(t *testing.T) {
	records := []fast.Record{
		{Score: 0.0},
		{Score: 0.0},
		{Score: 0.0},
		{Score: 0.05},
		{Score: 0.1},
		{Score: 0.5},
		{Score: 1.0},
		{Score: 2.5},
	}

	bins := fast.BuildHistogram(records, 5, 0.01, 10.0)

	// Bin 0 is for s = 0
	if bins[0].Lo != 0 || bins[0].Hi != 0 || bins[0].Count != 3 {
		t.Errorf("bin 0 mismatch: %+v; want count 3", bins[0])
	}

	var totalCount int64
	for i, b := range bins {
		totalCount += b.Count
		if i > 1 {
			// Check consecutive non-overlapping bins for i >= 1
			prev := bins[i-1]
			if math.Abs(prev.Hi-b.Lo) > 1e-6 {
				t.Errorf("bins %d and %d not contiguous: prev.Hi=%.6f, cur.Lo=%.6f", i-1, i, prev.Hi, b.Lo)
			}
		}
	}

	if totalCount != int64(len(records)) {
		t.Errorf("histogram total count = %d; want %d", totalCount, len(records))
	}
}

// TestU_PLOT_03 verifies alpha_grid.json test_ratio matches brute force theta* on test window within 1e-9.
func TestU_PLOT_03(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tierOrder := []string{"STANDARD", "COLD"}
	thetas := []float64{0.5, 1.0, 2.0}
	alpha := 0.25
	rng := rand.New(rand.NewPCG(999, 111))

	obj := makeRandomObject("obj", 15, rng)
	trainRecs, testRecs, trainTrans, testTrans := fast.ReplayObjectAlpha(obj, alpha, 0, 0, 8, 15, 0)
	sort.Slice(trainRecs, func(i, j int) bool { return trainRecs[i].Score < trainRecs[j].Score })
	sort.Slice(testRecs, func(i, j int) bool { return testRecs[i].Score < testRecs[j].Score })

	objConfig := fast.ObjectiveConfig{Minimize: "total_cost"}
	sweepRes := fast.SweepAlphas(
		trainRecs, testRecs, trainTrans, testTrans,
		[]float64{alpha}, thetas, cm, tierOrder, objConfig,
		5, 5, 0, 0, 0, 1,
	)

	tmpDir := t.TempDir()
	optTrain := 50.0
	optTest := 60.0
	err = fast.GeneratePlots(
		trainRecs, testRecs, trainTrans, testTrans,
		sweepRes, thetas, cm, tierOrder, objConfig,
		optTrain, optTest, 10, 10, tmpDir,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Read plots/alpha_grid.json
	agFile := filepath.Join(tmpDir, "plots", "alpha_grid.json")
	data, err := os.ReadFile(agFile)
	if err != nil {
		t.Fatal(err)
	}

	var ag fast.AlphaGridSummary
	if err := json.Unmarshal(data, &ag); err != nil {
		t.Fatal(err)
	}

	if len(ag.Points) != 1 {
		t.Fatalf("points len = %d; want 1", len(ag.Points))
	}

	pt := ag.Points[0]
	// Verify test ratio against brute force of thetaStar on test window
	bTotTest, _, _, _, _, _, _ := fast.BruteForceMetrics(testRecs, testTrans, pt.ThetaStar, cm, tierOrder)
	expectedTestRatio := bTotTest / optTest

	if math.Abs(pt.TestRatio-expectedTestRatio) > 1e-9 {
		t.Errorf("test_ratio = %.9f; want %.9f (brute=%.9f)", pt.TestRatio, expectedTestRatio, bTotTest)
	}
}

// TestU_PLOT_04 verifies downsampling theta grid retains best point and base policy theta.
func TestU_PLOT_04(t *testing.T) {
	origGrid := []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2}
	bestTheta := 0.45
	baseTheta := 0.85
	keep := []float64{bestTheta, baseTheta}

	maxPoints := 5
	reduced := fast.ReduceGrid(origGrid, maxPoints, keep)

	if len(reduced) < maxPoints {
		t.Errorf("reduced len = %d; expected at least %d", len(reduced), maxPoints)
	}

	hasBest := false
	hasBase := false
	for _, val := range reduced {
		if val == bestTheta {
			hasBest = true
		}
		if val == baseTheta {
			hasBase = true
		}
	}

	if !hasBest {
		t.Error("reduced grid missing bestTheta")
	}
	if !hasBase {
		t.Error("reduced grid missing baseTheta")
	}
}
