// Package fast implements plot dataset generation for interactive report rendering.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11.7
// Key Invariant: A7: Numbers in plot files are computed once in Go; UI does not recompute costs.
// Boundary: Data serialization layer emitting JSON files into plots/ subdirectory.

package fast

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// CellMetrics contains cost and constraint metrics for a single grid point.
type CellMetrics struct {
	Storage         float64   `json:"storage"`
	Access          float64   `json:"access"`
	Move            float64   `json:"move"`
	Total           float64   `json:"total"`
	TierFraction    []float64 `json:"tier_fraction"`
	ColdAccessRatio float64   `json:"cold_access_ratio"`
	MeanLatencyMs   float64   `json:"mean_latency_ms"`
	Feasible        bool      `json:"feasible"`
}

// GridCell contains train and test metrics for a (theta_0, theta_1) grid cell.
type GridCell struct {
	Train CellMetrics `json:"train"`
	Test  CellMetrics `json:"test"`
}

// HistBin holds a single histogram bin.
type HistBin struct {
	Lo    float64 `json:"lo"`
	Hi    float64 `json:"hi"`
	Count int64   `json:"count"`
}

// FullSimPoint holds Layer B simulation data plotted over Layer A curves.
type FullSimPoint struct {
	Theta              []float64 `json:"theta"`
	MinObjectSizeBytes int64     `json:"min_object_size_bytes"`
	TrainTotal         float64   `json:"train_total"`
	TestTotal          float64   `json:"test_total"`
}

// AlphaPlotData matches plots/alpha/<i>.json format.
type AlphaPlotData struct {
	Alpha         float64            `json:"alpha"`
	Source        string             `json:"source"`
	OPT           map[string]float64 `json:"opt"`
	ThetaAxes     [][]float64        `json:"theta_axes"`
	Grid1D        []*GridCell        `json:"grid_1d,omitempty"`
	Grid2D        [][]*GridCell      `json:"grid_2d,omitempty"`
	Best          map[string]any     `json:"best"`
	Hist          []HistBin          `json:"hist"`
	FullSimPoints []FullSimPoint     `json:"full_sim_points"`
}

// BuildHistogram builds score histogram with dedicated bin for s=0 and log10 bins for s > 0.
func BuildHistogram(records []Record, histBins int, thetaMin, sMax float64) []HistBin {
	if histBins <= 0 {
		histBins = 20
	}
	var zeroCount int64
	var posScores []float64

	for _, r := range records {
		if r.Score == 0 {
			zeroCount++
		} else if r.Score > 0 {
			posScores = append(posScores, r.Score)
		}
	}

	bins := []HistBin{
		{Lo: 0, Hi: 0, Count: zeroCount},
	}

	if len(posScores) == 0 {
		return bins
	}

	if thetaMin <= 0 {
		thetaMin = 1e-4
	}
	if sMax <= thetaMin {
		sMax = thetaMin * 10.0
	}

	logMin := math.Log10(thetaMin)
	logMax := math.Log10(sMax)
	binStep := (logMax - logMin) / float64(histBins)

	posBins := make([]HistBin, histBins)
	for i := 0; i < histBins; i++ {
		lo := math.Pow(10, logMin+float64(i)*binStep)
		hi := math.Pow(10, logMin+float64(i+1)*binStep)
		posBins[i] = HistBin{Lo: lo, Hi: hi}
	}

	for _, s := range posScores {
		if s < thetaMin {
			posBins[0].Count++
			continue
		}
		if s >= sMax {
			posBins[histBins-1].Count++
			continue
		}
		idx := int((math.Log10(s) - logMin) / binStep)
		if idx < 0 {
			idx = 0
		}
		if idx >= histBins {
			idx = histBins - 1
		}
		posBins[idx].Count++
	}

	return append(bins, posBins...)
}

// ReduceGrid downsamples theta grid evenly if length > maxPoints, retaining best and base points.
func ReduceGrid(grid []float64, maxPoints int, keepThetas []float64) []float64 {
	if maxPoints <= 0 || len(grid) <= maxPoints {
		return grid
	}
	keepMap := make(map[float64]bool)
	for _, th := range keepThetas {
		keepMap[th] = true
	}

	step := float64(len(grid)-1) / float64(maxPoints-1)
	selected := make(map[float64]bool)

	for i := 0; i < maxPoints; i++ {
		idx := int(math.Round(float64(i) * step))
		if idx < len(grid) {
			selected[grid[idx]] = true
		}
	}
	for th := range keepMap {
		selected[th] = true
	}

	var res []float64
	for th := range selected {
		res = append(res, th)
	}
	sort.Float64s(res)
	return res
}

// AlphaGridPoint matches entry in plots/alpha_grid.json.
type AlphaGridPoint struct {
	Alpha                   float64   `json:"alpha"`
	Source                  string    `json:"source"`
	ThetaStar               []float64 `json:"theta_star"`
	Feasible                bool      `json:"feasible"`
	TrainRatio              float64   `json:"train_ratio"`
	TestRatio               float64   `json:"test_ratio"`
	UnconstrainedTrainRatio float64   `json:"unconstrained_train_ratio"`
}

// AlphaGridSummary represents plots/alpha_grid.json.
type AlphaGridSummary struct {
	Points      []AlphaGridPoint `json:"points"`
	ChosenAlpha float64          `json:"chosen_alpha"`
}

// GeneratePlots builds all plots/ files under outDir.
func GeneratePlots(
	trainRecs, testRecs []Record,
	trainTrans, testTrans []TransitionRecord,
	sweepRes *AlphaSweepResult,
	thetaGrid []float64,
	cm *cost.Model,
	tierOrder []string,
	obj ObjectiveConfig,
	optTrain, optTest float64,
	plotGridMax int,
	histBins int,
	outDir string,
) error {
	plotsDir := filepath.Join(outDir, "plots")
	alphaDir := filepath.Join(plotsDir, "alpha")
	if err := os.MkdirAll(alphaDir, 0755); err != nil {
		return err
	}

	numTiers := len(tierOrder)
	psTrain := BuildPrefixSums(trainRecs, cm, tierOrder)
	psTest := BuildPrefixSums(testRecs, cm, tierOrder)

	var moveTrain1D, moveTest1D []float64
	var moveTrain2D, moveTest2D [][]float64
	if numTiers == 2 {
		moveTrain1D = Build1DMoveDiff(trainTrans, thetaGrid, cm, tierOrder)
		moveTest1D = Build1DMoveDiff(testTrans, thetaGrid, cm, tierOrder)
	} else if numTiers == 3 {
		moveTrain2D = Build2DMoveDiff(trainTrans, thetaGrid, thetaGrid, cm, tierOrder)
		moveTest2D = Build2DMoveDiff(testTrans, thetaGrid, thetaGrid, cm, tierOrder)
	}

	sMax := 1.0
	for _, r := range trainRecs {
		if r.Score > sMax {
			sMax = r.Score
		}
	}
	hist := BuildHistogram(trainRecs, histBins, thetaGrid[0], sMax)

	var alphaGridPoints []AlphaGridPoint

	for idx, alpha := range sweepRes.Alphas {
		// Determine best theta for this alpha
		var bestCand Candidate
		var unconstrainedBest Candidate
		bestCand.TotalCostTrain = math.Inf(1)
		unconstrainedBest.TotalCostTrain = math.Inf(1)

		source := "coarse"

		pData := AlphaPlotData{
			Alpha:  alpha,
			Source: source,
			OPT: map[string]float64{
				"train": optTrain,
				"test":  optTest,
			},
			Hist:          hist,
			FullSimPoints: []FullSimPoint{},
		}

		if numTiers == 2 {
			pData.ThetaAxes = [][]float64{thetaGrid}
			pData.Grid1D = make([]*GridCell, len(thetaGrid))

			for i, th0 := range thetaGrid {
				th := []float64{th0}
				trDay, trSt, trAc, trCold, trLat, trFrac := psTrain.DayMetrics(trainRecs, th, tierOrder)
				trMv := moveTrain1D[i]
				trTot := trDay + trMv
				trFeas, trViol := CheckFeasibility(obj, trCold, trLat)

				teDay, teSt, teAc, teCold, teLat, teFrac := psTest.DayMetrics(testRecs, th, tierOrder)
				teMv := moveTest1D[i]
				teTot := teDay + teMv
				teFeas, _ := CheckFeasibility(obj, teCold, teLat)

				cell := &GridCell{
					Train: CellMetrics{
						Storage: trSt, Access: trAc, Move: trMv, Total: trTot,
						TierFraction: trFrac, ColdAccessRatio: trCold, MeanLatencyMs: trLat, Feasible: trFeas,
					},
					Test: CellMetrics{
						Storage: teSt, Access: teAc, Move: teMv, Total: teTot,
						TierFraction: teFrac, ColdAccessRatio: teCold, MeanLatencyMs: teLat, Feasible: teFeas,
					},
				}
				pData.Grid1D[i] = cell

				cand := Candidate{
					Alpha: alpha, Thetas: th, Feasible: trFeas, Violation: trViol,
					TotalCostTrain: trTot, TotalCostTest: teTot,
				}
				if trFeas && trTot < bestCand.TotalCostTrain {
					bestCand = cand
				}
				if trTot < unconstrainedBest.TotalCostTrain {
					unconstrainedBest = cand
				}
			}
		} else if numTiers == 3 {
			pData.ThetaAxes = [][]float64{thetaGrid, thetaGrid}
			g := len(thetaGrid)
			pData.Grid2D = make([][]*GridCell, g)

			for i := 0; i < g; i++ {
				pData.Grid2D[i] = make([]*GridCell, g)
				for j := 0; j < g; j++ {
					th0 := thetaGrid[i]
					th1 := thetaGrid[j]
					if th0 <= th1 {
						pData.Grid2D[i][j] = nil
						continue
					}
					th := []float64{th0, th1}
					trDay, trSt, trAc, trCold, trLat, trFrac := psTrain.DayMetrics(trainRecs, th, tierOrder)
					trMv := moveTrain2D[i][j]
					trTot := trDay + trMv
					trFeas, trViol := CheckFeasibility(obj, trCold, trLat)

					teDay, teSt, teAc, teCold, teLat, teFrac := psTest.DayMetrics(testRecs, th, tierOrder)
					teMv := moveTest2D[i][j]
					teTot := teDay + teMv
					teFeas, _ := CheckFeasibility(obj, teCold, teLat)

					cell := &GridCell{
						Train: CellMetrics{
							Storage: trSt, Access: trAc, Move: trMv, Total: trTot,
							TierFraction: trFrac, ColdAccessRatio: trCold, MeanLatencyMs: trLat, Feasible: trFeas,
						},
						Test: CellMetrics{
							Storage: teSt, Access: teAc, Move: teMv, Total: teTot,
							TierFraction: teFrac, ColdAccessRatio: teCold, MeanLatencyMs: teLat, Feasible: teFeas,
						},
					}
					pData.Grid2D[i][j] = cell

					cand := Candidate{
						Alpha: alpha, Thetas: th, Feasible: trFeas, Violation: trViol,
						TotalCostTrain: trTot, TotalCostTest: teTot,
					}
					if trFeas && trTot < bestCand.TotalCostTrain {
						bestCand = cand
					}
					if trTot < unconstrainedBest.TotalCostTrain {
						unconstrainedBest = cand
					}
				}
			}
		}

		pData.Best = map[string]any{
			"feasible":      bestCand,
			"unconstrained": unconstrainedBest,
		}

		// Save plots/alpha/<i>.json
		alphaFile := filepath.Join(alphaDir, fmt.Sprintf("%d.json", idx))
		b, err := json.MarshalIndent(pData, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(alphaFile, b, 0644); err != nil {
			return err
		}

		// Alpha grid summary point
		trRatio := 0.0
		teRatio := 0.0
		if optTrain > 0 {
			trRatio = bestCand.TotalCostTrain / optTrain
		}
		if optTest > 0 {
			teRatio = bestCand.TotalCostTest / optTest
		}
		unRatio := 0.0
		if optTrain > 0 {
			unRatio = unconstrainedBest.TotalCostTrain / optTrain
		}

		alphaGridPoints = append(alphaGridPoints, AlphaGridPoint{
			Alpha:                   alpha,
			Source:                  source,
			ThetaStar:               bestCand.Thetas,
			Feasible:                bestCand.Feasible,
			TrainRatio:              trRatio,
			TestRatio:               teRatio,
			UnconstrainedTrainRatio: unRatio,
		})
	}

	// Write plots/alpha_grid.json
	agSummary := AlphaGridSummary{
		Points:      alphaGridPoints,
		ChosenAlpha: sweepRes.Chosen.Alpha,
	}
	agBytes, err := json.MarshalIndent(agSummary, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(plotsDir, "alpha_grid.json"), agBytes, 0644)
}
