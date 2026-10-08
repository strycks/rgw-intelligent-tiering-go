// Package fast implements candidate generation, alpha grid refinement, and coordinate descent search.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9, §11.5, §11.6
// Key Invariant: A5: Candidate cost in fast sweep equals brute force; deterministic tie-breaking.
// Boundary: Layer A candidate selector producing candidate pool for Layer B verification.

package fast

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"

	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// ConstraintConfig defines a budget constraint on candidate metrics.
type ConstraintConfig struct {
	Metric   string  `json:"metric"`
	TierFrom string  `json:"tier_from,omitempty"`
	Max      float64 `json:"max"`
}

// ObjectiveConfig defines the optimization objective and constraints.
type ObjectiveConfig struct {
	Minimize    string             `json:"minimize"`
	Constraints []ConstraintConfig `json:"constraints"`
}

// Candidate holds candidate parameters and evaluated metrics.
type Candidate struct {
	Alpha              float64   `json:"alpha"`
	Thetas             []float64 `json:"thetas"`
	MinObjectSizeBytes int64     `json:"min_object_size_bytes"`
	Feasible           bool      `json:"feasible"`
	Violation          float64   `json:"violation"` // sum max(0, v/max - 1)
	TotalCostTrain     float64   `json:"total_cost_train"`
	StorageCostTrain   float64   `json:"storage_cost_train"`
	AccessCostTrain    float64   `json:"access_cost_train"`
	MoveCostTrain      float64   `json:"move_cost_train"`
	ColdRatioTrain     float64   `json:"cold_access_ratio_train"`
	MeanLatencyTrain   float64   `json:"mean_latency_ms_train"`
	TotalCostTest      float64   `json:"total_cost_test"`
	StorageCostTest    float64   `json:"storage_cost_test"`
	AccessCostTest     float64   `json:"access_cost_test"`
	MoveCostTest       float64   `json:"move_cost_test"`
	ColdRatioTest      float64   `json:"cold_access_ratio_test"`
	MeanLatencyTest    float64   `json:"mean_latency_ms_test"`
	RatioToOPTTrain    float64   `json:"ratio_to_opt_train"`
	RatioToOPTTest     float64   `json:"ratio_to_opt_test"`
}

// CheckFeasibility checks whether a candidate meets all constraints.
func CheckFeasibility(obj ObjectiveConfig, coldRatio, meanLatency float64) (feasible bool, violation float64) {
	feasible = true
	for _, c := range obj.Constraints {
		var val float64
		switch c.Metric {
		case "cold_access_ratio":
			val = coldRatio
		case "mean_latency_ms":
			val = meanLatency
		}
		if val > c.Max {
			feasible = false
			if c.Max > 0 {
				violation += (val/c.Max - 1.0)
			} else {
				violation += (val - c.Max)
			}
		}
	}
	return feasible, violation
}

// CoordinateDescent optimizes theta vector when T >= 4 (or arbitrary T).
// Invariant: Candidate returned has cost <= initial starting points and monotonically decreasing thetas.
func CoordinateDescent(
	records []Record,
	trans []TransitionRecord,
	grid []float64,
	cm *cost.Model,
	tierOrder []string,
	obj ObjectiveConfig,
	baseThetas []float64,
	restarts int,
	maxRounds int,
	seed int64,
) Candidate {
	numTiers := len(tierOrder)
	g := len(grid)

	bestCand := Candidate{
		TotalCostTrain: math.Inf(1),
		Thetas:         make([]float64, numTiers-1),
	}

	rng := rand.New(rand.NewPCG(uint64(seed), 0xC00D))

	for r := 0; r < restarts; r++ {
		thetas := make([]float64, numTiers-1)
		if r == 0 && len(baseThetas) == numTiers-1 {
			copy(thetas, baseThetas)
		} else {
			// Random monotonic thetas from grid
			indices := make([]int, numTiers-1)
			for j := range indices {
				indices[j] = rng.IntN(g)
			}
			sort.Sort(sort.Reverse(sort.IntSlice(indices)))
			// Ensure strict descending order
			for j := 0; j < numTiers-1; j++ {
				thetas[j] = grid[indices[j]]
			}
			// Fallback strictly descending
			for j := 0; j < numTiers-2; j++ {
				if thetas[j] <= thetas[j+1] {
					thetas[j] = thetas[j+1] * 1.5
				}
			}
		}

		// Initial evaluation
		curTotal, curSt, curAc, curMv, curCold, curLat, _ := BruteForceMetrics(records, trans, thetas, cm, tierOrder)
		curFeasible, curViol := CheckFeasibility(obj, curCold, curLat)

		for round := 0; round < maxRounds; round++ {
			improved := false

			for j := 0; j < numTiers-1; j++ {
				// Upper bound for theta[j]
				upper := math.Inf(1)
				if j > 0 {
					upper = thetas[j-1]
				}
				// Lower bound for theta[j]
				lower := 0.0
				if j < numTiers-2 {
					lower = thetas[j+1]
				}

				bestJVal := thetas[j]
				bestJCost := curTotal
				bestJFeasible := curFeasible
				bestJViol := curViol
				bestJSt, bestJAc, bestJMv, bestJCold, bestJLat := curSt, curAc, curMv, curCold, curLat

				for _, candidateTheta := range grid {
					if candidateTheta <= lower || candidateTheta >= upper {
						continue
					}
					testThetas := make([]float64, numTiers-1)
					copy(testThetas, thetas)
					testThetas[j] = candidateTheta

					tTot, tSt, tAc, tMv, tCold, tLat, _ := BruteForceMetrics(records, trans, testThetas, cm, tierOrder)
					tFeasible, tViol := CheckFeasibility(obj, tCold, tLat)

					isBetter := false
					if tFeasible && !bestJFeasible {
						isBetter = true
					} else if tFeasible && bestJFeasible && tTot < bestJCost {
						isBetter = true
					} else if !tFeasible && !bestJFeasible && tViol < bestJViol {
						isBetter = true
					}

					if isBetter {
						bestJVal = candidateTheta
						bestJCost = tTot
						bestJFeasible = tFeasible
						bestJViol = tViol
						bestJSt, bestJAc, bestJMv, bestJCold, bestJLat = tSt, tAc, tMv, tCold, tLat
						improved = true
					}
				}

				thetas[j] = bestJVal
				curTotal = bestJCost
				curFeasible = bestJFeasible
				curViol = bestJViol
				curSt, curAc, curMv, curCold, curLat = bestJSt, bestJAc, bestJMv, bestJCold, bestJLat
			}

			if !improved {
				break
			}
		}

		// Update global best across restarts
		isBetter := false
		if curFeasible && !bestCand.Feasible {
			isBetter = true
		} else if curFeasible && bestCand.Feasible && curTotal < bestCand.TotalCostTrain {
			isBetter = true
		} else if !curFeasible && !bestCand.Feasible && curViol < bestCand.Violation {
			isBetter = true
		}

		if isBetter {
			bestCand.Feasible = curFeasible
			bestCand.Violation = curViol
			bestCand.TotalCostTrain = curTotal
			bestCand.StorageCostTrain = curSt
			bestCand.AccessCostTrain = curAc
			bestCand.MoveCostTrain = curMv
			bestCand.ColdRatioTrain = curCold
			bestCand.MeanLatencyTrain = curLat
			bestCand.Thetas = make([]float64, len(thetas))
			copy(bestCand.Thetas, thetas)
		}
	}

	return bestCand
}

// AlphaSweepResult stores Layer A sweep metrics across tested alpha values.
type AlphaSweepResult struct {
	Alphas      []float64   `json:"alphas"`
	TopK        []Candidate `json:"top_k"`
	Chosen      Candidate   `json:"chosen"`
	HasFeasible bool        `json:"has_feasible"`
}

// SweepAlphas runs Layer A alpha grid sweep and refinement.
func SweepAlphas(
	trainRecs, testRecs []Record,
	trainTrans, testTrans []TransitionRecord,
	coarseAlphas []float64,
	thetaGrid []float64,
	cm *cost.Model,
	tierOrder []string,
	obj ObjectiveConfig,
	kPerAlpha int,
	topK int,
	refineRounds int,
	refineTop int,
	refinePoints int,
	workers int,
) *AlphaSweepResult {
	if workers <= 0 {
		workers = 4
	}

	// 1. Collect all alpha values to test
	testedMap := make(map[float64]bool)
	var alphaQueue []float64
	for _, a := range coarseAlphas {
		if a > 0 && a < 1 && !testedMap[a] {
			testedMap[a] = true
			alphaQueue = append(alphaQueue, a)
		}
	}
	sort.Float64s(alphaQueue)

	var allCandidates []Candidate
	var mu sync.Mutex

	evalAlpha := func(alpha float64) []Candidate {
		psTrain := BuildPrefixSums(trainRecs, cm, tierOrder)
		numTiers := len(tierOrder)

		var cands []Candidate

		if numTiers == 2 {
			moveTrain := Build1DMoveDiff(trainTrans, thetaGrid, cm, tierOrder)
			for i, th0 := range thetaGrid {
				th := []float64{th0}
				dCost, stCost, acCost, coldRatio, meanLat, _ := psTrain.DayMetrics(trainRecs, th, tierOrder)
				mvCost := moveTrain[i]
				totCost := dCost + mvCost
				feas, viol := CheckFeasibility(obj, coldRatio, meanLat)
				cands = append(cands, Candidate{
					Alpha:            alpha,
					Thetas:           th,
					Feasible:         feas,
					Violation:        viol,
					TotalCostTrain:   totCost,
					StorageCostTrain: stCost,
					AccessCostTrain:  acCost,
					MoveCostTrain:    mvCost,
					ColdRatioTrain:   coldRatio,
					MeanLatencyTrain: meanLat,
				})
			}
		} else if numTiers == 3 {
			moveTrain := Build2DMoveDiff(trainTrans, thetaGrid, thetaGrid, cm, tierOrder)
			g := len(thetaGrid)
			for i := 0; i < g; i++ {
				for j := 0; j < g; j++ {
					th0 := thetaGrid[i]
					th1 := thetaGrid[j]
					if th0 <= th1 {
						continue // only valid th0 > th1
					}
					th := []float64{th0, th1}
					dCost, stCost, acCost, coldRatio, meanLat, _ := psTrain.DayMetrics(trainRecs, th, tierOrder)
					mvCost := moveTrain[i][j]
					totCost := dCost + mvCost
					feas, viol := CheckFeasibility(obj, coldRatio, meanLat)
					cands = append(cands, Candidate{
						Alpha:            alpha,
						Thetas:           th,
						Feasible:         feas,
						Violation:        viol,
						TotalCostTrain:   totCost,
						StorageCostTrain: stCost,
						AccessCostTrain:  acCost,
						MoveCostTrain:    mvCost,
						ColdRatioTrain:   coldRatio,
						MeanLatencyTrain: meanLat,
					})
				}
			}
		} else {
			// Coordinate descent for T >= 4
			cand := CoordinateDescent(trainRecs, trainTrans, thetaGrid, cm, tierOrder, obj, nil, 4, 10, int64(alpha*100000))
			cand.Alpha = alpha
			cands = append(cands, cand)
		}

		// Sort candidates for this alpha: feasible first, lowest total cost train
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].Feasible != cands[j].Feasible {
				return cands[i].Feasible // feasible first
			}
			if cands[i].Feasible {
				return cands[i].TotalCostTrain < cands[j].TotalCostTrain
			}
			return cands[i].Violation < cands[j].Violation
		})

		if kPerAlpha > 0 && len(cands) > kPerAlpha {
			cands = cands[:kPerAlpha]
		}
		return cands
	}

	for _, a := range alphaQueue {
		cands := evalAlpha(a)
		mu.Lock()
		allCandidates = append(allCandidates, cands...)
		mu.Unlock()
	}

	// Refinement rounds
	for round := 0; round < refineRounds; round++ {
		// Find top alpha candidates
		sort.Slice(allCandidates, func(i, j int) bool {
			if allCandidates[i].Feasible != allCandidates[j].Feasible {
				return allCandidates[i].Feasible
			}
			if allCandidates[i].Feasible {
				return allCandidates[i].TotalCostTrain < allCandidates[j].TotalCostTrain
			}
			return allCandidates[i].Violation < allCandidates[j].Violation
		})

		var newAlphas []float64
		for i := 0; i < refineTop && i < len(allCandidates); i++ {
			bestA := allCandidates[i].Alpha
			// Sample log-spaced around bestA
			for p := 1; p <= refinePoints; p++ {
				factor := math.Pow(1.5, float64(p)/float64(refinePoints))
				candA1 := bestA * factor
				candA2 := bestA / factor
				for _, candA := range []float64{candA1, candA2} {
					if candA > 0.001 && candA < 0.999 && !testedMap[candA] {
						testedMap[candA] = true
						newAlphas = append(newAlphas, candA)
					}
				}
			}
		}

		for _, a := range newAlphas {
			cands := evalAlpha(a)
			allCandidates = append(allCandidates, cands...)
			alphaQueue = append(alphaQueue, a)
		}
	}

	// Evaluate test metrics for all final candidates using testRecs
	psTest := BuildPrefixSums(testRecs, cm, tierOrder)
	numTiers := len(tierOrder)

	var moveTest1D []float64
	var moveTest2D [][]float64
	if numTiers == 2 {
		moveTest1D = Build1DMoveDiff(testTrans, thetaGrid, cm, tierOrder)
	} else if numTiers == 3 {
		moveTest2D = Build2DMoveDiff(testTrans, thetaGrid, thetaGrid, cm, tierOrder)
	}

	for i := range allCandidates {
		c := &allCandidates[i]
		dCost, stCost, acCost, coldRatio, meanLat, _ := psTest.DayMetrics(testRecs, c.Thetas, tierOrder)
		var mvCost float64
		if numTiers == 2 {
			idx := sort.Search(len(thetaGrid), func(k int) bool { return thetaGrid[k] >= c.Thetas[0] })
			if idx < len(moveTest1D) {
				mvCost = moveTest1D[idx]
			}
		} else if numTiers == 3 {
			i0 := sort.Search(len(thetaGrid), func(k int) bool { return thetaGrid[k] >= c.Thetas[0] })
			i1 := sort.Search(len(thetaGrid), func(k int) bool { return thetaGrid[k] >= c.Thetas[1] })
			if i0 < len(thetaGrid) && i1 < len(thetaGrid) {
				mvCost = moveTest2D[i0][i1]
			}
		} else {
			_, _, _, mvCost, _, _, _ = BruteForceMetrics(testRecs, testTrans, c.Thetas, cm, tierOrder)
		}
		c.TotalCostTest = dCost + mvCost
		c.StorageCostTest = stCost
		c.AccessCostTest = acCost
		c.MoveCostTest = mvCost
		c.ColdRatioTest = coldRatio
		c.MeanLatencyTest = meanLat
	}

	// Sort globally to determine top_k and chosen candidate
	sort.Slice(allCandidates, func(i, j int) bool {
		if allCandidates[i].Feasible != allCandidates[j].Feasible {
			return allCandidates[i].Feasible
		}
		if allCandidates[i].Feasible {
			if allCandidates[i].TotalCostTrain != allCandidates[j].TotalCostTrain {
				return allCandidates[i].TotalCostTrain < allCandidates[j].TotalCostTrain
			}
			// Tie-breaking: larger alpha, then larger theta_0 (§9.2)
			if allCandidates[i].Alpha != allCandidates[j].Alpha {
				return allCandidates[i].Alpha > allCandidates[j].Alpha
			}
			return allCandidates[i].Thetas[0] > allCandidates[j].Thetas[0]
		}
		return allCandidates[i].Violation < allCandidates[j].Violation
	})

	hasFeasible := len(allCandidates) > 0 && allCandidates[0].Feasible

	var chosen Candidate
	if len(allCandidates) > 0 {
		chosen = allCandidates[0]
	}

	finalTopK := allCandidates
	if topK > 0 && len(finalTopK) > topK {
		finalTopK = finalTopK[:topK]
	}

	sort.Float64s(alphaQueue)

	return &AlphaSweepResult{
		Alphas:      alphaQueue,
		TopK:        finalTopK,
		Chosen:      chosen,
		HasFeasible: hasFeasible,
	}
}
