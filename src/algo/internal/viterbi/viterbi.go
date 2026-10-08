// Package viterbi computes the theoretical optimal (OPT) cost lower bound via dynamic programming.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §10
// Key Invariant: A6: OPT <= cost of any causal policy on the same trace, window, and cost model.
// Boundary: Offline full-horizon/window lower bound calculation; not an executable online policy.

package viterbi

import (
	"encoding/json"
	"fmt"
	"math"
	"os"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// DPStep holds the DP costs across all tiers for a single day.
type DPStep struct {
	Day   int64
	Costs []float64 // indexed by tier index
	Prev  []int     // best predecessor tier index
}

// ObjectResult holds the optimal path and cost components for an object.
type ObjectResult struct {
	TotalCost   float64
	StorageCost float64
	AccessCost  float64
	MoveCost    float64
	Transitions int64
	Path        []int // tier index for each active day
	Steps       []DPStep
}

// Result holds aggregate OPT metrics across objects in a time window.
type Result struct {
	TotalCost   float64 `json:"total_cost"`
	StorageCost float64 `json:"storage_cost"`
	AccessCost  float64 `json:"access_cost"`
	MoveCost    float64 `json:"move_cost"`
	Transitions int64   `json:"transitions"`
}

// FullSummary matches opt.json output format.
type FullSummary struct {
	Train Result `json:"train"`
	Test  Result `json:"test"`
	Full  Result `json:"full"`
}

// SolveObject runs 2D Viterbi DP for a single object over [windowStart, windowEnd).
// Invariant: A6: OPT <= cost of any causal policy on the same trace, window, and cost model.
func SolveObject(
	obj *aggregate.Object,
	cm *cost.Model,
	tierOrder []string,
	windowStart, windowEnd int64,
	initialTier string,
	freeInitial bool,
) *ObjectResult {
	// Active day interval for this object within window
	actStart := windowStart
	if obj.CreateDay > actStart {
		actStart = obj.CreateDay
	}
	actEnd := windowEnd
	if obj.EndDay < actEnd {
		actEnd = obj.EndDay
	}

	if actStart >= actEnd {
		// Object not active in this window
		return &ObjectResult{}
	}

	numTiers := len(tierOrder)
	tierMap := make(map[string]int)
	for i, t := range tierOrder {
		tierMap[t] = i
	}

	// Map accesses for O(1) daily count lookup
	accessMap := make(map[int64]uint32)
	for _, acc := range obj.Accesses {
		accessMap[acc.Day] = acc.Count
	}

	numDays := int(actEnd - actStart)
	steps := make([]DPStep, numDays)

	// Step 0: Day actStart
	firstDay := actStart
	firstSize := obj.SizeAt(firstDay)
	firstY := accessMap[firstDay]

	initTierIdx := tierMap[initialTier]
	steps[0] = DPStep{
		Day:   firstDay,
		Costs: make([]float64, numTiers),
		Prev:  make([]int, numTiers),
	}

	for t := 0; t < numTiers; t++ {
		tName := tierOrder[t]
		dCost := cm.DayCost(firstSize, tName, firstY)

		mvCost := 0.0
		if !freeInitial {
			initName := tierOrder[initTierIdx]
			mvCost = cm.MoveCost(firstSize, initName, tName)
		}
		steps[0].Costs[t] = dCost + mvCost
		steps[0].Prev[t] = initTierIdx
	}

	// Steps 1 .. numDays-1
	for stepIdx := 1; stepIdx < numDays; stepIdx++ {
		d := actStart + int64(stepIdx)
		sz := obj.SizeAt(d)
		y := accessMap[d]

		steps[stepIdx] = DPStep{
			Day:   d,
			Costs: make([]float64, numTiers),
			Prev:  make([]int, numTiers),
		}

		for t := 0; t < numTiers; t++ {
			tName := tierOrder[t]
			dCost := cm.DayCost(sz, tName, y)

			bestCost := math.Inf(1)
			bestPrev := -1

			for prevT := 0; prevT < numTiers; prevT++ {
				prevName := tierOrder[prevT]
				mv := cm.MoveCost(sz, prevName, tName)
				candidate := steps[stepIdx-1].Costs[prevT] + mv + dCost

				if candidate < bestCost {
					bestCost = candidate
					bestPrev = prevT
				}
			}

			steps[stepIdx].Costs[t] = bestCost
			steps[stepIdx].Prev[t] = bestPrev
		}
	}

	// Traceback
	lastStep := steps[numDays-1]
	bestLastT := 0
	minFinalCost := lastStep.Costs[0]
	for t := 1; t < numTiers; t++ {
		if lastStep.Costs[t] < minFinalCost {
			minFinalCost = lastStep.Costs[t]
			bestLastT = t
		}
	}

	path := make([]int, numDays)
	currT := bestLastT
	for stepIdx := numDays - 1; stepIdx >= 0; stepIdx-- {
		path[stepIdx] = currT
		currT = steps[stepIdx].Prev[currT]
	}

	// Compute detailed cost components along optimal path
	res := &ObjectResult{
		TotalCost: minFinalCost,
		Path:      path,
		Steps:     steps,
	}

	for stepIdx := 0; stepIdx < numDays; stepIdx++ {
		d := actStart + int64(stepIdx)
		sz := obj.SizeAt(d)
		y := accessMap[d]
		t := path[stepIdx]
		tName := tierOrder[t]

		res.StorageCost += cm.StorageCost(sz, tName)
		res.AccessCost += cm.AccessCost(sz, tName, y)

		if stepIdx == 0 {
			if !freeInitial {
				initName := tierOrder[initTierIdx]
				if tName != initName {
					res.MoveCost += cm.MoveCost(sz, initName, tName)
					res.Transitions++
				}
			}
		} else {
			prevT := path[stepIdx-1]
			if prevT != t {
				prevName := tierOrder[prevT]
				res.MoveCost += cm.MoveCost(sz, prevName, tName)
				res.Transitions++
			}
		}
	}

	return res
}

// SolveDataset computes total OPT across all objects in a dataset for a window.
func SolveDataset(
	ds *aggregate.Dataset,
	cm *cost.Model,
	tierOrder []string,
	windowStart, windowEnd int64,
	initialTier string,
	freeInitial bool,
) Result {
	var total Result

	for _, obj := range ds.Objects {
		isFree := freeInitial
		if !freeInitial && obj.CreateDay >= windowStart {
			// Object created during or after window start begins at initialTier
			isFree = false
		} else if freeInitial && obj.CreateDay >= windowStart {
			// If window starts before creation, creation step transitions from initialTier
			isFree = false
		}

		res := SolveObject(obj, cm, tierOrder, windowStart, windowEnd, initialTier, isFree)
		total.TotalCost += res.TotalCost
		total.StorageCost += res.StorageCost
		total.AccessCost += res.AccessCost
		total.MoveCost += res.MoveCost
		total.Transitions += res.Transitions
	}

	return total
}

// ComputeSummary computes train, test, and full OPT results and saves opt.json.
func ComputeSummary(
	ds *aggregate.Dataset,
	cm *cost.Model,
	tierOrder []string,
	initialTier string,
	startDay, warmupDays, splitDay, endDay int64,
	outPath string,
) (*FullSummary, error) {
	trainStart := startDay + warmupDays
	trainEnd := splitDay
	testStart := splitDay
	testEnd := endDay

	trainOpt := SolveDataset(ds, cm, tierOrder, trainStart, trainEnd, initialTier, false)
	testOpt := SolveDataset(ds, cm, tierOrder, testStart, testEnd, initialTier, true)
	fullOpt := SolveDataset(ds, cm, tierOrder, trainStart, testEnd, initialTier, false)

	summary := &FullSummary{
		Train: trainOpt,
		Test:  testOpt,
		Full:  fullOpt,
	}

	if outPath != "" {
		data, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("marshal opt summary: %w", err)
		}
		if err := os.WriteFile(outPath, data, 0644); err != nil {
			return nil, fmt.Errorf("write %s: %w", outPath, err)
		}
	}

	return summary, nil
}
