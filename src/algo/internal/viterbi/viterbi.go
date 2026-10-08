// Package viterbi computes the theoretical optimal (OPT) cost lower bound via dynamic programming.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §10, docs/PLANS/algo/FIX_v1.md §5.6
// Key Invariant: A6: OPT <= cost of any causal policy on the same trace, window, and cost model.
// Boundary: Offline full-horizon/window lower bound calculation; not an executable online policy.

package viterbi

import (
	"fmt"
	"math"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// DPStep holds the DP costs across all tiers for a single day in traceback mode.
type DPStep struct {
	Day   int64
	Costs []float64 // indexed by tier index
	Prev  []int     // best predecessor tier index
}

// ObjectResult holds optimal cost components and transitions for an object.
type ObjectResult struct {
	TotalCost   float64
	StorageCost float64
	AccessCost  float64
	MoveCost    float64
	Transitions int64
	Path        []int    // populated only by SolveObjectPath
	Steps       []DPStep // populated only by SolveObjectPath
}

// Result holds aggregate OPT metrics across objects in a time window.
type Result struct {
	TotalCost   float64
	StorageCost float64
	AccessCost  float64
	MoveCost    float64
	Transitions int64
}

type dpState struct {
	totalCost   float64
	storageCost float64
	accessCost  float64
	moveCost    float64
	transitions int64
}

// SolveObject runs 2D Viterbi DP for a single object over [windowStart, windowEnd) in summary mode.
// Invariant: A6: OPT <= cost of any causal policy on the same trace, window, and cost model.
func SolveObject(
	obj *aggregate.Object,
	cm *cost.Model,
	tiers []string,
	windowStart, windowEnd int64,
	i0 int,
	free bool,
) ObjectResult {
	actStart := windowStart
	if obj.CreateDay > actStart {
		actStart = obj.CreateDay
	}
	actEnd := windowEnd
	if obj.EndDay < actEnd {
		actEnd = obj.EndDay
	}

	if actStart >= actEnd {
		return ObjectResult{}
	}

	numTiers := len(tiers)
	if i0 < 0 || i0 >= numTiers {
		return ObjectResult{}
	}

	accessMap := make(map[int64]uint32, len(obj.Accesses))
	for _, acc := range obj.Accesses {
		accessMap[acc.Day] = acc.Count
	}

	numDays := int(actEnd - actStart)
	firstDay := actStart
	firstSize := obj.Size
	firstY := accessMap[firstDay]

	curr := make([]dpState, numTiers)
	for t := 0; t < numTiers; t++ {
		tName := tiers[t]
		sc := cm.StorageCost(firstSize, tName)
		ac := cm.AccessCost(firstSize, tName, firstY)
		mc := 0.0
		trans := int64(0)
		if !free && t != i0 {
			initName := tiers[i0]
			mc = cm.MoveCost(firstSize, initName, tName)
			trans = 1
		}
		curr[t] = dpState{
			totalCost:   sc + ac + mc,
			storageCost: sc,
			accessCost:  ac,
			moveCost:    mc,
			transitions: trans,
		}
	}

	for stepIdx := 1; stepIdx < numDays; stepIdx++ {
		d := actStart + int64(stepIdx)
		sz := obj.Size
		y := accessMap[d]

		next := make([]dpState, numTiers)
		for t := 0; t < numTiers; t++ {
			tName := tiers[t]
			sc := cm.StorageCost(sz, tName)
			ac := cm.AccessCost(sz, tName, y)
			dayCost := sc + ac

			bestCost := math.Inf(1)
			bestPrev := 0
			bestMC := 0.0
			bestTrans := int64(0)

			for prevT := 0; prevT < numTiers; prevT++ {
				prevName := tiers[prevT]
				mc := 0.0
				trans := int64(0)
				if prevT != t {
					mc = cm.MoveCost(sz, prevName, tName)
					trans = 1
				}
				candCost := curr[prevT].totalCost + mc + dayCost
				// Tie-break: on equal cost, choose the prev with the smallest index (strict < comparison while iterating upward).
				if candCost < bestCost {
					bestCost = candCost
					bestPrev = prevT
					bestMC = mc
					bestTrans = trans
				}
			}

			next[t] = dpState{
				totalCost:   bestCost,
				storageCost: curr[bestPrev].storageCost + sc,
				accessCost:  curr[bestPrev].accessCost + ac,
				moveCost:    curr[bestPrev].moveCost + bestMC,
				transitions: curr[bestPrev].transitions + bestTrans,
			}
		}
		curr = next
	}

	bestLastT := 0
	minFinalCost := curr[0].totalCost
	for t := 1; t < numTiers; t++ {
		if curr[t].totalCost < minFinalCost {
			minFinalCost = curr[t].totalCost
			bestLastT = t
		}
	}

	return ObjectResult{
		TotalCost:   curr[bestLastT].totalCost,
		StorageCost: curr[bestLastT].storageCost,
		AccessCost:  curr[bestLastT].accessCost,
		MoveCost:    curr[bestLastT].moveCost,
		Transitions: curr[bestLastT].transitions,
	}
}

// SolveObjectPath runs 2D Viterbi DP in traceback mode, returning both summary metrics and the optimal tier sequence.
func SolveObjectPath(
	obj *aggregate.Object,
	cm *cost.Model,
	tiers []string,
	windowStart, windowEnd int64,
	i0 int,
	free bool,
) (ObjectResult, []int) {
	actStart := windowStart
	if obj.CreateDay > actStart {
		actStart = obj.CreateDay
	}
	actEnd := windowEnd
	if obj.EndDay < actEnd {
		actEnd = obj.EndDay
	}

	if actStart >= actEnd {
		return ObjectResult{}, nil
	}

	numTiers := len(tiers)
	if i0 < 0 || i0 >= numTiers {
		return ObjectResult{}, nil
	}

	accessMap := make(map[int64]uint32, len(obj.Accesses))
	for _, acc := range obj.Accesses {
		accessMap[acc.Day] = acc.Count
	}

	numDays := int(actEnd - actStart)
	steps := make([]DPStep, numDays)

	firstDay := actStart
	firstSize := obj.Size
	firstY := accessMap[firstDay]

	steps[0] = DPStep{
		Day:   firstDay,
		Costs: make([]float64, numTiers),
		Prev:  make([]int, numTiers),
	}

	for t := 0; t < numTiers; t++ {
		tName := tiers[t]
		sc := cm.StorageCost(firstSize, tName)
		ac := cm.AccessCost(firstSize, tName, firstY)
		mc := 0.0
		if !free && t != i0 {
			initName := tiers[i0]
			mc = cm.MoveCost(firstSize, initName, tName)
		}
		steps[0].Costs[t] = sc + ac + mc
		steps[0].Prev[t] = i0
	}

	for stepIdx := 1; stepIdx < numDays; stepIdx++ {
		d := actStart + int64(stepIdx)
		sz := obj.Size
		y := accessMap[d]

		steps[stepIdx] = DPStep{
			Day:   d,
			Costs: make([]float64, numTiers),
			Prev:  make([]int, numTiers),
		}

		for t := 0; t < numTiers; t++ {
			tName := tiers[t]
			sc := cm.StorageCost(sz, tName)
			ac := cm.AccessCost(sz, tName, y)
			dayCost := sc + ac

			bestCost := math.Inf(1)
			bestPrev := 0

			for prevT := 0; prevT < numTiers; prevT++ {
				prevName := tiers[prevT]
				mc := 0.0
				if prevT != t {
					mc = cm.MoveCost(sz, prevName, tName)
				}
				candCost := steps[stepIdx-1].Costs[prevT] + mc + dayCost
				if candCost < bestCost {
					bestCost = candCost
					bestPrev = prevT
				}
			}

			steps[stepIdx].Costs[t] = bestCost
			steps[stepIdx].Prev[t] = bestPrev
		}
	}

	bestLastT := 0
	minFinalCost := steps[numDays-1].Costs[0]
	for t := 1; t < numTiers; t++ {
		if steps[numDays-1].Costs[t] < minFinalCost {
			minFinalCost = steps[numDays-1].Costs[t]
			bestLastT = t
		}
	}

	path := make([]int, numDays)
	currT := bestLastT
	for stepIdx := numDays - 1; stepIdx >= 0; stepIdx-- {
		path[stepIdx] = currT
		currT = steps[stepIdx].Prev[currT]
	}

	res := ObjectResult{
		TotalCost: minFinalCost,
		Path:      path,
		Steps:     steps,
	}

	for stepIdx := 0; stepIdx < numDays; stepIdx++ {
		d := actStart + int64(stepIdx)
		sz := obj.Size
		y := accessMap[d]
		t := path[stepIdx]
		tName := tiers[t]

		res.StorageCost += cm.StorageCost(sz, tName)
		res.AccessCost += cm.AccessCost(sz, tName, y)

		if stepIdx == 0 {
			if !free && t != i0 {
				initName := tiers[i0]
				res.MoveCost += cm.MoveCost(sz, initName, tName)
				res.Transitions++
			}
		} else {
			prevT := path[stepIdx-1]
			if prevT != t {
				prevName := tiers[prevT]
				res.MoveCost += cm.MoveCost(sz, prevName, tName)
				res.Transitions++
			}
		}
	}

	return res, path
}

// SolveDataset computes total OPT across all objects in a dataset for a window.
func SolveDataset(
	ds *aggregate.Dataset,
	cm *cost.Model,
	tiers []string,
	windowStart, windowEnd int64,
	i0 int,
) Result {
	var total Result

	for _, obj := range ds.Objects {
		// Invariant: A6: free initial tier exactly when the object was alive before the window start.
		free := (obj.CreateDay < windowStart)
		res := SolveObject(obj, cm, tiers, windowStart, windowEnd, i0, free)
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
	tiers []string,
	i0 int,
	initialTierName string,
	windows config.Windows,
	outPath string,
) (*artifact.OPTData, error) {
	if ds.Config.MaxObjectDays > 0 {
		for _, obj := range ds.Objects {
			if (obj.EndDay - obj.CreateDay) > ds.Config.MaxObjectDays {
				return nil, fmt.Errorf("object %s lifespan %d days exceeds max_object_days %d",
					obj.ID, obj.EndDay-obj.CreateDay, ds.Config.MaxObjectDays)
			}
		}
	}

	trainOpt := SolveDataset(ds, cm, tiers, windows.TrainStart, windows.Split, i0)
	testOpt := SolveDataset(ds, cm, tiers, windows.Split, windows.End, i0)
	fullOpt := SolveDataset(ds, cm, tiers, windows.TrainStart, windows.End, i0)

	summary := &artifact.OPTData{
		Schema:      artifact.SchemaOptV2,
		Tiers:       tiers,
		InitialTier: initialTierName,
		Windows: artifact.OPTWindows{
			TrainStart: windows.TrainStart,
			Split:      windows.Split,
			End:        windows.End,
		},
		Train: artifact.OPTMetric{
			Total:       trainOpt.TotalCost,
			Storage:     trainOpt.StorageCost,
			Access:      trainOpt.AccessCost,
			Move:        trainOpt.MoveCost,
			Transitions: trainOpt.Transitions,
		},
		Test: artifact.OPTMetric{
			Total:       testOpt.TotalCost,
			Storage:     testOpt.StorageCost,
			Access:      testOpt.AccessCost,
			Move:        testOpt.MoveCost,
			Transitions: testOpt.Transitions,
		},
		Full: artifact.OPTMetric{
			Total:       fullOpt.TotalCost,
			Storage:     fullOpt.StorageCost,
			Access:      fullOpt.AccessCost,
			Move:        fullOpt.MoveCost,
			Transitions: fullOpt.Transitions,
		},
	}

	if outPath != "" {
		if err := artifact.WriteJSON(outPath, summary); err != nil {
			return nil, fmt.Errorf("write opt summary: %w", err)
		}
	}

	return summary, nil
}
