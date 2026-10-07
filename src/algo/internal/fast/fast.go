// Package fast implements Layer A fast threshold filtering via sort, prefix sums, and difference arrays.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11
// Key Invariant: A1: Pure EWMA and tier dispatch via agentsnap; A5: Fast cost equals brute-force cost.
// Boundary: In-memory candidate search filter; outputs candidate shortlist and chart datasets.

package fast

import (
	"math"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// Record represents a single day evaluation for an object in Layer A.
type Record struct {
	Score     float64
	Count     uint32
	SizeBytes int64
	ObjIndex  int32
	Day       int64
}

// TransitionRecord captures the score pair across adjacent active days for move cost calculation.
type TransitionRecord struct {
	FromTierIdx int // >= 0 if from fixed initial tier, -1 if score-derived
	ScorePrev   float64
	ScoreCur    float64
	SizeBytes   int64
	ObjIndex    int32
	Day         int64
}

// PrefixSums holds Kahan prefix sums for day costs and constraint metrics.
type PrefixSums struct {
	DayCost   [][]float64 // [tier][i]
	Storage   [][]float64 // [tier][i]
	Access    [][]float64 // [tier][i]
	Count     []float64   // [i]
	Latency   [][]float64 // [tier][i]
	CountSum  float64
	RecordLen int
}

// ReplayObjectAlpha replays daily discrete EWMA for a single object at a fixed alpha.
// Invariant: A1: Every EWMA update calls agentsnap/ewma.Update.
func ReplayObjectAlpha(
	obj *aggregate.Object,
	alpha float64,
	startDay, warmupDays, splitDay, endDay int64,
	minObjectSizeBytes int64,
) (trainRecs []Record, testRecs []Record, trainTrans []TransitionRecord, testTrans []TransitionRecord) {
	trainStart := startDay + warmupDays
	trainEnd := splitDay
	testStart := splitDay
	testEnd := endDay

	accessMap := make(map[int64]uint32)
	for _, a := range obj.Accesses {
		accessMap[a.Day] = a.Count
	}

	// Layer A: objects created with size < minObjectSizeBytes remain in initial tier (cost constant)
	isTooSmall := obj.InitialSize < minObjectSizeBytes

	// C = obj.CreateDay
	c := obj.CreateDay
	end := obj.EndDay
	if end > endDay {
		end = endDay
	}

	yC := accessMap[c]
	// S_c = ewma.Update(0, yC, 1, alpha)
	sCurr, err := ewma.Update(0, int64(yC), 1, alpha)
	if err != nil {
		sCurr = 0
	}

	for d := c + 1; d < end; d++ {
		sPrev := sCurr
		sz := obj.SizeAt(d)
		y := accessMap[d]

		// S_d = ewma.Update(S_{d-1}, Y_d, 1, alpha)
		sNext, err := ewma.Update(sPrev, int64(y), 1, alpha)
		if err != nil {
			sNext = sPrev
		}
		sCurr = sNext

		if isTooSmall {
			// Objects too small always stay in tier 0; no score records needed for threshold sweep
			continue
		}

		inTrain := (d >= trainStart && d < trainEnd)
		inTest := (d >= testStart && d < testEnd)

		if inTrain {
			trainRecs = append(trainRecs, Record{
				Score:     sPrev,
				Count:     y,
				SizeBytes: sz,
				ObjIndex:  obj.Index,
				Day:       d,
			})
		} else if inTest {
			testRecs = append(testRecs, Record{
				Score:     sPrev,
				Count:     y,
				SizeBytes: sz,
				ObjIndex:  obj.Index,
				Day:       d,
			})
		}

		// Transition recording
		// Day c+1 is the transition from initial tier (tier 0)
		if d == c+1 {
			tr := TransitionRecord{
				FromTierIdx: 0,
				ScorePrev:   sPrev, // initial score
				ScoreCur:    sPrev,
				SizeBytes:   sz,
				ObjIndex:    obj.Index,
				Day:         d,
			}
			if inTrain {
				trainTrans = append(trainTrans, tr)
			} else if inTest {
				testTrans = append(testTrans, tr)
			}
		} else {
			// d > c+1: transition between s(d-2) and s(d-1)
			tr := TransitionRecord{
				FromTierIdx: -1,
				ScorePrev:   objScoreAt(obj, d-2, alpha, accessMap),
				ScoreCur:    sPrev,
				SizeBytes:   sz,
				ObjIndex:    obj.Index,
				Day:         d,
			}
			if inTrain {
				trainTrans = append(trainTrans, tr)
			} else if inTest {
				testTrans = append(testTrans, tr)
			}
		}
	}

	return trainRecs, testRecs, trainTrans, testTrans
}

func objScoreAt(obj *aggregate.Object, day int64, alpha float64, accessMap map[int64]uint32) float64 {
	c := obj.CreateDay
	if day < c {
		return 0
	}
	s := 0.0
	yC := accessMap[c]
	s, _ = ewma.Update(0, int64(yC), 1, alpha)
	for d := c + 1; d <= day; d++ {
		y := accessMap[d]
		s, _ = ewma.Update(s, int64(y), 1, alpha)
	}
	return s
}

// BuildPrefixSums constructs Kahan prefix sums over sorted records.
func BuildPrefixSums(records []Record, cm *cost.Model, tierOrder []string) PrefixSums {
	n := len(records)
	numTiers := len(tierOrder)

	ps := PrefixSums{
		DayCost:   make([][]float64, numTiers),
		Storage:   make([][]float64, numTiers),
		Access:    make([][]float64, numTiers),
		Count:     make([]float64, n+1),
		Latency:   make([][]float64, numTiers),
		RecordLen: n,
	}

	for t := 0; t < numTiers; t++ {
		ps.DayCost[t] = make([]float64, n+1)
		ps.Storage[t] = make([]float64, n+1)
		ps.Access[t] = make([]float64, n+1)
		ps.Latency[t] = make([]float64, n+1)
	}

	var countSum float64
	for i, r := range records {
		countSum += float64(r.Count)
		ps.Count[i+1] = countSum

		for t := 0; t < numTiers; t++ {
			tName := tierOrder[t]
			stCost := cm.StorageCost(r.SizeBytes, tName)
			acCost := cm.AccessCost(r.SizeBytes, tName, r.Count)
			dCost := stCost + acCost
			lat := float64(r.Count) * float64(cm.Tiers[tName].LatencyMs)

			ps.DayCost[t][i+1] = ps.DayCost[t][i] + dCost
			ps.Storage[t][i+1] = ps.Storage[t][i] + stCost
			ps.Access[t][i+1] = ps.Access[t][i] + acCost
			ps.Latency[t][i+1] = ps.Latency[t][i] + lat
		}
	}
	ps.CountSum = countSum
	return ps
}

// LowerBoundIndex finds the first record index with Score >= theta.
// Invariant: Matches policy.Policy.Desired semantics where score >= min_score belongs to hotter tier.
func LowerBoundIndex(records []Record, theta float64) int {
	return sort.Search(len(records), func(i int) bool {
		return records[i].Score >= theta
	})
}

// DayMetrics evaluates storage, access, dayCost, and constraints for a theta vector.
func (ps *PrefixSums) DayMetrics(records []Record, thetas []float64, tierOrder []string) (dayCost, stCost, acCost float64, coldRatio, meanLatency float64, tierFrac []float64) {
	numTiers := len(tierOrder)
	tierFrac = make([]float64, numTiers)

	// Tier 0 receives [idx(theta_0), n)
	// Tier j receives [idx(theta_j), idx(theta_{j-1}))
	// Tier T-1 receives [0, idx(theta_{T-2}))
	indices := make([]int, numTiers+1)
	indices[0] = ps.RecordLen // upper bound for tier 0
	indices[numTiers] = 0     // lower bound for tier T-1

	for j := 0; j < numTiers-1; j++ {
		indices[j+1] = LowerBoundIndex(records, thetas[j])
	}

	var totalLatency float64
	var coldAccessCount float64

	for t := 0; t < numTiers; t++ {
		hi := indices[t]
		lo := indices[t+1]
		if hi > lo {
			dayCost += ps.DayCost[t][hi] - ps.DayCost[t][lo]
			stCost += ps.Storage[t][hi] - ps.Storage[t][lo]
			acCost += ps.Access[t][hi] - ps.Access[t][lo]
			totalLatency += ps.Latency[t][hi] - ps.Latency[t][lo]
			tierFrac[t] = float64(hi-lo) / float64(ps.RecordLen)

			if t >= 1 {
				coldAccessCount += ps.Count[hi] - ps.Count[lo]
			}
		}
	}

	if ps.CountSum > 0 {
		coldRatio = coldAccessCount / ps.CountSum
		meanLatency = totalLatency / ps.CountSum
	}

	return
}

// MakePolicy constructs an agentsnap policy.Policy for the given tier order and thetas.
func MakePolicy(tierOrder []string, thetas []float64) *policy.Policy {
	tiers := make([]policy.Tier, len(tierOrder))
	for i, name := range tierOrder {
		var minScore float64
		if i < len(thetas) {
			minScore = thetas[i]
		}
		tiers[i] = policy.Tier{
			StorageClass: name,
			MinScore:     minScore,
		}
	}
	return &policy.Policy{Tiers: tiers}
}

// TierForScore returns the tier index for score s and the given theta vector.
// Invariant: A1: Every tier classification calls agentsnap/policy.Policy.Desired.
func TierForScore(s float64, thetas []float64, numTiers int) int {
	for j := 0; j < numTiers-1; j++ {
		if s >= thetas[j] {
			return j
		}
	}
	return numTiers - 1
}

// Build1DMoveDiff builds 1D difference array for move costs when T = 2.
func Build1DMoveDiff(trans []TransitionRecord, gridTheta []float64, cm *cost.Model, tierOrder []string) []float64 {
	g := len(gridTheta)
	diff := make([]float64, g+1)

	for _, tr := range trans {
		if tr.FromTierIdx >= 0 {
			// Initial transition: from tier 0 to tier(sCur)
			s := tr.ScoreCur
			// If theta <= s: cur is tier 0 (move 0->0, no cost)
			// If theta > s: cur is tier 1 (move 0->1)
			mv := cm.MoveCost(tr.SizeBytes, tierOrder[0], tierOrder[1])
			idx := sort.Search(g, func(i int) bool { return gridTheta[i] > s })
			if idx < g {
				diff[idx] += mv
			}
			continue
		}

		sLo := math.Min(tr.ScorePrev, tr.ScoreCur)
		sHi := math.Max(tr.ScorePrev, tr.ScoreCur)

		if sLo >= sHi {
			continue
		}

		// Move occurs iff sLo < theta <= sHi
		fromTier := 0
		toTier := 1
		if tr.ScorePrev < tr.ScoreCur {
			fromTier = 1
			toTier = 0
		}
		mv := cm.MoveCost(tr.SizeBytes, tierOrder[fromTier], tierOrder[toTier])

		// Interval in grid: gridTheta[i] in (sLo, sHi]
		// start: first i with gridTheta[i] > sLo
		startIdx := sort.Search(g, func(i int) bool { return gridTheta[i] > sLo })
		// end: first i with gridTheta[i] > sHi
		endIdx := sort.Search(g, func(i int) bool { return gridTheta[i] > sHi })

		if startIdx < endIdx {
			diff[startIdx] += mv
			diff[endIdx] -= mv
		}
	}

	// 1D prefix sum
	moveCosts := make([]float64, g)
	curr := 0.0
	for i := 0; i < g; i++ {
		curr += diff[i]
		moveCosts[i] = curr
	}
	return moveCosts
}

// Build2DMoveDiff builds 2D difference array for move costs when T = 3.
func Build2DMoveDiff(trans []TransitionRecord, grid0, grid1 []float64, cm *cost.Model, tierOrder []string) [][]float64 {
	g0 := len(grid0)
	g1 := len(grid1)

	diff := make([][]float64, g0+1)
	for i := range diff {
		diff[i] = make([]float64, g1+1)
	}

	addRect := func(iLo, iHi, jLo, jHi int, val float64) {
		if val == 0 || iLo >= iHi || jLo >= jHi {
			return
		}
		diff[iLo][jLo] += val
		diff[iLo][jHi] -= val
		diff[iHi][jLo] -= val
		diff[iHi][jHi] += val
	}

	for _, tr := range trans {
		if tr.FromTierIdx >= 0 {
			// Initial transition from tier 0:
			s := tr.ScoreCur
			// Axis 0 split by s:
			// theta_0 <= s -> tier 0
			// theta_0 > s:
			//   theta_1 <= s -> tier 1
			//   theta_1 > s  -> tier 2
			idx0 := sort.Search(g0, func(i int) bool { return grid0[i] > s })
			idx1 := sort.Search(g1, func(j int) bool { return grid1[j] > s })

			// Region [idx0..g0) x [0..idx1): dest is tier 1 (move 0->1)
			mv01 := cm.MoveCost(tr.SizeBytes, tierOrder[0], tierOrder[1])
			addRect(idx0, g0, 0, idx1, mv01)

			// Region [idx0..g0) x [idx1..g1): dest is tier 2 (move 0->2)
			mv02 := cm.MoveCost(tr.SizeBytes, tierOrder[0], tierOrder[2])
			addRect(idx0, g0, idx1, g1, mv02)
			continue
		}

		sLo := math.Min(tr.ScorePrev, tr.ScoreCur)
		sHi := math.Max(tr.ScorePrev, tr.ScoreCur)

		if sLo >= sHi {
			continue
		}

		// 3 intervals on axis 0: [0, iLo), [iLo, iHi), [iHi, g0)
		iLo := sort.Search(g0, func(i int) bool { return grid0[i] > sLo })
		iHi := sort.Search(g0, func(i int) bool { return grid0[i] > sHi })

		// 3 intervals on axis 1: [0, jLo), [jLo, jHi), [jHi, g1)
		jLo := sort.Search(g1, func(j int) bool { return grid1[j] > sLo })
		jHi := sort.Search(g1, func(j int) bool { return grid1[j] > sHi })

		// 9 combinations of (reg0, reg1)
		iRanges := [][2]int{{0, iLo}, {iLo, iHi}, {iHi, g0}}
		jRanges := [][2]int{{0, jLo}, {jLo, jHi}, {jHi, g1}}

		sampleThetas := func(ri, rj int) (th0, th1 float64) {
			switch ri {
			case 0:
				th0 = sLo / 2.0
			case 1:
				th0 = (sLo + sHi) / 2.0
			case 2:
				th0 = sHi + 1.0
			}
			switch rj {
			case 0:
				th1 = sLo / 2.0
			case 1:
				th1 = (sLo + sHi) / 2.0
			case 2:
				th1 = sHi + 1.0
			}
			return
		}

		for ri := 0; ri < 3; ri++ {
			r0 := iRanges[ri]
			if r0[0] >= r0[1] {
				continue
			}
			for rj := 0; rj < 3; rj++ {
				r1 := jRanges[rj]
				if r1[0] >= r1[1] {
					continue
				}

				th0, th1 := sampleThetas(ri, rj)
				thetas := []float64{th0, th1}

				tPrev := TierForScore(tr.ScorePrev, thetas, 3)
				tCur := TierForScore(tr.ScoreCur, thetas, 3)

				if tPrev != tCur {
					mv := cm.MoveCost(tr.SizeBytes, tierOrder[tPrev], tierOrder[tCur])
					addRect(r0[0], r0[1], r1[0], r1[1], mv)
				}
			}
		}
	}

	// 2D prefix sum
	moveCosts := make([][]float64, g0)
	for i := range moveCosts {
		moveCosts[i] = make([]float64, g1)
	}

	// 1. Prefix sum along columns
	for i := 0; i < g0; i++ {
		for j := 1; j < g1; j++ {
			diff[i][j] += diff[i][j-1]
		}
	}
	// 2. Prefix sum along rows
	for j := 0; j < g1; j++ {
		for i := 1; i < g0; i++ {
			diff[i][j] += diff[i-1][j]
		}
	}

	for i := 0; i < g0; i++ {
		for j := 0; j < g1; j++ {
			moveCosts[i][j] = diff[i][j]
		}
	}

	return moveCosts
}

// BruteForceMetrics evaluates exact day cost and move cost for a theta vector without fast approximations.
// Invariant: A5: Fast cost equals brute force cost.
func BruteForceMetrics(
	records []Record,
	trans []TransitionRecord,
	thetas []float64,
	cm *cost.Model,
	tierOrder []string,
) (totalCost, stCost, acCost, mvCost float64, coldRatio, meanLat float64, moves int64) {
	numTiers := len(tierOrder)

	var totalLatency float64
	var totalAccesses float64
	var coldAccesses float64

	for _, r := range records {
		t := TierForScore(r.Score, thetas, numTiers)
		tName := tierOrder[t]

		s := cm.StorageCost(r.SizeBytes, tName)
		a := cm.AccessCost(r.SizeBytes, tName, r.Count)
		stCost += s
		acCost += a

		totalAccesses += float64(r.Count)
		totalLatency += float64(r.Count) * float64(cm.Tiers[tName].LatencyMs)
		if t >= 1 {
			coldAccesses += float64(r.Count)
		}
	}

	for _, tr := range trans {
		tCur := TierForScore(tr.ScoreCur, thetas, numTiers)
		var tPrev int
		if tr.FromTierIdx >= 0 {
			tPrev = tr.FromTierIdx
		} else {
			tPrev = TierForScore(tr.ScorePrev, thetas, numTiers)
		}

		if tPrev != tCur {
			mvCost += cm.MoveCost(tr.SizeBytes, tierOrder[tPrev], tierOrder[tCur])
			moves++
		}
	}

	totalCost = stCost + acCost + mvCost
	if totalAccesses > 0 {
		coldRatio = coldAccesses / totalAccesses
		meanLat = totalLatency / totalAccesses
	}

	return
}
