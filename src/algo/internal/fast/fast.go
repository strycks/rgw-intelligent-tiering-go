// SPDX-License-Identifier: LGPL-2.1-or-later

// Package fast implements Layer A fast threshold filtering via sort, prefix sums, and difference arrays.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11, docs/PLANS/algo/FIX_v1.md §6, docs/PLANS/algo/FIX_v2.md §7.1, docs/PLANS/algo/FIX_v3.md §5
// Key Invariant: A1 (FIX_v1 §6.6): fast table evaluates via tierOfBucket on integer indices; exact evaluation delegates to policy.Desired.
// Boundary: In-memory candidate search filter; outputs candidate shortlist and chart datasets.

package fast

import (
	"fmt"
	"math"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// Record represents a single day evaluation for an object in Layer A (preserved for compatibility).
type Record struct {
	Score     float64
	Count     uint32
	SizeBytes int64
	ObjIndex  int32
	Day       int64
}

// TransitionRecord captures the score pair across adjacent active days for move cost calculation.
type TransitionRecord struct {
	FromTierIdx int
	ScorePrev   float64
	ScoreCur    float64
	SizeBytes   int64
	ObjIndex    int32
	Day         int64
}

// Neumaier implements compensated floating point summation.
type Neumaier struct {
	sum float64
	c   float64
}

func (n *Neumaier) Add(val float64) {
	t := n.sum + val
	if math.Abs(n.sum) >= math.Abs(val) {
		n.c += (n.sum - t) + val
	} else {
		n.c += (val - t) + n.sum
	}
	n.sum = t
}

func (n *Neumaier) Value() float64 {
	return n.sum + n.c
}

// ConstContrib holds constant cost and access contributions independent of theta.
type ConstContrib struct {
	Storage float64
	Access  float64
	Latency float64
	Y       float64
	YFrom   []float64 // length T: YFrom[j] for j <= i0 accumulates Y
}

// TransitionPair represents a pair of consecutive bucket states for transition move costs.
type TransitionPair struct {
	BPrev     int
	BCur      int
	IsInitial bool
	SizeBytes int64
}

// WindowTable holds precomputed bucket tables and difference arrays for one time window.
type WindowTable struct {
	Const         ConstContrib
	StoragePrefix [][]float64 // [T][G+2]
	AccessPrefix  [][]float64 // [T][G+2]
	LatPrefix     [][]float64 // [T][G+2]
	YPrefix       []float64   // [G+2]
	NPrefix       []int64     // [G+2]
	D1D           []float64   // [G+1] for T = 2, prefix summed
	D2D           [][]float64 // [G+1][G+1] for T = 3, 2D prefix summed
	Pairs         []TransitionPair
	// NPairs counts initial pairs and regular pairs with b_prev != b_cur (FIX_v3 D2); for T >= 4 it equals len(Pairs).
	NPairs int64
}

// AlphaTables holds the train and test tables for a specific (alpha, m) pair.
type AlphaTables struct {
	Train AlphaWindowTable
	Test  AlphaWindowTable
	Alpha float64
	M     int64
	Grid  []float64
	Tiers []string
	I0    int
}

// AlphaWindowTable wraps WindowTable with grid and tier metadata.
type AlphaWindowTable struct {
	WindowTable
	G     int
	Tiers []string
	I0    int
}

// BucketOf finds the bucket index for a given score in [0, G].
// Invariant: s >= g[k] <=> BucketOf(s, g) > k; score 0 is always at bucket 0.
func BucketOf(s float64, grid []float64) int {
	return sort.Search(len(grid), func(k int) bool { return grid[k] > s })
}

// TierOfBucket maps a bucket index and theta indices k to the corresponding tier index.
// k has length T-1 where k[0] > k[1] > ... > k[T-2].
func TierOfBucket(b int, k []int) int {
	for j := 0; j < len(k); j++ {
		if b > k[j] {
			return j
		}
	}
	return len(k)
}

// FormatCandidateID formats candidate parameters into a canonical string ID per §6.8 and FIX_v2 §7.1.
func FormatCandidateID(alpha float64, theta []float64, m int64) string {
	return artifact.FormatCandidateID(alpha, theta, m)
}

// Better determines whether candidate a is preferred over candidate b per §6.8;
// ties on train cost prefer the more conservative candidate: smaller alpha, then lexicographically smaller theta, then smaller min object size.
func Better(a, b artifact.CandidateA) bool {
	if a.Feasible != b.Feasible {
		return a.Feasible
	}
	if a.Feasible {
		if a.Train.Total != b.Train.Total {
			return a.Train.Total < b.Train.Total
		}
	} else {
		if a.Violation != b.Violation {
			return a.Violation < b.Violation
		}
		if a.Train.Total != b.Train.Total {
			return a.Train.Total < b.Train.Total
		}
	}
	if a.Alpha != b.Alpha {
		return a.Alpha < b.Alpha
	}
	for i := 0; i < len(a.Theta) && i < len(b.Theta); i++ {
		if a.Theta[i] != b.Theta[i] {
			return a.Theta[i] < b.Theta[i]
		}
	}
	return a.MinObjectSizeBytes < b.MinObjectSizeBytes
}

// CheckFeasibility evaluates objective constraints on candidate metrics per §6.5.
func CheckFeasibility(obj config.ResolvedObjective, metrics artifact.WindowMetrics) (bool, float64) {
	feasible := true
	violation := 0.0
	for _, c := range obj.Constraints {
		v := 0.0
		if c.Metric == "cold_access_ratio" {
			idx := c.TierFromIdx - 1
			if idx >= 0 && idx < len(metrics.ColdAccessRatio) {
				v = metrics.ColdAccessRatio[idx]
			}
		} else if c.Metric == "mean_latency_ms" {
			v = metrics.MeanLatencyMs
		}
		if v > c.Max {
			feasible = false
			violation += (v / c.Max) - 1.0
		}
	}
	return feasible, violation
}

// BuildAlphaTables constructs bucket tables and difference arrays for (alpha, m) per §6.2-§6.4.
func BuildAlphaTables(
	ds *aggregate.Dataset,
	cm *cost.Model,
	tiers []string,
	i0 int,
	alpha float64,
	grid []float64,
	m int64,
	w config.Windows,
	maxRecords int64,
) (*AlphaTables, error) {
	G := len(grid)
	numTiers := len(tiers)

	// Pre-check max_records bound across all windows
	if maxRecords > 0 {
		var totalItems int64
		for _, obj := range ds.Objects {
			if obj.Size >= m {
				c := obj.CreateDay
				e := obj.EndDay

				// Train window
				tStart := maxInt64(c, w.TrainStart)
				tEnd := minInt64(e, w.Split)
				if tStart < tEnd {
					for d := tStart; d < tEnd; d++ {
						if d > c {
							totalItems++ // record
						}
						if d >= c+1 {
							totalItems++ // pair
						}
					}
				}

				// Test window
				teStart := maxInt64(c, w.Split)
				teEnd := minInt64(e, w.End)
				if teStart < teEnd {
					for d := teStart; d < teEnd; d++ {
						if d > c {
							totalItems++ // record
						}
						if d >= c+1 {
							totalItems++ // pair
						}
					}
				}
			}
		}
		if totalItems > maxRecords {
			return nil, fmt.Errorf("max_records exceeded (alpha=%g): count %d > limit %d", alpha, totalItems, maxRecords)
		}
	}

	trainBuilder := newTableBuilder(G, numTiers)
	testBuilder := newTableBuilder(G, numTiers)

	for _, obj := range ds.Objects {
		c := obj.CreateDay
		e := obj.EndDay
		z := obj.Size
		isSmall := z < m

		accessMap := make(map[int64]uint32, len(obj.Accesses))
		for _, a := range obj.Accesses {
			accessMap[a.Day] = a.Count
		}

		yC := accessMap[c]
		sCurr, err := ewma.Update(0, int64(yC), 1, alpha)
		if err != nil {
			return nil, fmt.Errorf("ewma update obj %s day %d: %w", obj.ID, c, err)
		}

		// Constant contribution on day c
		if c >= w.TrainStart && c < w.Split {
			trainBuilder.addConst(cm, tiers, i0, z, yC)
		} else if c >= w.Split && c < w.End {
			testBuilder.addConst(cm, tiers, i0, z, yC)
		}

		sPrev := sCurr
		sPrevPrev := 0.0

		for d := c + 1; d < e; d++ {
			yD := accessMap[d]
			sNext, err := ewma.Update(sPrev, int64(yD), 1, alpha)
			if err != nil {
				return nil, fmt.Errorf("ewma update obj %s day %d: %w", obj.ID, d, err)
			}
			sCurr = sNext

			var bld *tableBuilder
			if d >= w.TrainStart && d < w.Split {
				bld = trainBuilder
			} else if d >= w.Split && d < w.End {
				bld = testBuilder
			}

			if bld != nil {
				if isSmall {
					bld.addConst(cm, tiers, i0, z, yD)
				} else {
					// Record
					b := BucketOf(sPrev, grid)
					bld.addRecord(cm, tiers, z, yD, b)

					// Transition pair
					if d == c+1 {
						bld.addInitialPair(cm, tiers, i0, b, z, G)
					} else {
						bPrev := BucketOf(sPrevPrev, grid)
						bld.addRegularPair(cm, tiers, bPrev, b, z, G)
					}
				}
			}

			sPrevPrev = sPrev
			sPrev = sCurr
		}
	}

	trainTable := trainBuilder.build(G, numTiers, i0, tiers)
	testTable := testBuilder.build(G, numTiers, i0, tiers)

	return &AlphaTables{
		Train: AlphaWindowTable{WindowTable: trainTable, G: G, Tiers: tiers, I0: i0},
		Test:  AlphaWindowTable{WindowTable: testTable, G: G, Tiers: tiers, I0: i0},
		Alpha: alpha,
		M:     m,
		Grid:  grid,
		Tiers: tiers,
		I0:    i0,
	}, nil
}

type tableBuilder struct {
	constContrib ConstContrib
	storageNeum  [][]Neumaier // [T][G+1]
	accessNeum   [][]Neumaier // [T][G+1]
	latNeum      [][]Neumaier // [T][G+1]
	yNeum        []Neumaier   // [G+1]
	nCount       []int64      // [G+1]
	d1D          []float64    // [G+1]
	d2D          [][]float64  // [G+1][G+1]
	pairs        []TransitionPair
	nPairs       int64
}

func newTableBuilder(G, numTiers int) *tableBuilder {
	bld := &tableBuilder{
		constContrib: ConstContrib{YFrom: make([]float64, numTiers)},
		storageNeum:  make([][]Neumaier, numTiers),
		accessNeum:   make([][]Neumaier, numTiers),
		latNeum:      make([][]Neumaier, numTiers),
		yNeum:        make([]Neumaier, G+1),
		nCount:       make([]int64, G+1),
	}
	for t := 0; t < numTiers; t++ {
		bld.storageNeum[t] = make([]Neumaier, G+1)
		bld.accessNeum[t] = make([]Neumaier, G+1)
		bld.latNeum[t] = make([]Neumaier, G+1)
	}
	if numTiers == 2 {
		bld.d1D = make([]float64, G+1)
	} else if numTiers == 3 {
		bld.d2D = make([][]float64, G+1)
		for i := range bld.d2D {
			bld.d2D[i] = make([]float64, G+1)
		}
	}
	return bld
}

func (bld *tableBuilder) addConst(cm *cost.Model, tiers []string, i0 int, z int64, y uint32) {
	stCost := cm.StorageCost(z, tiers[i0])
	acCost := cm.AccessCost(z, tiers[i0], y)
	lat := float64(y) * float64(cm.Tiers[tiers[i0]].LatencyMs)

	bld.constContrib.Storage += stCost
	bld.constContrib.Access += acCost
	bld.constContrib.Latency += lat
	bld.constContrib.Y += float64(y)
	for j := 1; j < len(tiers); j++ {
		if i0 >= j {
			bld.constContrib.YFrom[j] += float64(y)
		}
	}
}

func (bld *tableBuilder) addRecord(cm *cost.Model, tiers []string, z int64, y uint32, b int) {
	for t := 0; t < len(tiers); t++ {
		bld.storageNeum[t][b].Add(cm.StorageCost(z, tiers[t]))
		bld.accessNeum[t][b].Add(cm.AccessCost(z, tiers[t], y))
		bld.latNeum[t][b].Add(float64(y) * float64(cm.Tiers[tiers[t]].LatencyMs))
	}
	bld.yNeum[b].Add(float64(y))
	bld.nCount[b]++
}

func (bld *tableBuilder) addRegularPair(cm *cost.Model, tiers []string, bPrev, bCur int, z int64, G int) {
	if bPrev == bCur {
		return
	}
	bld.nPairs++
	numTiers := len(tiers)
	if numTiers == 2 {
		lo := minInt(bPrev, bCur)
		hi := maxInt(bPrev, bCur)
		var mv float64
		if bPrev > bCur {
			mv = cm.MoveCost(z, tiers[0], tiers[1])
		} else {
			mv = cm.MoveCost(z, tiers[1], tiers[0])
		}
		bld.d1D[lo] += mv
		bld.d1D[hi] -= mv
	} else if numTiers == 3 {
		lo := minInt(bPrev, bCur)
		hi := maxInt(bPrev, bCur)
		cuts := []int{0, lo, hi, G}
		for r := 0; r < 3; r++ {
			iStart, iEnd := cuts[r], cuts[r+1]
			if iStart >= iEnd {
				continue
			}
			for c := 0; c < 3; c++ {
				jStart, jEnd := cuts[c], cuts[c+1]
				if jStart >= jEnd {
					continue
				}
				tp := TierOfBucket(bPrev, []int{iStart, jStart})
				tc := TierOfBucket(bCur, []int{iStart, jStart})
				if tp != tc {
					mv := cm.MoveCost(z, tiers[tp], tiers[tc])
					addRect2D(bld.d2D, iStart, iEnd, jStart, jEnd, mv)
				}
			}
		}
	} else {
		bld.pairs = append(bld.pairs, TransitionPair{
			BPrev:     bPrev,
			BCur:      bCur,
			IsInitial: false,
			SizeBytes: z,
		})
	}
}

func (bld *tableBuilder) addInitialPair(cm *cost.Model, tiers []string, i0 int, bCur int, z int64, G int) {
	bld.nPairs++
	numTiers := len(tiers)
	if numTiers == 2 {
		if i0 == 0 {
			mv := cm.MoveCost(z, tiers[0], tiers[1])
			bld.d1D[bCur] += mv
			bld.d1D[G] -= mv
		} else {
			mv := cm.MoveCost(z, tiers[1], tiers[0])
			bld.d1D[0] += mv
			bld.d1D[bCur] -= mv
		}
	} else if numTiers == 3 {
		cuts := []int{0, bCur, G}
		for r := 0; r < 2; r++ {
			iStart, iEnd := cuts[r], cuts[r+1]
			if iStart >= iEnd {
				continue
			}
			for c := 0; c < 2; c++ {
				jStart, jEnd := cuts[c], cuts[c+1]
				if jStart >= jEnd {
					continue
				}
				tc := TierOfBucket(bCur, []int{iStart, jStart})
				if tc != i0 {
					mv := cm.MoveCost(z, tiers[i0], tiers[tc])
					addRect2D(bld.d2D, iStart, iEnd, jStart, jEnd, mv)
				}
			}
		}
	} else {
		bld.pairs = append(bld.pairs, TransitionPair{
			BPrev:     i0,
			BCur:      bCur,
			IsInitial: true,
			SizeBytes: z,
		})
	}
}

func addRect2D(D [][]float64, r0, r1, c0, c1 int, val float64) {
	if r0 >= r1 || c0 >= c1 || val == 0 {
		return
	}
	D[r0][c0] += val
	D[r1][c0] -= val
	D[r0][c1] -= val
	D[r1][c1] += val
}

func (bld *tableBuilder) build(G, numTiers, i0 int, tiers []string) WindowTable {
	stPrefix := make([][]float64, numTiers)
	acPrefix := make([][]float64, numTiers)
	latPrefix := make([][]float64, numTiers)
	for t := 0; t < numTiers; t++ {
		stPrefix[t] = make([]float64, G+2)
		acPrefix[t] = make([]float64, G+2)
		latPrefix[t] = make([]float64, G+2)

		stNeum := Neumaier{}
		acNeum := Neumaier{}
		latNeum := Neumaier{}
		for b := 0; b <= G; b++ {
			stNeum.Add(bld.storageNeum[t][b].Value())
			stPrefix[t][b+1] = stNeum.Value()

			acNeum.Add(bld.accessNeum[t][b].Value())
			acPrefix[t][b+1] = acNeum.Value()

			latNeum.Add(bld.latNeum[t][b].Value())
			latPrefix[t][b+1] = latNeum.Value()
		}
	}

	yPrefix := make([]float64, G+2)
	yNeum := Neumaier{}
	for b := 0; b <= G; b++ {
		yNeum.Add(bld.yNeum[b].Value())
		yPrefix[b+1] = yNeum.Value()
	}

	nPrefix := make([]int64, G+2)
	for b := 0; b <= G; b++ {
		nPrefix[b+1] = nPrefix[b] + bld.nCount[b]
	}

	if numTiers == 2 {
		for k := 1; k <= G; k++ {
			bld.d1D[k] += bld.d1D[k-1]
		}
	} else if numTiers == 3 {
		// 2D prefix sums: first rows, then columns
		for i := 1; i <= G; i++ {
			for j := 0; j <= G; j++ {
				bld.d2D[i][j] += bld.d2D[i-1][j]
			}
		}
		for i := 0; i <= G; i++ {
			for j := 1; j <= G; j++ {
				bld.d2D[i][j] += bld.d2D[i][j-1]
			}
		}
	}

	return WindowTable{
		Const:         bld.constContrib,
		StoragePrefix: stPrefix,
		AccessPrefix:  acPrefix,
		LatPrefix:     latPrefix,
		YPrefix:       yPrefix,
		NPrefix:       nPrefix,
		D1D:           bld.d1D,
		D2D:           bld.d2D,
		Pairs:         bld.pairs,
		NPairs:        bld.nPairs,
	}
}

// EvaluateWindow calculates WindowMetrics for candidate theta index vector k.
func (t *AlphaWindowTable) EvaluateWindow(k []int, cm *cost.Model) artifact.WindowMetrics {
	numTiers := len(t.Tiers)
	G := t.G

	st := t.Const.Storage
	ac := t.Const.Access
	lat := t.Const.Latency

	for j := 0; j < numTiers; j++ {
		hi := G + 1
		if j > 0 {
			hi = k[j-1] + 1
		}
		lo := 0
		if j < numTiers-1 {
			lo = k[j] + 1
		}
		if hi > lo {
			st += t.StoragePrefix[j][hi] - t.StoragePrefix[j][lo]
			ac += t.AccessPrefix[j][hi] - t.AccessPrefix[j][lo]
			lat += t.LatPrefix[j][hi] - t.LatPrefix[j][lo]
		}
	}

	yTotal := t.YPrefix[G+1] - t.YPrefix[0] + t.Const.Y
	coldRatio := make([]float64, numTiers-1)
	for j := 1; j < numTiers; j++ {
		hi := k[j-1] + 1
		yGe := (t.YPrefix[hi] - t.YPrefix[0]) + t.Const.YFrom[j]
		if yTotal > 0 {
			coldRatio[j-1] = yGe / yTotal
		}
	}

	meanLat := 0.0
	if yTotal > 0 {
		meanLat = lat / yTotal
	}

	tierFrac := make([]float64, numTiers)
	nTotal := t.NPrefix[G+1] - t.NPrefix[0]
	if nTotal > 0 {
		for j := 0; j < numTiers; j++ {
			hi := G + 1
			if j > 0 {
				hi = k[j-1] + 1
			}
			lo := 0
			if j < numTiers-1 {
				lo = k[j] + 1
			}
			if hi > lo {
				tierFrac[j] = float64(t.NPrefix[hi]-t.NPrefix[lo]) / float64(nTotal)
			}
		}
	}

	var mv float64
	if numTiers == 2 {
		mv = t.D1D[k[0]]
	} else if numTiers == 3 {
		mv = t.D2D[k[0]][k[1]]
	} else {
		for _, p := range t.Pairs {
			if p.IsInitial {
				tc := TierOfBucket(p.BCur, k)
				if tc != t.I0 {
					mv += cm.MoveCost(p.SizeBytes, t.Tiers[t.I0], t.Tiers[tc])
				}
			} else {
				tp := TierOfBucket(p.BPrev, k)
				tc := TierOfBucket(p.BCur, k)
				if tp != tc {
					mv += cm.MoveCost(p.SizeBytes, t.Tiers[tp], t.Tiers[tc])
				}
			}
		}
	}

	return artifact.WindowMetrics{
		Total:           st + ac + mv,
		Storage:         st,
		Access:          ac,
		Move:            mv,
		Eval:            0.0,
		ColdAccessRatio: coldRatio,
		MeanLatencyMs:   meanLat,
		Transitions:     nil, // Not computed via table; populated only by Evaluate
		EvalJobs:        0,
		TierFraction:    tierFrac,
	}
}

// Evaluate performs exact causal candidate evaluation using policy.Desired per §6.6.
// Invariant: A1 (FIX_v1 §6.6): fast table evaluates via tierOfBucket on integer indices; exact evaluation delegates to policy.Desired.
func Evaluate(
	ds *aggregate.Dataset,
	cm *cost.Model,
	tiers []string,
	i0 int,
	alpha float64,
	theta []float64,
	m int64,
	w config.Windows,
) (train, test artifact.WindowMetrics, err error) {
	numTiers := len(tiers)
	polTiers := make([]policy.Tier, numTiers)
	for t := 0; t < numTiers; t++ {
		minScore := 0.0
		if t < len(theta) {
			minScore = theta[t]
		}
		polTiers[t] = policy.Tier{
			StorageClass: tiers[t],
			MinScore:     minScore,
		}
	}
	pol := policy.Policy{
		EWMAAlpha: alpha,
		Tiers:     polTiers,
	}

	type winAccum struct {
		storage      float64
		access       float64
		move         float64
		yTotal       uint64
		latSum       float64
		coldAcc      []uint64
		records      []int64
		totalRecords int64
		trans        map[string]int64
	}

	newAccum := func() *winAccum {
		return &winAccum{
			coldAcc: make([]uint64, numTiers-1),
			records: make([]int64, numTiers),
			trans:   make(map[string]int64),
		}
	}

	trainAcc := newAccum()
	testAcc := newAccum()

	for _, obj := range ds.Objects {
		c := obj.CreateDay
		e := obj.EndDay
		z := obj.Size
		isSmall := z < m

		accessMap := make(map[int64]uint32, len(obj.Accesses))
		for _, acc := range obj.Accesses {
			accessMap[acc.Day] = acc.Count
		}

		sPrev := 0.0
		sPrevPrev := 0.0

		// Day c
		yC := accessMap[c]
		sCurr, err := ewma.Update(0, int64(yC), 1, alpha)
		if err != nil {
			return artifact.WindowMetrics{}, artifact.WindowMetrics{}, fmt.Errorf("evaluate ewma obj %s day %d: %w", obj.ID, c, err)
		}

		var bld *winAccum
		if c >= w.TrainStart && c < w.Split {
			bld = trainAcc
		} else if c >= w.Split && c < w.End {
			bld = testAcc
		}
		if bld != nil {
			bld.storage += cm.StorageCost(z, tiers[i0])
			bld.access += cm.AccessCost(z, tiers[i0], yC)
			bld.yTotal += uint64(yC)
			bld.latSum += float64(yC) * float64(cm.Tiers[tiers[i0]].LatencyMs)
			for j := 1; j < numTiers; j++ {
				if i0 >= j {
					bld.coldAcc[j-1] += uint64(yC)
				}
			}
		}

		sPrev = sCurr

		// Days c+1 .. e-1
		for d := c + 1; d < e; d++ {
			yD := accessMap[d]
			sNext, err := ewma.Update(sPrev, int64(yD), 1, alpha)
			if err != nil {
				return artifact.WindowMetrics{}, artifact.WindowMetrics{}, fmt.Errorf("evaluate ewma obj %s day %d: %w", obj.ID, d, err)
			}
			sCurr = sNext

			curTier := i0
			if !isSmall {
				curTier = pol.Desired(sPrev)
			}

			prevTier := i0
			if d == c+1 {
				prevTier = i0
			} else {
				if !isSmall {
					prevTier = pol.Desired(sPrevPrev)
				}
			}

			var acc *winAccum
			if d >= w.TrainStart && d < w.Split {
				acc = trainAcc
			} else if d >= w.Split && d < w.End {
				acc = testAcc
			}

			if acc != nil {
				acc.storage += cm.StorageCost(z, tiers[curTier])
				acc.access += cm.AccessCost(z, tiers[curTier], yD)
				acc.yTotal += uint64(yD)
				acc.latSum += float64(yD) * float64(cm.Tiers[tiers[curTier]].LatencyMs)
				for j := 1; j < numTiers; j++ {
					if curTier >= j {
						acc.coldAcc[j-1] += uint64(yD)
					}
				}
				if !isSmall {
					acc.records[curTier]++
					acc.totalRecords++
				}

				if prevTier != curTier {
					mv := cm.MoveCost(z, tiers[prevTier], tiers[curTier])
					acc.move += mv
					pairKey := fmt.Sprintf("%s->%s", tiers[prevTier], tiers[curTier])
					acc.trans[pairKey]++
				}
			}

			sPrevPrev = sPrev
			sPrev = sCurr
		}
	}

	buildMetrics := func(acc *winAccum) artifact.WindowMetrics {
		coldRatio := make([]float64, numTiers-1)
		if acc.yTotal > 0 {
			for j := 0; j < numTiers-1; j++ {
				coldRatio[j] = float64(acc.coldAcc[j]) / float64(acc.yTotal)
			}
		}
		meanLat := 0.0
		if acc.yTotal > 0 {
			meanLat = acc.latSum / float64(acc.yTotal)
		}
		tierFrac := make([]float64, numTiers)
		if acc.totalRecords > 0 {
			for t := 0; t < numTiers; t++ {
				tierFrac[t] = float64(acc.records[t]) / float64(acc.totalRecords)
			}
		}
		return artifact.WindowMetrics{
			Total:           acc.storage + acc.access + acc.move,
			Storage:         acc.storage,
			Access:          acc.access,
			Move:            acc.move,
			Eval:            0.0,
			ColdAccessRatio: coldRatio,
			MeanLatencyMs:   meanLat,
			Transitions:     acc.trans,
			EvalJobs:        0,
			TierFraction:    tierFrac,
		}
	}

	return buildMetrics(trainAcc), buildMetrics(testAcc), nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// ReplayObjectAlpha replays daily discrete EWMA for a single object at a fixed alpha (compatibility helper).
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

	accessMap := make(map[int64]uint32, len(obj.Accesses))
	for _, a := range obj.Accesses {
		accessMap[a.Day] = a.Count
	}

	isTooSmall := obj.Size < minObjectSizeBytes
	c := obj.CreateDay
	end := obj.EndDay
	if end > endDay {
		end = endDay
	}

	yC := accessMap[c]
	sCurr, err := ewma.Update(0, int64(yC), 1, alpha)
	if err != nil {
		sCurr = 0
	}

	for d := c + 1; d < end; d++ {
		sPrev := sCurr
		sz := obj.Size
		y := accessMap[d]

		sNext, err := ewma.Update(sPrev, int64(y), 1, alpha)
		if err != nil {
			sNext = sPrev
		}
		sCurr = sNext

		if isTooSmall {
			continue
		}

		inTrain := (d >= trainStart && d < trainEnd)
		inTest := (d >= testStart && d < testEnd)

		rec := Record{
			Score:     sPrev,
			Count:     y,
			SizeBytes: sz,
			ObjIndex:  obj.Index,
			Day:       d,
		}
		if inTrain {
			trainRecs = append(trainRecs, rec)
		} else if inTest {
			testRecs = append(testRecs, rec)
		}

		if d == c+1 {
			tr := TransitionRecord{
				FromTierIdx: 0,
				ScorePrev:   sPrev,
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
			tr := TransitionRecord{
				FromTierIdx: -1,
				ScorePrev:   sPrev,
				ScoreCur:    sCurr,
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
	return
}
