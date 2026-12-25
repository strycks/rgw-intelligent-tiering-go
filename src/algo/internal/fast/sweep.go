// SPDX-License-Identifier: LGPL-2.1-or-later

// Package fast implements candidate generation, alpha grid refinement, and coordinate descent search.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §9, §11, docs/PLANS/algo/FIX_v1.md §6.7, §7, docs/PLANS/algo/FIX_v2.md §6.3, §6.4, docs/PLANS/algo/FIX_v3.md §4, §5
// Key Invariant: A5: Candidate cost in fast sweep equals brute force; deterministic tie-breaking.
// Boundary: Layer A candidate selector producing candidate pool for Layer B verification.

package fast

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"sync"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// BuildThetaGrid builds the shared theta grid per FIX_v2 §6.3.
func BuildThetaGrid(cfg config.ThetaGridConfig, basePol policy.Policy) ([]float64, error) {
	if math.IsNaN(cfg.Min) || math.IsInf(cfg.Min, 0) || math.IsNaN(cfg.Max) || math.IsInf(cfg.Max, 0) || cfg.Min <= 0 || cfg.Max <= cfg.Min {
		return nil, fmt.Errorf("invalid theta_grid bounds: 0 < min < max required (min=%g, max=%g)", cfg.Min, cfg.Max)
	}
	if math.IsNaN(cfg.RelStep) || math.IsInf(cfg.RelStep, 0) || cfg.RelStep <= 0 {
		return nil, fmt.Errorf("invalid theta_grid rel_step: must be > 0, got %g", cfg.RelStep)
	}
	if cfg.MaxPoints < 2 {
		return nil, fmt.Errorf("invalid theta_grid max_points: must be >= 2, got %d", cfg.MaxPoints)
	}

	lr := math.Log1p(cfg.RelStep)
	if lr <= 0 || (1.0+cfg.RelStep) == 1.0 {
		return nil, fmt.Errorf("rel_step too small")
	}

	span := math.Log(cfg.Max) - math.Log(cfg.Min)
	kf := span / lr
	if math.IsNaN(kf) || math.IsInf(kf, 0) {
		return nil, fmt.Errorf("invalid theta grid span/step: span=%g, lr=%g", span, lr)
	}

	T := len(basePol.Tiers)
	nExtra := 1 + len(cfg.Extra) + (T - 1)
	if kf+1 > float64(cfg.MaxPoints) {
		return nil, fmt.Errorf("theta grid would need >= %d points, max_points %d", int(math.Ceil(kf))+1, cfg.MaxPoints)
	}

	K := int(math.Floor(kf + 1e-9))
	raw := make([]float64, 0, K+1+nExtra)
	var prev float64
	for k := 0; k <= K; k++ {
		v := cfg.Min * math.Pow(1.0+cfg.RelStep, float64(k))
		if k >= 1 && !(v > prev) {
			return nil, fmt.Errorf("theta grid does not increase at k=%d", k)
		}
		raw = append(raw, v)
		prev = v
	}
	raw = append(raw, cfg.Max)

	for _, ex := range cfg.Extra {
		if ex > 0 && !math.IsNaN(ex) && !math.IsInf(ex, 0) {
			raw = append(raw, ex)
		}
	}

	for j := 0; j < T-1; j++ {
		th := basePol.Tiers[j].MinScore
		if th > 0 && !math.IsNaN(th) && !math.IsInf(th, 0) {
			raw = append(raw, th)
		}
	}

	sort.Float64s(raw)

	grid := make([]float64, 0, len(raw))
	for _, val := range raw {
		if len(grid) == 0 || val != grid[len(grid)-1] {
			grid = append(grid, val)
		}
	}

	if len(grid) > cfg.MaxPoints {
		return nil, fmt.Errorf("theta grid length %d exceeds max_points %d", len(grid), cfg.MaxPoints)
	}

	if T == 3 {
		gridSq := int64(len(grid)) * int64(len(grid))
		if gridSq > 4194304 {
			return nil, fmt.Errorf("theta grid size squared %d exceeds 4,194,304 for T=3", gridSq)
		}
	}

	return grid, nil
}

// CountOutOfRange computes out-of-range stats on train records for an alpha per §7.1.
func CountOutOfRange(
	ds *aggregate.Dataset,
	alpha float64,
	minVal, maxVal float64,
	m int64,
	w config.Windows,
) (artifact.OutOfRangeStats, error) {
	var stats artifact.OutOfRangeStats

	for _, obj := range ds.Objects {
		c := obj.CreateDay
		e := obj.EndDay
		z := obj.Size
		if z < m {
			continue
		}

		accessMap := make(map[int64]uint32, len(obj.Accesses))
		for _, a := range obj.Accesses {
			accessMap[a.Day] = a.Count
		}

		yC := accessMap[c]
		sCurr, err := ewma.Update(0, int64(yC), 1, alpha)
		if err != nil {
			return stats, fmt.Errorf("ewma update obj %s day %d: %w", obj.ID, c, err)
		}

		sPrev := sCurr
		for d := c + 1; d < e; d++ {
			yD := accessMap[d]
			sNext, err := ewma.Update(sPrev, int64(yD), 1, alpha)
			if err != nil {
				return stats, fmt.Errorf("ewma update obj %s day %d: %w", obj.ID, d, err)
			}
			sCurr = sNext

			if d >= w.TrainStart && d < w.Split {
				stats.Records++
				if sPrev == 0 {
					stats.Zero++
				} else if sPrev < minVal {
					stats.BelowMin++
				} else if sPrev > maxVal {
					stats.AboveMax++
				}
			}
			sPrev = sCurr
		}
	}

	return stats, nil
}

// CoordinateDescent optimizes theta index vector for T >= 4 per §6.4 and §6.7.
func CoordinateDescent(
	tables *AlphaTables,
	grid []float64,
	cd config.CDConfig,
	baseK []int,
	alpha float64,
	obj config.ResolvedObjective,
	cm *cost.Model,
) ([]artifact.CandidateA, artifact.CDStats, error) {
	G := len(grid)
	numTiers := len(tables.Tiers)
	requiredThetas := numTiers - 1

	if G < requiredThetas {
		return nil, artifact.CDStats{}, fmt.Errorf("coordinate descent requires grid size G >= T-1 (%d < %d)", G, requiredThetas)
	}

	rng := rand.New(rand.NewPCG(cd.Seed, math.Float64bits(alpha)))
	var stats artifact.CDStats

	var results []artifact.CandidateA
	seen := make(map[string]bool)

	for r := 0; r < cd.Restarts; r++ {
		currentK := make([]int, requiredThetas)
		if r == 0 {
			copy(currentK, baseK)
		} else {
			perm := rng.Perm(G)
			copy(currentK, perm[:requiredThetas])
			sort.Slice(currentK, func(i, j int) bool { return currentK[i] > currentK[j] })
		}

		initTrainM := tables.Train.EvaluateWindow(currentK, cm)
		initF, initV := CheckFeasibility(obj, initTrainM)
		initTheta := make([]float64, requiredThetas)
		for i, idx := range currentK {
			initTheta[i] = grid[idx]
		}
		bestCand := artifact.CandidateA{
			ID:                 FormatCandidateID(alpha, initTheta, tables.M),
			Alpha:              alpha,
			Theta:              initTheta,
			MinObjectSizeBytes: tables.M,
			Feasible:           initF,
			Violation:          initV,
			Train:              initTrainM,
		}

		for round := 0; round < cd.MaxRounds; round++ {
			changed := false
			for p := 0; p < requiredThetas; p++ {
				hi := G - 1
				if p > 0 {
					hi = currentK[p-1] - 1
				}
				lo := 0
				if p < requiredThetas-1 {
					lo = currentK[p+1] + 1
				}

				if lo > hi {
					continue
				}

				stats.SliceBuilds++
				stats.PairVisits += int64(len(tables.Train.Pairs))

				slice := build1DTrainSlice(&tables.Train, cm, grid, p, currentK, lo, hi)

				bestKp := currentK[p]
				for x := lo; x <= hi; x++ {
					cand := slice.eval(x, alpha, tables.M, obj)
					if Better(cand, bestCand) {
						bestCand = cand
						bestKp = x
					}
				}

				if bestKp != currentK[p] {
					currentK[p] = bestKp
					changed = true
				}
			}
			if !changed {
				break
			}
		}

		thetaFinal := make([]float64, requiredThetas)
		for i, idx := range currentK {
			thetaFinal[i] = grid[idx]
		}
		id := FormatCandidateID(alpha, thetaFinal, tables.M)
		if !seen[id] {
			seen[id] = true
			stats.TestEvals++
			trainMetrics := tables.Train.EvaluateWindow(currentK, cm)
			testMetrics := tables.Test.EvaluateWindow(currentK, cm)
			feasible, violation := CheckFeasibility(obj, trainMetrics)
			feasibleTest, _ := CheckFeasibility(obj, testMetrics)

			results = append(results, artifact.CandidateA{
				ID:                 id,
				Alpha:              alpha,
				Theta:              thetaFinal,
				MinObjectSizeBytes: tables.M,
				Feasible:           feasible,
				Violation:          violation,
				FeasibleTest:       feasibleTest,
				Train:              trainMetrics,
				Test:               testMetrics,
			})
		}
	}

	if len(results) == 0 {
		return nil, stats, fmt.Errorf("no candidates found in coordinate descent")
	}

	return results, stats, nil
}

type train1DSlice struct {
	p         int
	lo        int
	hi        int
	move      []float64
	baseSt    float64
	baseAc    float64
	baseLat   float64
	hiP       int
	loP1      int
	yTotal    float64
	fixedCold []float64
	t         *AlphaWindowTable
	grid      []float64
	k         []int
}

func build1DTrainSlice(
	t *AlphaWindowTable,
	cm *cost.Model,
	grid []float64,
	p int,
	currentK []int,
	lo, hi int,
) *train1DSlice {
	numTiers := len(t.Tiers)
	G := t.G
	N := hi - lo + 1

	diff := make([]float64, N+1)
	candK := make([]int, numTiers-1)
	copy(candK, currentK)

	for _, pair := range t.Pairs {
		if pair.IsInitial {
			b := pair.BCur
			if b <= lo {
				candK[p] = lo
				tc := TierOfBucket(b, candK)
				if tc != t.I0 {
					c := cm.MoveCost(pair.SizeBytes, t.Tiers[t.I0], t.Tiers[tc])
					diff[0] += c
					diff[N] -= c
				}
			} else if b > hi {
				candK[p] = lo
				tc := TierOfBucket(b, candK)
				if tc != t.I0 {
					c := cm.MoveCost(pair.SizeBytes, t.Tiers[t.I0], t.Tiers[tc])
					diff[0] += c
					diff[N] -= c
				}
			} else {
				candK[p] = lo
				tc1 := TierOfBucket(b, candK)
				if tc1 != t.I0 {
					c1 := cm.MoveCost(pair.SizeBytes, t.Tiers[t.I0], t.Tiers[tc1])
					diff[0] += c1
					diff[b-lo] -= c1
				}
				candK[p] = b
				tc2 := TierOfBucket(b, candK)
				if tc2 != t.I0 {
					c2 := cm.MoveCost(pair.SizeBytes, t.Tiers[t.I0], t.Tiers[tc2])
					diff[b-lo] += c2
					diff[N] -= c2
				}
			}
		} else {
			c1 := pair.BPrev
			c2 := pair.BCur
			if c1 > c2 {
				c1, c2 = c2, c1
			}

			pts := []int{lo}
			if lo < c1 && c1 <= hi {
				pts = append(pts, c1)
			}
			if lo < c2 && c2 <= hi && c2 != c1 {
				pts = append(pts, c2)
			}
			pts = append(pts, hi+1)

			for i := 0; i < len(pts)-1; i++ {
				subLo := pts[i]
				subHi := pts[i+1] - 1
				candK[p] = subLo
				tp := TierOfBucket(pair.BPrev, candK)
				tc := TierOfBucket(pair.BCur, candK)
				if tp != tc {
					c := cm.MoveCost(pair.SizeBytes, t.Tiers[tp], t.Tiers[tc])
					diff[subLo-lo] += c
					diff[subHi+1-lo] -= c
				}
			}
		}
	}

	move := make([]float64, N)
	var run float64
	for i := 0; i < N; i++ {
		run += diff[i]
		move[i] = run
	}

	baseSt := t.Const.Storage
	baseAc := t.Const.Access
	baseLat := t.Const.Latency

	for j := 0; j < numTiers; j++ {
		if j == p || j == p+1 {
			continue
		}
		hj := G + 1
		if j > 0 {
			hj = currentK[j-1] + 1
		}
		lj := 0
		if j < numTiers-1 {
			lj = currentK[j] + 1
		}
		if hj > lj {
			baseSt += t.StoragePrefix[j][hj] - t.StoragePrefix[j][lj]
			baseAc += t.AccessPrefix[j][hj] - t.AccessPrefix[j][lj]
			baseLat += t.LatPrefix[j][hj] - t.LatPrefix[j][lj]
		}
	}

	hiP := G + 1
	if p > 0 {
		hiP = currentK[p-1] + 1
	}
	loP1 := 0
	if p+1 < numTiers-1 {
		loP1 = currentK[p+1] + 1
	}

	yTotal := t.YPrefix[G+1] - t.YPrefix[0] + t.Const.Y

	fixedCold := make([]float64, numTiers-1)
	for j := 1; j < numTiers; j++ {
		if j-1 != p {
			hj := currentK[j-1] + 1
			fixedCold[j-1] = (t.YPrefix[hj] - t.YPrefix[0]) + t.Const.YFrom[j]
		}
	}

	kCopy := make([]int, numTiers-1)
	copy(kCopy, currentK)

	return &train1DSlice{
		p:         p,
		lo:        lo,
		hi:        hi,
		move:      move,
		baseSt:    baseSt,
		baseAc:    baseAc,
		baseLat:   baseLat,
		hiP:       hiP,
		loP1:      loP1,
		yTotal:    yTotal,
		fixedCold: fixedCold,
		t:         t,
		grid:      grid,
		k:         kCopy,
	}
}

func (s *train1DSlice) eval(x int, alpha float64, m int64, obj config.ResolvedObjective) artifact.CandidateA {
	numTiers := len(s.t.Tiers)
	t := s.t

	stP := 0.0
	acP := 0.0
	latP := 0.0
	if s.hiP > x+1 {
		stP = t.StoragePrefix[s.p][s.hiP] - t.StoragePrefix[s.p][x+1]
		acP = t.AccessPrefix[s.p][s.hiP] - t.AccessPrefix[s.p][x+1]
		latP = t.LatPrefix[s.p][s.hiP] - t.LatPrefix[s.p][x+1]
	}

	stP1 := 0.0
	acP1 := 0.0
	latP1 := 0.0
	if x+1 > s.loP1 {
		stP1 = t.StoragePrefix[s.p+1][x+1] - t.StoragePrefix[s.p+1][s.loP1]
		acP1 = t.AccessPrefix[s.p+1][x+1] - t.AccessPrefix[s.p+1][s.loP1]
		latP1 = t.LatPrefix[s.p+1][x+1] - t.LatPrefix[s.p+1][s.loP1]
	}

	st := s.baseSt + stP + stP1
	ac := s.baseAc + acP + acP1
	lat := s.baseLat + latP + latP1
	mv := s.move[x-s.lo]
	total := st + ac + mv

	coldRatio := make([]float64, numTiers-1)
	for j := 1; j < numTiers; j++ {
		if j-1 == s.p {
			yGe := (t.YPrefix[x+1] - t.YPrefix[0]) + t.Const.YFrom[j]
			if s.yTotal > 0 {
				coldRatio[j-1] = yGe / s.yTotal
			}
		} else {
			if s.yTotal > 0 {
				coldRatio[j-1] = s.fixedCold[j-1] / s.yTotal
			}
		}
	}

	meanLat := 0.0
	if s.yTotal > 0 {
		meanLat = lat / s.yTotal
	}

	trainM := artifact.WindowMetrics{
		Total:           total,
		Storage:         st,
		Access:          ac,
		Move:            mv,
		ColdAccessRatio: coldRatio,
		MeanLatencyMs:   meanLat,
	}

	feasible, violation := CheckFeasibility(obj, trainM)

	theta := make([]float64, numTiers-1)
	for i, idx := range s.k {
		if i == s.p {
			theta[i] = s.grid[x]
		} else {
			theta[i] = s.grid[idx]
		}
	}

	return artifact.CandidateA{
		ID:                 FormatCandidateID(alpha, theta, m),
		Alpha:              alpha,
		Theta:              theta,
		MinObjectSizeBytes: m,
		Feasible:           feasible,
		Violation:          violation,
		Train:              trainM,
	}
}

// BuildCD1DSlice exports slice construction for testing per §6.4.
func BuildCD1DSlice(
	t *AlphaWindowTable,
	cm *cost.Model,
	grid []float64,
	p int,
	currentK []int,
	lo, hi int,
) (dayPlusMove func(int) float64, constraintMetrics func(int) (coldRatio []float64, meanLat float64)) {
	slice := build1DTrainSlice(t, cm, grid, p, currentK, lo, hi)
	dayPlusMove = func(x int) float64 {
		cand := slice.eval(x, 0.5, 0, config.ResolvedObjective{Minimize: "total_cost"})
		return cand.Train.Total
	}
	constraintMetrics = func(x int) ([]float64, float64) {
		cand := slice.eval(x, 0.5, 0, config.ResolvedObjective{Minimize: "total_cost"})
		return cand.Train.ColdAccessRatio, cand.Train.MeanLatencyMs
	}
	return dayPlusMove, constraintMetrics
}

type alphaJob struct {
	alpha  float64
	source string
	round  int
}

// Sweep executes the complete Layer A grid sweep per §7.3.
func Sweep(
	ds *aggregate.Dataset,
	cm *cost.Model,
	basePol policy.Policy,
	i0 int,
	windows config.Windows,
	grid []float64,
	exp *config.Experiment,
	opt *artifact.OPTData,
) (*artifact.SweepData, error) {
	G := len(grid)
	numTiers := len(basePol.Tiers)
	tiers := make([]string, numTiers)
	for t := 0; t < numTiers; t++ {
		tiers[t] = basePol.Tiers[t].StorageClass
	}
	// Invariant: L4 (FIX_v2 §2), D1 (FIX_v3 §2): Layer A always sweeps with m = 0;
	// the base policy min size applies only to the Layer B baseline.
	const sweepMinObjectSize int64 = 0

	resolvedObj, err := config.ResolveObjective(exp, basePol)
	if err != nil {
		return nil, fmt.Errorf("resolve objective: %w", err)
	}

	baseK := make([]int, numTiers-1)
	for j := 0; j < numTiers-1; j++ {
		th := basePol.Tiers[j].MinScore
		idx := -1
		for k, gVal := range grid {
			if gVal == th {
				idx = k
				break
			}
		}
		if idx < 0 {
			idx = BucketOf(th, grid)
			if idx > G-1 {
				idx = G - 1
			}
		}
		baseK[j] = idx
	}

	// 1. Coarse alpha list
	var coarseAlphas []float64
	seenCoarse := make(map[float64]bool)
	for _, a := range exp.AlphaGrid {
		if a > 0 && a < 1 && !seenCoarse[a] {
			seenCoarse[a] = true
			coarseAlphas = append(coarseAlphas, a)
		}
	}
	sort.Float64s(coarseAlphas)

	var allAlphaArtifacts []artifact.AlphaArtifact
	allTestedAlphas := make(map[float64]bool)

	workers := exp.Workers
	if workers <= 0 {
		workers = 1
	}

	// Helper to process a round of alphas in parallel
	processAlphaRound := func(jobs []alphaJob) ([]artifact.AlphaArtifact, error) {
		nJobs := len(jobs)
		results := make([]artifact.AlphaArtifact, nJobs)
		errs := make([]error, nJobs)

		jobChan := make(chan int, nJobs)
		for idx := 0; idx < nJobs; idx++ {
			jobChan <- idx
		}
		close(jobChan)

		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range jobChan {
					job := jobs[idx]
					alpha := job.alpha

					tables, err := BuildAlphaTables(ds, cm, tiers, i0, alpha, grid, sweepMinObjectSize, windows, int64(exp.MaxRecords))
					if err != nil {
						errs[idx] = fmt.Errorf("build tables (alpha=%g): %w", alpha, err)
						return
					}

					var cands []artifact.CandidateA
					var cdStats artifact.CDStats
					if numTiers == 2 {
						for k0 := 0; k0 < G; k0++ {
							k := []int{k0}
							trainMetrics := tables.Train.EvaluateWindow(k, cm)
							testMetrics := tables.Test.EvaluateWindow(k, cm)
							feas, viol := CheckFeasibility(resolvedObj, trainMetrics)
							feasTest, _ := CheckFeasibility(resolvedObj, testMetrics)
							cands = append(cands, artifact.CandidateA{
								ID:                 FormatCandidateID(alpha, []float64{grid[k0]}, sweepMinObjectSize),
								Alpha:              alpha,
								Theta:              []float64{grid[k0]},
								MinObjectSizeBytes: sweepMinObjectSize,
								Feasible:           feas,
								Violation:          viol,
								FeasibleTest:       feasTest,
								Train:              trainMetrics,
								Test:               testMetrics,
							})
						}
					} else if numTiers == 3 {
						for i := 0; i < G; i++ {
							for j := 0; j < G; j++ {
								if i <= j {
									continue
								}
								k := []int{i, j}
								trainMetrics := tables.Train.EvaluateWindow(k, cm)
								testMetrics := tables.Test.EvaluateWindow(k, cm)
								feas, viol := CheckFeasibility(resolvedObj, trainMetrics)
								feasTest, _ := CheckFeasibility(resolvedObj, testMetrics)
								cands = append(cands, artifact.CandidateA{
									ID:                 FormatCandidateID(alpha, []float64{grid[i], grid[j]}, sweepMinObjectSize),
									Alpha:              alpha,
									Theta:              []float64{grid[i], grid[j]},
									MinObjectSizeBytes: sweepMinObjectSize,
									Feasible:           feas,
									Violation:          viol,
									FeasibleTest:       feasTest,
									Train:              trainMetrics,
									Test:               testMetrics,
								})
							}
						}
					} else {
						cdCands, stats, err := CoordinateDescent(tables, grid, exp.CD, baseK, alpha, resolvedObj, cm)
						if err != nil {
							errs[idx] = fmt.Errorf("CD (alpha=%g): %w", alpha, err)
							return
						}
						cands = cdCands
						cdStats = stats
					}

					if len(cands) == 0 {
						errs[idx] = fmt.Errorf("no candidates generated for alpha=%g", alpha)
						return
					}

					// Sort candidates per §6.8
					sort.SliceStable(cands, func(i, j int) bool {
						return Better(cands[i], cands[j])
					})

					// Find best_unconstrained: minimum Train.Total, ties broken toward smaller alpha then smaller theta (Better without step 1)
					bestUnc := cands[0]
					for _, c := range cands[1:] {
						if c.Train.Total < bestUnc.Train.Total {
							bestUnc = c
						} else if c.Train.Total == bestUnc.Train.Total {
							if c.Alpha < bestUnc.Alpha {
								bestUnc = c
							} else if c.Alpha == bestUnc.Alpha {
								for tIdx := 0; tIdx < len(c.Theta) && tIdx < len(bestUnc.Theta); tIdx++ {
									if c.Theta[tIdx] < bestUnc.Theta[tIdx] {
										bestUnc = c
										break
									} else if c.Theta[tIdx] > bestUnc.Theta[tIdx] {
										break
									}
								}
							}
						}
					}

					// Keep top k_per_alpha
					kPerAlpha := exp.KPerAlpha
					if kPerAlpha > len(cands) {
						kPerAlpha = len(cands)
					}
					kept := make([]artifact.CandidateA, kPerAlpha)
					copy(kept, cands[:kPerAlpha])

					// Verify A5 at runtime for kept candidates and best_unconstrained
					verifyA5 := func(cand *artifact.CandidateA) error {
						evalTrain, evalTest, err := Evaluate(ds, cm, tiers, i0, alpha, cand.Theta, sweepMinObjectSize, windows)
						if err != nil {
							return fmt.Errorf("evaluate candidate %s: %w", cand.ID, err)
						}

						checkMismatch := func(name string, tableM, evalM artifact.WindowMetrics) error {
							checkRel := func(metricName string, valT, valE float64) error {
								diff := math.Abs(valT - valE)
								maxV := math.Max(math.Abs(valT), math.Abs(valE))
								if maxV > 0 {
									if diff/maxV > 1e-9 {
										return fmt.Errorf("layer A table/evaluate mismatch: %s %s table=%.9f eval=%.9f relErr=%.4e",
											name, metricName, valT, valE, diff/maxV)
									}
								} else if diff > 1e-9 {
									return fmt.Errorf("layer A table/evaluate mismatch: %s %s table=%.9f eval=%.9f diff=%.4e",
										name, metricName, valT, valE, diff)
								}
								return nil
							}

							if err := checkRel("total", tableM.Total, evalM.Total); err != nil {
								return err
							}
							if err := checkRel("storage", tableM.Storage, evalM.Storage); err != nil {
								return err
							}
							if err := checkRel("access", tableM.Access, evalM.Access); err != nil {
								return err
							}
							if err := checkRel("move", tableM.Move, evalM.Move); err != nil {
								return err
							}
							if err := checkRel("latency", tableM.MeanLatencyMs, evalM.MeanLatencyMs); err != nil {
								return err
							}
							for el := 0; el < len(tableM.ColdAccessRatio) && el < len(evalM.ColdAccessRatio); el++ {
								if err := checkRel(fmt.Sprintf("cold_ratio[%d]", el), tableM.ColdAccessRatio[el], evalM.ColdAccessRatio[el]); err != nil {
									return err
								}
							}
							return nil
						}

						if err := checkMismatch("train", cand.Train, evalTrain); err != nil {
							return err
						}
						if err := checkMismatch("test", cand.Test, evalTest); err != nil {
							return err
						}

						// Adopt metrics from Evaluate
						cand.Train = evalTrain
						cand.Test = evalTest

						if opt != nil {
							if opt.Train.Total > 0 {
								r := cand.Train.Total / opt.Train.Total
								cand.Train.RatioToOpt = &r
							}
							if opt.Test.Total > 0 {
								r := cand.Test.Total / opt.Test.Total
								cand.Test.RatioToOpt = &r
							}
						}
						return nil
					}

					for cIdx := range kept {
						if err := verifyA5(&kept[cIdx]); err != nil {
							errs[idx] = err
							return
						}
					}
					if err := verifyA5(&bestUnc); err != nil {
						errs[idx] = err
						return
					}

					outStats, err := CountOutOfRange(ds, alpha, exp.ThetaGrid.Min, exp.ThetaGrid.Max, sweepMinObjectSize, windows)
					if err != nil {
						errs[idx] = err
						return
					}

					var cdStatsPtr *artifact.CDStats
					if numTiers >= 4 {
						cdStatsPtr = &cdStats
					}
					counts := artifact.SweepCounts{
						RecordsTrain: tables.Train.NPrefix[G+1] - tables.Train.NPrefix[0],
						RecordsTest:  tables.Test.NPrefix[G+1] - tables.Test.NPrefix[0],
						PairsTrain:   tables.Train.NPairs,
						PairsTest:    tables.Test.NPairs,
					}
					results[idx] = artifact.AlphaArtifact{
						Alpha:             alpha,
						Source:            job.source,
						Round:             job.round,
						NCandidates:       len(cands),
						OutOfRange:        outStats,
						Counts:            counts,
						CD:                cdStatsPtr,
						Kept:              kept,
						BestUnconstrained: bestUnc,
						ThetaStarID:       kept[0].ID,
					}
				}
			}()
		}
		wg.Wait()

		for _, e := range errs {
			if e != nil {
				return nil, e
			}
		}
		return results, nil
	}

	// Run coarse round
	var coarseJobs []alphaJob
	for _, a := range coarseAlphas {
		coarseJobs = append(coarseJobs, alphaJob{alpha: a, source: "coarse", round: 0})
		allTestedAlphas[a] = true
	}
	coarseResults, err := processAlphaRound(coarseJobs)
	if err != nil {
		return nil, err
	}
	allAlphaArtifacts = append(allAlphaArtifacts, coarseResults...)

	// Refinement rounds
	for r := 1; r <= exp.RefineRounds; r++ {
		var testedSorted []float64
		for a := range allTestedAlphas {
			testedSorted = append(testedSorted, a)
		}
		sort.Float64s(testedSorted)

		// Rank alphas by first candidate
		type alphaRank struct {
			alpha float64
			cand  artifact.CandidateA
		}
		var ranked []alphaRank
		for _, art := range allAlphaArtifacts {
			if len(art.Kept) > 0 {
				ranked = append(ranked, alphaRank{alpha: art.Alpha, cand: art.Kept[0]})
			}
		}
		sort.SliceStable(ranked, func(i, j int) bool {
			return Better(ranked[i].cand, ranked[j].cand)
		})

		refineTop := exp.RefineTop
		if refineTop > len(ranked) {
			refineTop = len(ranked)
		}

		var newPoints []float64
		for tIdx := 0; tIdx < refineTop; tIdx++ {
			alphaStar := ranked[tIdx].alpha

			starIdx := -1
			for sIdx, sVal := range testedSorted {
				if sVal == alphaStar {
					starIdx = sIdx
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
				for i := 1; i <= exp.RefinePoints; i++ {
					p := float64(i) / float64(exp.RefinePoints+1)
					candAlpha := alphaStar * math.Pow(nb/alphaStar, p)

					if candAlpha <= 0 || candAlpha >= 1 || math.IsNaN(candAlpha) || math.IsInf(candAlpha, 0) {
						continue
					}

					// Check duplicates with tolerance 1e-9 * max(a, b)
					isDup := false
					for _, existing := range testedSorted {
						maxV := math.Max(candAlpha, existing)
						if math.Abs(candAlpha-existing) <= 1e-9*maxV {
							isDup = true
							break
						}
					}
					if !isDup {
						for _, existing := range newPoints {
							maxV := math.Max(candAlpha, existing)
							if math.Abs(candAlpha-existing) <= 1e-9*maxV {
								isDup = true
								break
							}
						}
					}

					if !isDup {
						newPoints = append(newPoints, candAlpha)
					}
				}
			}
		}

		if len(newPoints) == 0 {
			break
		}

		sort.Float64s(newPoints)

		var refineJobs []alphaJob
		for _, a := range newPoints {
			refineJobs = append(refineJobs, alphaJob{alpha: a, source: "refine", round: r})
			allTestedAlphas[a] = true
		}

		refineResults, err := processAlphaRound(refineJobs)
		if err != nil {
			return nil, err
		}
		allAlphaArtifacts = append(allAlphaArtifacts, refineResults...)
	}

	// Sort allAlphaArtifacts by alpha
	sort.Slice(allAlphaArtifacts, func(i, j int) bool {
		return allAlphaArtifacts[i].Alpha < allAlphaArtifacts[j].Alpha
	})

	// Global top_k candidates
	var allKept []artifact.CandidateA
	seenCands := make(map[string]bool)
	for _, art := range allAlphaArtifacts {
		for _, c := range art.Kept {
			if !seenCands[c.ID] {
				seenCands[c.ID] = true
				allKept = append(allKept, c)
			}
		}
	}

	sort.SliceStable(allKept, func(i, j int) bool {
		return Better(allKept[i], allKept[j])
	})

	topKCount := exp.TopK
	if topKCount > len(allKept) {
		topKCount = len(allKept)
	}
	topK := make([]artifact.CandidateA, topKCount)
	copy(topK, allKept[:topKCount])

	return &artifact.SweepData{
		Schema:      artifact.SchemaSweepV2,
		Tiers:       tiers,
		InitialTier: basePol.Tiers[i0].StorageClass,
		Windows: artifact.OPTWindows{
			TrainStart: windows.TrainStart,
			Split:      windows.Split,
			End:        windows.End,
		},
		ThetaGrid: artifact.ThetaGridArtifact{
			Min:       exp.ThetaGrid.Min,
			Max:       exp.ThetaGrid.Max,
			RelStep:   exp.ThetaGrid.RelStep,
			MaxPoints: exp.ThetaGrid.MaxPoints,
			Extra:     exp.ThetaGrid.Extra,
			Values:    grid,
		},
		Alphas: allAlphaArtifacts,
		TopK:   topK,
	}, nil
}
