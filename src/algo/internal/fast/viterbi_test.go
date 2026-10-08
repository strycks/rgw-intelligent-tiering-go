// Package fast tests the fundamental lower bound invariant of Viterbi OPT against Layer A policies.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §10, §14.3
// Key Invariant: A6: OPT <= cost of any Layer A policy across all grid candidates on the same trace and window.
// Boundary: Cross-validation between Viterbi dynamic programming and Layer A fast evaluations.

package fast_test

import (
	"math/rand/v2"
	"path/filepath"
	"sort"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
	"github.com/strycks/rgw-tiering-algo/internal/fullsim"
	"github.com/strycks/rgw-tiering-algo/internal/viterbi"
)

// TestU_VIT_03 verifies that OPT <= Layer A cost for all grid candidates across 100 random traces.
func TestU_VIT_03(t *testing.T) {
	root := findAlgoRoot(t)
	cm, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}

	tiers2 := []string{"STANDARD", "COLD"}
	tiers3 := []string{"STANDARD", "COLD", "GLACIER"}
	thetas2 := []float64{0.2, 0.5, 1.0, 2.0}
	thetas3_0 := []float64{1.0, 2.0}
	thetas3_1 := []float64{0.2, 0.5}

	rng := rand.New(rand.NewPCG(2026, 1007))

	for tr := 0; tr < 100; tr++ {
		numDays := 8 + rng.IntN(8)
		obj := makeRandomObject("obj", numDays, rng)
		alpha := 0.1 + rng.Float64()*0.6

		// Alternate between T = 2 and T = 3
		useT3 := (tr%2 == 1)
		tierOrder := tiers2
		if useT3 {
			tierOrder = tiers3
		}

		// Calculate OPT for this object over active cost window [1, numDays) starting from initial tier
		optRes := viterbi.SolveObject(obj, cm, tierOrder, 1, int64(numDays), tierOrder[0], false)
		optCost := optRes.TotalCost

		// Replay Layer A
		recs, _, trans, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, int64(numDays), int64(numDays), 0)
		sort.Slice(recs, func(i, j int) bool { return recs[i].Score < recs[j].Score })

		// Check all candidates
		if !useT3 {
			for _, th0 := range thetas2 {
				th := []float64{th0}
				layerACost, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, th, cm, tierOrder)
				if optCost > layerACost+1e-9 {
					t.Fatalf("trace %d T=2 theta %.2f: OPT (%.6f) > Layer A (%.6f)", tr, th0, optCost, layerACost)
				}

				// Check Layer B full simulator
				basePol := policy.Policy{
					EWMAAlpha: alpha,
					Tiers: []policy.Tier{
						{StorageClass: tiers2[0], MinScore: th0},
						{StorageClass: tiers2[1], MinScore: 0.0},
					},
					DeferDays:          1,
					MaxEvalHorizonDays: 365,
				}
				ds := &aggregate.Dataset{
					Objects: []*aggregate.Object{obj},
					Config:  aggregate.Config{StartDay: 0, NDays: int64(numDays), DaySeconds: 86400},
				}
				cfg := fullsim.SimulationConfig{
					CostModel:           cm,
					BasePolicy:          basePol,
					WarmupDays:          1,
					SplitDay:            int64(numDays),
					InitialStorageClass: tiers2[0],
				}
				cand := fullsim.Candidate{
					Alpha:              alpha,
					Theta:              []float64{th0, 0.0},
					MinObjectSizeBytes: 0,
					DeferDays:          1,
					MaxEvalHorizonDays: 365,
				}
				resB, _, err := fullsim.RunCandidate(ds, nil, cfg, cand)
				if err != nil {
					t.Fatalf("Layer B run error: %v", err)
				}
				layerBCost := resB.Train.StorageCost + resB.Train.AccessCost + resB.Train.MoveCost
				if optCost > layerBCost+1e-9 {
					t.Fatalf("trace %d T=2 theta %.2f: OPT (%.6f) > Layer B (%.6f)", tr, th0, optCost, layerBCost)
				}
			}
		} else {
			for _, th0 := range thetas3_0 {
				for _, th1 := range thetas3_1 {
					if th0 <= th1 {
						continue
					}
					th := []float64{th0, th1}
					layerACost, _, _, _, _, _, _ := fast.BruteForceMetrics(recs, trans, th, cm, tierOrder)
					if optCost > layerACost+1e-9 {
						t.Fatalf("trace %d T=3 thetas (%.2f, %.2f): OPT (%.6f) > Layer A (%.6f)", tr, th0, th1, optCost, layerACost)
					}

					// Check Layer B full simulator
					basePol := policy.Policy{
						EWMAAlpha: alpha,
						Tiers: []policy.Tier{
							{StorageClass: tiers3[0], MinScore: th0},
							{StorageClass: tiers3[1], MinScore: th1},
							{StorageClass: tiers3[2], MinScore: 0.0},
						},
						DeferDays:          1,
						MaxEvalHorizonDays: 365,
					}
					ds := &aggregate.Dataset{
						Objects: []*aggregate.Object{obj},
						Config:  aggregate.Config{StartDay: 0, NDays: int64(numDays), DaySeconds: 86400},
					}
					cfg := fullsim.SimulationConfig{
						CostModel:           cm,
						BasePolicy:          basePol,
						WarmupDays:          1,
						SplitDay:            int64(numDays),
						InitialStorageClass: tiers3[0],
					}
					cand := fullsim.Candidate{
						Alpha:              alpha,
						Theta:              []float64{th0, th1, 0.0},
						MinObjectSizeBytes: 0,
						DeferDays:          1,
						MaxEvalHorizonDays: 365,
					}
					resB, _, err := fullsim.RunCandidate(ds, nil, cfg, cand)
					if err != nil {
						t.Fatalf("Layer B run error: %v", err)
					}
					layerBCost := resB.Train.StorageCost + resB.Train.AccessCost + resB.Train.MoveCost
					if optCost > layerBCost+1e-9 {
						t.Fatalf("trace %d T=3 thetas (%.2f, %.2f): OPT (%.6f) > Layer B (%.6f)", tr, th0, th1, optCost, layerBCost)
					}
				}
			}
		}
	}
}
