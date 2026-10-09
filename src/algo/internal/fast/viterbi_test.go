// Package fast tests the fundamental lower bound invariant of Viterbi OPT against Layer A policies.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §10, §14.3, docs/PLANS/algo/FIX_v1.md §6, §11.2, docs/PLANS/algo/FIX_v2.md §5.2
// Key Invariant: A6: OPT <= cost of any Layer A policy across all grid candidates on the same trace and window.
// Boundary: Cross-validation between Viterbi dynamic programming and Layer A fast evaluations.

package fast_test

import (
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/config"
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
	grid2 := []float64{0.2, 0.5, 1.0, 2.0}
	grid3 := []float64{0.2, 0.5, 1.0, 2.0}

	rng := rand.New(rand.NewPCG(2026, 1007))

	for tr := 0; tr < 100; tr++ {
		numDays := 8 + rng.IntN(8)
		obj := makeRandomObject("obj", numDays, rng)
		alpha := 0.1 + rng.Float64()*0.6

		useT3 := (tr%2 == 1)
		tierOrder := tiers2
		grid := grid2
		if useT3 {
			tierOrder = tiers3
			grid = grid3
		}

		i0 := rng.IntN(len(tierOrder))
		warmup := int64(tr % 4) // 0..3
		split := int64(numDays)
		if warmup >= split-1 {
			warmup = 0
		}
		windows := config.Windows{Start: 0, TrainStart: warmup, Split: split, End: int64(numDays)}

		ds := &aggregate.Dataset{
			Objects: []*aggregate.Object{obj},
			Config:  aggregate.Config{StartDay: 0, NDays: int64(numDays)},
		}

		optSummary := viterbi.SolveDataset(ds, cm, tierOrder, warmup, split, i0)
		optCost := optSummary.TotalCost

		tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, i0, alpha, grid, 0, windows, 100000)
		if err != nil {
			t.Fatalf("BuildAlphaTables: %v", err)
		}

		if !useT3 {
			for k0 := 0; k0 < len(grid); k0++ {
				k := []int{k0}
				trainMetrics := tables.Train.EvaluateWindow(k, cm)
				if optCost > trainMetrics.Total+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT (%.6f) > Table (%.6f)", tr, k0, optCost, trainMetrics.Total)
				}

				th := []float64{grid[k0]}
				evalTrain, _, err := fast.Evaluate(ds, cm, tierOrder, i0, alpha, th, 0, windows)
				if err != nil {
					t.Fatalf("Evaluate: %v", err)
				}
				if optCost > evalTrain.Total+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT (%.6f) > Evaluate (%.6f)", tr, k0, optCost, evalTrain.Total)
				}

				// Check Layer B
				basePol := policy.Policy{
					EWMAAlpha: alpha,
					Tiers: []policy.Tier{
						{StorageClass: tiers2[0], MinScore: grid[k0]},
						{StorageClass: tiers2[1], MinScore: 0.0},
					},
					DeferDays:          1,
					MaxEvalHorizonDays: 365,
				}
				cfg := fullsim.SimulationConfig{
					CostModel:           cm,
					BasePolicy:          basePol,
					WarmupDays:          warmup,
					SplitDay:            split,
					InitialStorageClass: tierOrder[i0],
				}
				cand := fullsim.Candidate{
					Alpha:              alpha,
					Theta:              []float64{grid[k0], 0.0},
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
					t.Fatalf("tr %d T=2 k0 %d: OPT (%.6f) > Layer B (%.6f)", tr, k0, optCost, layerBCost)
				}
			}
		} else {
			for i := 0; i < len(grid); i++ {
				for j := 0; j < len(grid); j++ {
					if i <= j {
						continue
					}
					k := []int{i, j}
					trainMetrics := tables.Train.EvaluateWindow(k, cm)
					if optCost > trainMetrics.Total+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT (%.6f) > Table (%.6f)", tr, i, j, optCost, trainMetrics.Total)
					}

					th := []float64{grid[i], grid[j]}
					evalTrain, _, err := fast.Evaluate(ds, cm, tierOrder, i0, alpha, th, 0, windows)
					if err != nil {
						t.Fatalf("Evaluate: %v", err)
					}
					if optCost > evalTrain.Total+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT (%.6f) > Evaluate (%.6f)", tr, i, j, optCost, evalTrain.Total)
					}

					// Check Layer B
					basePol := policy.Policy{
						EWMAAlpha: alpha,
						Tiers: []policy.Tier{
							{StorageClass: tiers3[0], MinScore: grid[i]},
							{StorageClass: tiers3[1], MinScore: grid[j]},
							{StorageClass: tiers3[2], MinScore: 0.0},
						},
						DeferDays:          1,
						MaxEvalHorizonDays: 365,
					}
					cfg := fullsim.SimulationConfig{
						CostModel:           cm,
						BasePolicy:          basePol,
						WarmupDays:          warmup,
						SplitDay:            split,
						InitialStorageClass: tierOrder[i0],
					}
					cand := fullsim.Candidate{
						Alpha:              alpha,
						Theta:              []float64{grid[i], grid[j], 0.0},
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
						t.Fatalf("tr %d T=3 k (%d,%d): OPT (%.6f) > Layer B (%.6f)", tr, i, j, optCost, layerBCost)
					}
				}
			}
		}
	}
}
