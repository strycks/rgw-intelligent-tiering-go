// SPDX-License-Identifier: LGPL-2.1-or-later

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

// TestU_VIT_03 verifies that OPT <= Layer A cost and Layer B cost for all grid candidates across random traces per FIX_v3 §9.2.
// Spec: §9.2 U-VIT-03.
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
		numDays := 8 + rng.IntN(8) // 8..15
		obj := makeRandomObject("obj", numDays, rng)
		alpha := 0.1 + rng.Float64()*0.6

		useT3 := (tr%2 == 1)
		tierOrder := tiers2
		grid := grid2
		if useT3 {
			tierOrder = tiers3
			grid = grid3
		}

		i0 := 0
		warmup := int64(rng.IntN(4)) // {0..3}
		split := warmup + (int64(numDays)-warmup)/2
		if split-warmup < 2 {
			t.Fatalf("tr %d: split - warmup < 2: %d", tr, split-warmup)
		}
		if int64(numDays)-split < 2 {
			t.Fatalf("tr %d: numDays - split < 2: %d", tr, int64(numDays)-split)
		}

		windows := config.Windows{Start: 0, TrainStart: warmup, Split: split, End: int64(numDays)}

		ds := &aggregate.Dataset{
			Objects: []*aggregate.Object{obj},
			Config:  aggregate.Config{StartDay: 0, NDays: int64(numDays)},
		}

		optTrainCost := viterbi.SolveDataset(ds, cm, tierOrder, warmup, split, i0).TotalCost
		optTestCost := viterbi.SolveDataset(ds, cm, tierOrder, split, int64(numDays), i0).TotalCost

		tables, err := fast.BuildAlphaTables(ds, cm, tierOrder, i0, alpha, grid, 0, windows, 100000)
		if err != nil {
			t.Fatalf("BuildAlphaTables: %v", err)
		}

		if !useT3 {
			for k0 := 0; k0 < len(grid); k0++ {
				k := []int{k0}
				trainMetrics := tables.Train.EvaluateWindow(k, cm)
				if optTrainCost > trainMetrics.Total+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT Train (%.6f) > Table (%.6f)", tr, k0, optTrainCost, trainMetrics.Total)
				}
				testMetrics := tables.Test.EvaluateWindow(k, cm)
				if optTestCost > testMetrics.Total+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT Test (%.6f) > Table (%.6f)", tr, k0, optTestCost, testMetrics.Total)
				}

				th := []float64{grid[k0]}
				evalTrain, evalTest, err := fast.Evaluate(ds, cm, tierOrder, i0, alpha, th, 0, windows)
				if err != nil {
					t.Fatalf("Evaluate: %v", err)
				}
				if optTrainCost > evalTrain.Total+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT Train (%.6f) > Evaluate (%.6f)", tr, k0, optTrainCost, evalTrain.Total)
				}
				if optTestCost > evalTest.Total+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT Test (%.6f) > Evaluate (%.6f)", tr, k0, optTestCost, evalTest.Total)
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
				layerBTrainCost := resB.Train.StorageCost + resB.Train.AccessCost + resB.Train.MoveCost
				if optTrainCost > layerBTrainCost+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT Train (%.6f) > Layer B (%.6f)", tr, k0, optTrainCost, layerBTrainCost)
				}
				layerBTestCost := resB.Test.StorageCost + resB.Test.AccessCost + resB.Test.MoveCost
				if optTestCost > layerBTestCost+1e-9 {
					t.Fatalf("tr %d T=2 k0 %d: OPT Test (%.6f) > Layer B (%.6f)", tr, k0, optTestCost, layerBTestCost)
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
					if optTrainCost > trainMetrics.Total+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT Train (%.6f) > Table (%.6f)", tr, i, j, optTrainCost, trainMetrics.Total)
					}
					testMetrics := tables.Test.EvaluateWindow(k, cm)
					if optTestCost > testMetrics.Total+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT Test (%.6f) > Table (%.6f)", tr, i, j, optTestCost, testMetrics.Total)
					}

					th := []float64{grid[i], grid[j]}
					evalTrain, evalTest, err := fast.Evaluate(ds, cm, tierOrder, i0, alpha, th, 0, windows)
					if err != nil {
						t.Fatalf("Evaluate: %v", err)
					}
					if optTrainCost > evalTrain.Total+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT Train (%.6f) > Evaluate (%.6f)", tr, i, j, optTrainCost, evalTrain.Total)
					}
					if optTestCost > evalTest.Total+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT Test (%.6f) > Evaluate (%.6f)", tr, i, j, optTestCost, evalTest.Total)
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
					layerBTrainCost := resB.Train.StorageCost + resB.Train.AccessCost + resB.Train.MoveCost
					if optTrainCost > layerBTrainCost+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT Train (%.6f) > Layer B (%.6f)", tr, i, j, optTrainCost, layerBTrainCost)
					}
					layerBTestCost := resB.Test.StorageCost + resB.Test.AccessCost + resB.Test.MoveCost
					if optTestCost > layerBTestCost+1e-9 {
						t.Fatalf("tr %d T=3 k (%d,%d): OPT Test (%.6f) > Layer B (%.6f)", tr, i, j, optTestCost, layerBTestCost)
					}
				}
			}
		}
	}
}
