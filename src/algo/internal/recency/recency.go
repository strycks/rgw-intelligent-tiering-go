// SPDX-License-Identifier: LGPL-2.1-or-later

// Package recency implements the recency baseline (AWS S3 Intelligent-Tiering style).
// Spec reference: docs/PLANS/algo-recency/PLAN_v1.md §2, §3.1
// Key Invariant: Independent fixed recency baseline with demotion at idle_days and next-day promotion.
// Boundary: Pure replay over aggregate.Dataset; does not alter agent state or schedule.

package recency

import (
	"fmt"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

var DefaultIdleDays = []int64{30, 90}

const DefaultMinObjectSizeBytes int64 = 131072

type Config struct {
	IdleDays           []int64
	MinObjectSizeBytes int64
}

// Validate checks recency parameters against PLAN_v1 §2.1.
func (c Config) Validate(nTiers int) error {
	if nTiers < 2 {
		return fmt.Errorf("number of tiers must be >= 2, got %d", nTiers)
	}
	if len(c.IdleDays) != nTiers-1 {
		return fmt.Errorf("idle_days length %d != nTiers-1 (%d)", len(c.IdleDays), nTiers-1)
	}
	if c.MinObjectSizeBytes < 0 {
		return fmt.Errorf("min_object_size_bytes cannot be negative (%d)", c.MinObjectSizeBytes)
	}
	for i, d := range c.IdleDays {
		if d < 2 || d > 36500 {
			return fmt.Errorf("idle_days[%d] = %d out of valid range [2, 36500]", i, d)
		}
		if i > 0 && d <= c.IdleDays[i-1] {
			return fmt.Errorf("idle_days not strictly increasing at index %d: %d <= %d", i, d, c.IdleDays[i-1])
		}
	}
	return nil
}

// DesiredTier returns the tier index for a given idle duration per §2.2.
func DesiredTier(idle int64, idleDays []int64) int {
	want := 0
	for _, d := range idleDays {
		if idle >= d {
			want++
		}
	}
	return want
}

// Result holds computed metrics from the recency replay.
type Result struct {
	Train             artifact.WindowMetrics
	Test              artifact.WindowMetrics
	Transitions       map[string]int64
	FinalTierFraction []float64
	ByClass           map[string]artifact.ClassWindowMetrics
}

type accWindow struct {
	storage float64
	access  float64
	move    float64
	y       int64
	lat     float64
	cold    []int64
	trans   map[string]int64
}

func newAccWindow(nTiers int) *accWindow {
	return &accWindow{
		cold:  make([]int64, nTiers),
		trans: make(map[string]int64),
	}
}

func (acc *accWindow) finish(nTiers int) artifact.WindowMetrics {
	total := acc.storage + acc.access + acc.move
	cold := make([]float64, nTiers-1)
	meanLat := 0.0
	if acc.y > 0 {
		meanLat = acc.lat / float64(acc.y)
		for j := 1; j < nTiers; j++ {
			cold[j-1] = float64(acc.cold[j]) / float64(acc.y)
		}
	}
	return artifact.WindowMetrics{
		Total:           total,
		Storage:         acc.storage,
		Access:          acc.access,
		Move:            acc.move,
		Eval:            0.0,
		ColdAccessRatio: cold,
		MeanLatencyMs:   meanLat,
		Transitions:     acc.trans,
		EvalJobs:        0,
		TierFraction:    nil,
		RatioToOpt:      nil,
	}
}

// Run executes the recency replay on the dataset per PLAN_v1 §2.2–§2.3.
func Run(ds *aggregate.Dataset, cm *cost.Model, tiers []string, i0 int, cfg Config, w config.Windows) (*Result, error) {
	if ds == nil {
		return nil, fmt.Errorf("dataset cannot be nil")
	}
	if cm == nil {
		return nil, fmt.Errorf("cost model cannot be nil")
	}
	nTiers := len(tiers)
	if err := cfg.Validate(nTiers); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	if i0 < 0 || i0 >= nTiers {
		return nil, fmt.Errorf("initial tier index %d out of bounds [0, %d)", i0, nTiers)
	}
	for _, t := range tiers {
		if _, ok := cm.Tiers[t]; !ok {
			return nil, fmt.Errorf("tier %q not found in cost model", t)
		}
	}

	aggTrain := newAccWindow(nTiers)
	aggTest := newAccWindow(nTiers)

	type classWindows struct {
		train *accWindow
		test  *accWindow
	}
	byClassAcc := make(map[string]*classWindows)

	totalTransitions := make(map[string]int64)
	finalCounts := make([]int64, nTiers)
	var livingCount int64

	for _, obj := range ds.Objects {
		cls := obj.Class
		if cls == "" {
			cls = "unlabeled"
		}
		cw, ok := byClassAcc[cls]
		if !ok {
			cw = &classWindows{
				train: newAccWindow(nTiers),
				test:  newAccWindow(nTiers),
			}
			byClassAcc[cls] = cw
		}

		c := obj.CreateDay
		e := obj.EndDay
		limit := e
		if limit > w.End {
			limit = w.End
		}

		cur := i0
		last := c
		accIdx := 0

		for d := c; d < limit; d++ {
			isTrain := d >= w.TrainStart && d < w.Split
			isTest := d >= w.Split && d < w.End

			// 1. Decision at start of day
			if d > c && obj.Size >= cfg.MinObjectSizeBytes {
				idle := d - last
				want := DesiredTier(idle, cfg.IdleDays)
				if want != cur {
					pair := tiers[cur] + "->" + tiers[want]
					totalTransitions[pair]++
					if isTrain || isTest {
						mc := cm.MoveCost(obj.Size, tiers[cur], tiers[want])
						if isTrain {
							aggTrain.move += mc
							aggTrain.trans[pair]++
							cw.train.move += mc
							cw.train.trans[pair]++
						} else {
							aggTest.move += mc
							aggTest.trans[pair]++
							cw.test.move += mc
							cw.test.trans[pair]++
						}
					}
					cur = want
				}
			}

			// Lookup access y(d)
			for accIdx < len(obj.Accesses) && obj.Accesses[accIdx].Day < d {
				accIdx++
			}
			var y uint32
			if accIdx < len(obj.Accesses) && obj.Accesses[accIdx].Day == d {
				y = obj.Accesses[accIdx].Count
				accIdx++
			}

			// 2 & 3. Storage and access costs
			if isTrain || isTest {
				sc := cm.StorageCost(obj.Size, tiers[cur])
				ac := cm.AccessCost(obj.Size, tiers[cur], y)
				lat := float64(y) * float64(cm.Tiers[tiers[cur]].LatencyMs)

				targetAgg := aggTrain
				targetCls := cw.train
				if isTest {
					targetAgg = aggTest
					targetCls = cw.test
				}

				targetAgg.storage += sc
				targetAgg.access += ac
				targetAgg.y += int64(y)
				targetAgg.lat += lat

				targetCls.storage += sc
				targetCls.access += ac
				targetCls.y += int64(y)
				targetCls.lat += lat

				for j := 1; j < nTiers; j++ {
					if cur >= j {
						targetAgg.cold[j] += int64(y)
						targetCls.cold[j] += int64(y)
					}
				}
			}

			// 4. Update last access
			if y > 0 {
				last = d
			}
		}

		if obj.EndDay >= w.End {
			livingCount++
			finalCounts[cur]++
		}
	}

	finalFrac := make([]float64, nTiers)
	if livingCount > 0 {
		for i := 0; i < nTiers; i++ {
			finalFrac[i] = float64(finalCounts[i]) / float64(livingCount)
		}
	}

	byClass := make(map[string]artifact.ClassWindowMetrics, len(byClassAcc))
	for cls, cw := range byClassAcc {
		byClass[cls] = artifact.ClassWindowMetrics{
			Train: cw.train.finish(nTiers),
			Test:  cw.test.finish(nTiers),
		}
	}

	return &Result{
		Train:             aggTrain.finish(nTiers),
		Test:              aggTest.finish(nTiers),
		Transitions:       totalTransitions,
		FinalTierFraction: finalFrac,
		ByClass:           byClass,
	}, nil
}
