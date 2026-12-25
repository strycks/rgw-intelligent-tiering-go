// SPDX-License-Identifier: LGPL-2.1-or-later

// Package fast tests EWMA step equivalence, lazy updates, and boundary conditions.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11.1, §14.2, docs/PLANS/algo/FIX_v2.md §10.2
// Key Invariant: A1: Identical discrete EWMA update values between daily loop and closed-form intervals.
// Boundary: Unit tests for EWMA score progression and production replay alignment.

package fast_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/fast"
)

// TestU_EW_01 verifies that daily replay score via fast.ReplayObjectAlpha equals exact ewma.Update sequence across 200 random datasets per FIX_v2 §10.2.
func TestU_EW_01(t *testing.T) {
	rng := rand.New(rand.NewPCG(1234, 5678))

	for i := 0; i < 200; i++ {
		alpha := 0.01 + rng.Float64()*0.98
		days := int64(5 + rng.IntN(25))

		// Random access counts per day, with y_0 >= 1 (L2)
		counts := make([]uint32, days)
		counts[0] = uint32(1 + rng.IntN(5))
		for d := int64(1); d < days; d++ {
			if rng.Float64() < 0.4 {
				counts[d] = uint32(1 + rng.IntN(10))
			}
		}

		var accesses []aggregate.DayCount
		for d, c := range counts {
			if c > 0 {
				accesses = append(accesses, aggregate.DayCount{Day: int64(d), Count: c})
			}
		}

		obj := &aggregate.Object{
			ID:        fmt.Sprintf("obj_%d", i),
			Index:     int32(i),
			Class:     "decay",
			CreateDay: 0,
			EndDay:    days,
			Size:      4096,
			Accesses:  accesses,
		}

		// Calculate ground truth scores using ewma.Update directly
		expectedScores := make([]float64, days)
		prevScore := 0.0
		for d := int64(0); d < days; d++ {
			sc, err := ewma.Update(prevScore, int64(counts[d]), 1, alpha)
			if err != nil {
				t.Fatalf("dataset %d day %d ewma.Update failed: %v", i, d, err)
			}
			expectedScores[d] = sc
			prevScore = sc
		}

		// Production path: fast.ReplayObjectAlpha
		fullRecs, _, _, _ := fast.ReplayObjectAlpha(obj, alpha, 0, 0, days, days, 0)

		if len(fullRecs) != int(days-1) {
			t.Fatalf("dataset %d: expected %d records, got %d", i, days-1, len(fullRecs))
		}

		for idx, rec := range fullRecs {
			expected := expectedScores[rec.Day-1]
			if rec.Score != expected {
				t.Fatalf("dataset %d record %d (day %d): rec.Score (%.17g) != expected (%.17g)",
					i, idx, rec.Day, rec.Score, expected)
			}
		}
	}
}

// TestU_EW_02 verifies that daily update with Y=0 matches lazy jump with k=gap within 1e-12.
func TestU_EW_02(t *testing.T) {
	rng := rand.New(rand.NewPCG(999, 888))

	for i := 0; i < 100; i++ {
		alpha := 0.01 + rng.Float64()*0.9
		startScore := 1.0 + rng.Float64()*100.0
		gap := int64(2 + rng.IntN(30))

		// Daily step with Y=0
		dailyScore := startScore
		for d := int64(0); d < gap; d++ {
			dailyScore, _ = ewma.Update(dailyScore, 0, 1, alpha)
		}

		// Single lazy jump with k=gap
		lazyScore, _ := ewma.Update(startScore, 0, gap, alpha)

		relErr := math.Abs(dailyScore-lazyScore) / dailyScore
		if relErr > 1e-12 {
			t.Errorf("gap %d alpha %.4f: relErr %.4e exceeds 1e-12 (daily=%.12f, lazy=%.12f)",
				gap, alpha, relErr, dailyScore, lazyScore)
		}
	}
}
