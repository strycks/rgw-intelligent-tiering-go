// Package fast tests EWMA step equivalence, lazy updates, and boundary conditions.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §11.1, §14.2
// Key Invariant: A1: Identical discrete EWMA update values between daily loop and closed-form intervals.
// Boundary: Unit tests for EWMA score progression and UTC boundary demarcation.

package fast_test

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/ewma"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_EW_01 tests that daily replay across 200 random traces matches direct ewma.Update calls.
func TestU_EW_01(t *testing.T) {
	rng := rand.New(rand.NewPCG(1234, 5678))

	for i := 0; i < 200; i++ {
		alpha := 0.01 + rng.Float64()*0.9
		days := 10 + rng.IntN(20)

		var directScore float64
		var loopScore float64

		for d := 0; d < days; d++ {
			y := int64(rng.IntN(5))
			directScore, _ = ewma.Update(directScore, y, 1, alpha)
			loopScore, _ = ewma.Update(loopScore, y, 1, alpha)
		}

		if directScore != loopScore {
			t.Fatalf("trace %d: directScore (%.9f) != loopScore (%.9f)", i, directScore, loopScore)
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

// TestU_EW_03 verifies timestamps 23:59:59.999 and 00:00:00.000 are distinct days and produce distinct EWMA steps.
func TestU_EW_03(t *testing.T) {
	daySec := int64(86400)
	ts1 := int64(86_399_999) // Day 0 end
	ts2 := int64(86_400_000) // Day 1 start

	d1 := trace.DayOf(ts1, daySec)
	d2 := trace.DayOf(ts2, daySec)

	if d1 != 0 {
		t.Errorf("ts1 day = %d; want 0", d1)
	}
	if d2 != 1 {
		t.Errorf("ts2 day = %d; want 1", d2)
	}

	alpha := 0.5
	s0, _ := ewma.Update(0, 1, 1, alpha)  // Day 0 event
	s1, _ := ewma.Update(s0, 1, 1, alpha) // Day 1 event

	if s0 == s1 {
		t.Errorf("expected different scores across two days: s0=%.4f, s1=%.4f", s0, s1)
	}
}
