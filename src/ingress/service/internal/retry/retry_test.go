// SPDX-License-Identifier: LGPL-2.1-or-later

package retry

import (
	"context"
	"math"
	"math/rand"
	"testing"
	"time"
)

func TestRetryBudget_Attempts(t *testing.T) {
	b := NewRetryBudget(3, 5*time.Second, 10*time.Millisecond, 100*time.Millisecond)
	if !b.CanAttempt() {
		t.Fatal("expected CanAttempt to be true initially")
	}

	b.RecordAttempt() // 1
	if !b.CanAttempt() {
		t.Fatal("expected CanAttempt to be true at 1")
	}

	b.RecordAttempt() // 2
	if !b.CanAttempt() {
		t.Fatal("expected CanAttempt to be true at 2")
	}

	b.RecordAttempt() // 3
	if b.CanAttempt() {
		t.Fatal("expected CanAttempt to be false at 3")
	}
}

func TestRetryBudget_ElapsedExhausted(t *testing.T) {
	b := NewRetryBudget(10, 20*time.Millisecond, 10*time.Millisecond, 100*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	if b.CanAttempt() {
		t.Fatal("expected CanAttempt to be false after elapsed duration")
	}
	if b.Remaining() != 0 {
		t.Fatalf("expected 0 remaining, got %v", b.Remaining())
	}
}

func TestRetryBudget_NoSleepWhenExhausted(t *testing.T) {
	b := NewRetryBudget(1, 1*time.Second, 10*time.Millisecond, 100*time.Millisecond)
	b.RecordAttempt() // exhausted

	ctx := context.Background()
	rng := rand.New(rand.NewSource(1))
	if b.Sleep(ctx, rng) {
		t.Fatal("Sleep should return false when budget exhausted")
	}
}

func TestRetryBudget_ContextCancellation(t *testing.T) {
	b := NewRetryBudget(5, 5*time.Second, 500*time.Millisecond, 1*time.Second)
	b.RecordAttempt()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // pre-canceled

	rng := rand.New(rand.NewSource(1))
	if b.Sleep(ctx, rng) {
		t.Fatal("Sleep should return false when context is canceled")
	}
}

func TestRetryBudget_DoublingWithCapNoOverflow(t *testing.T) {
	// Huge base and attempts near math.MaxInt64
	base := 1 * time.Second
	max := 5 * time.Second
	b := NewRetryBudget(100, 1*time.Hour, base, max)

	// Simulate 60 attempts
	for i := 0; i < 60; i++ {
		b.RecordAttempt()
	}

	// Sleep should not panic or produce negative backoff
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	rng := rand.New(rand.NewSource(42))
	b.Sleep(ctx, rng) // will hit ctx timeout safely
}

func TestRetryBudget_JitterOverflowSafety(t *testing.T) {
	// Section 28.4:
	// Verify jitter does not overflow at intermediate multiplication (e.g. cur*6)
	// when cur is near math.MaxInt64 or 4e18 ns.
	testCases := []struct {
		name       string
		base       time.Duration
		maxBackoff time.Duration
		elapsed    time.Duration
		remaining  time.Duration
		useNilRNG  bool
	}{
		{
			name:       "ordinary 100ms",
			base:       100 * time.Millisecond,
			maxBackoff: 500 * time.Millisecond,
			remaining:  10 * time.Second,
			useNilRNG:  false,
		},
		{
			name:       "base 4e18 ns",
			base:       4_000_000_000_000_000_000 * time.Nanosecond,
			maxBackoff: time.Duration(math.MaxInt64),
			remaining:  time.Duration(math.MaxInt64),
			useNilRNG:  false,
		},
		{
			name:       "base near MaxInt64",
			base:       time.Duration(math.MaxInt64 - 1000),
			maxBackoff: time.Duration(math.MaxInt64),
			remaining:  time.Duration(math.MaxInt64),
			useNilRNG:  false,
		},
		{
			name:       "nil RNG deterministic",
			base:       100 * time.Millisecond,
			maxBackoff: 500 * time.Millisecond,
			remaining:  10 * time.Second,
			useNilRNG:  true,
		},
		{
			name:       "remaining very small",
			base:       100 * time.Millisecond,
			maxBackoff: 500 * time.Millisecond,
			remaining:  5 * time.Millisecond,
			useNilRNG:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			b := NewRetryBudget(10, tc.remaining, tc.base, tc.maxBackoff)
			b.RecordAttempt()

			var rng *rand.Rand
			if !tc.useNilRNG {
				rng = rand.New(rand.NewSource(12345))
			}

			for seed := int64(1); seed <= 10; seed++ {
				if !tc.useNilRNG {
					rng = rand.New(rand.NewSource(seed))
				}
				delay := b.NextDelay(rng)

				if delay < 0 {
					t.Fatalf("delay must not be negative, got %v", delay)
				}
				if delay > tc.maxBackoff {
					t.Fatalf("delay %v exceeds maxBackoff %v", delay, tc.maxBackoff)
				}
				if delay > tc.remaining {
					t.Fatalf("delay %v exceeds remaining %v", delay, tc.remaining)
				}
			}
		})
	}
}

func TestSaturatingAdd(t *testing.T) {
	cases := []struct {
		a, b, want uint64
	}{
		{0, 0, 0},
		{10, 20, 30},
		{math.MaxUint64, 0, math.MaxUint64},
		{math.MaxUint64, 1, math.MaxUint64},
		{math.MaxUint64 - 10, 11, math.MaxUint64},
		{math.MaxUint64 - 10, 5, math.MaxUint64 - 5},
	}

	for _, tc := range cases {
		got := SaturatingAdd(tc.a, tc.b)
		if got != tc.want {
			t.Errorf("SaturatingAdd(%d, %d) = %d; want %d", tc.a, tc.b, got, tc.want)
		}
	}
}
