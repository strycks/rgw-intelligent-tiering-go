// SPDX-License-Identifier: LGPL-2.1-or-later

package retry

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"
)

// ErrBudgetExhausted indicates that attempt count or elapsed duration has exceeded configured limits.
var ErrBudgetExhausted = errors.New("retry budget exhausted")

// RetryBudget manages attempt counts and monotonic elapsed time limits for bounded retries (sections 26.1, 27.1, 27.5).
type RetryBudget struct {
	maxAttempts int
	maxElapsed  time.Duration
	baseBackoff time.Duration
	maxBackoff  time.Duration
	startTime   time.Time
	attempts    int
}

// NewRetryBudget initializes a budget using monotonic time.
func NewRetryBudget(maxAttempts int, maxElapsed, baseBackoff, maxBackoff time.Duration) *RetryBudget {
	return &RetryBudget{
		maxAttempts: maxAttempts,
		maxElapsed:  maxElapsed,
		baseBackoff: baseBackoff,
		maxBackoff:  maxBackoff,
		startTime:   time.Now(),
		attempts:    0,
	}
}

// CanAttempt returns true if the budget has not exhausted attempts or elapsed duration.
func (b *RetryBudget) CanAttempt() bool {
	if b.attempts >= b.maxAttempts {
		return false
	}
	if time.Since(b.startTime) >= b.maxElapsed {
		return false
	}
	return true
}

// RecordAttempt increments the attempt counter.
func (b *RetryBudget) RecordAttempt() {
	b.attempts++
}

// Attempts returns the count of completed attempts.
func (b *RetryBudget) Attempts() int {
	return b.attempts
}

// Elapsed returns the duration elapsed since budget creation using monotonic clock.
func (b *RetryBudget) Elapsed() time.Duration {
	return time.Since(b.startTime)
}

// Remaining returns remaining duration in the elapsed budget.
func (b *RetryBudget) Remaining() time.Duration {
	rem := b.maxElapsed - time.Since(b.startTime)
	if rem < 0 {
		return 0
	}
	return rem
}

// NextDelay computes the jittered backoff duration for the next retry attempt (sections 26.1, 27.5).
// Invariants:
// 1. Returns 0 immediately if budget is already exhausted or attempt count is reached.
// 2. Safe exponential doubling without integer overflow: cap applied before shift/multiply.
// 3. Clamped to [0, min(maxBackoff, remaining)].
func (b *RetryBudget) NextDelay(rng *rand.Rand) time.Duration {
	if !b.CanAttempt() {
		return 0
	}

	remaining := b.Remaining()
	if remaining <= 0 {
		return 0
	}

	// Safe exponential doubling with pre-cap (section 27.5)
	// Never calculate base * (1 << attempt) blindly to prevent int64 overflow.
	shift := b.attempts - 1
	if shift < 0 {
		shift = 0
	}

	cur := b.baseBackoff
	capVal := b.maxBackoff
	if cur > capVal {
		cur = capVal
	}

	for i := 0; i < shift; i++ {
		if cur >= capVal || cur > capVal/2 {
			cur = capVal
			break
		}
		cur = cur * 2
	}

	// Safe integer jitter calculation avoiding cur*6 intermediate overflow (section 28.4)
	spread := cur / 5
	lo := cur - spread

	var hi time.Duration
	if time.Duration(math.MaxInt64)-cur < spread {
		hi = time.Duration(math.MaxInt64)
	} else {
		hi = cur + spread
	}

	if hi > remaining {
		hi = remaining
	}
	if hi > b.maxBackoff {
		hi = b.maxBackoff
	}
	if lo > hi {
		lo = hi
	}
	if lo < 0 {
		lo = 0
	}

	if rng == nil || hi <= lo {
		return lo
	}

	span := int64(hi - lo)
	if span <= 0 {
		return lo
	}
	if span == math.MaxInt64 {
		return lo + time.Duration(rng.Int63())
	}
	return lo + time.Duration(rng.Int63n(span+1))
}

// Sleep executes a context-aware jittered backoff before the next attempt (sections 26.1, 27.5).
func (b *RetryBudget) Sleep(ctx context.Context, rng *rand.Rand) bool {
	if ctx.Err() != nil {
		return false
	}
	if !b.CanAttempt() {
		return false
	}
	delay := b.NextDelay(rng)
	if delay <= 0 {
		return ctx.Err() == nil
	}

	select {
	case <-time.After(delay):
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// SaturatingAdd performs addition of two uint64 values clamped to math.MaxUint64 without overflow.
func SaturatingAdd(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}
