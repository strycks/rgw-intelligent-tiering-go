// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Token bucket rate limiter for scheduler job dispatch.
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §4, §4.1; docs/PLANS/agent-backoff/FIX_v1.md §3.1
// Key Invariant: ABI6: in-memory dispatch guards only; agent does not write State or Schedule Store for backoff.
// Boundary: In-memory dispatch guards; no RADOS or transitiond I/O.

package dispatch

import (
	"context"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
)

// SleepFunc sleeps d or returns ctx.Err() early. Production: timer + select on ctx.Done().
type SleepFunc func(ctx context.Context, d time.Duration) error

// JitterFunc returns a value in [0, 1]. Production: rand.Float64 from a per-instance *rand.Rand seeded with time.
type JitterFunc func() float64

// RealSleep sleeps for duration d using a timer, aborting early if ctx is done.
func RealSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Limiter implements a token bucket rate limiter for job dispatching.
// Invariant: ABI6: A, B, C are in-memory only; agent does not write State or Schedule Store for backoff.
type Limiter struct {
	mu         sync.Mutex
	ratePerSec int
	tokens     float64
	lastRefill time.Time
	clk        clock.Clock
	sleep      SleepFunc
}

// NewLimiter creates a new Limiter. Returns nil if ratePerSec <= 0.
func NewLimiter(ratePerSec int, clk clock.Clock, sleep SleepFunc) *Limiter {
	if ratePerSec <= 0 {
		return nil
	}
	if clk == nil {
		clk = clock.NewRealClock()
	}
	if sleep == nil {
		sleep = RealSleep
	}
	return &Limiter{
		ratePerSec: ratePerSec,
		tokens:     float64(ratePerSec),
		lastRefill: clk.Now(),
		clk:        clk,
		sleep:      sleep,
	}
}

// Wait waits for a token. Context error before taking a token returns ctx.Err()
// and leaves the bucket unchanged; slept is true once sleep has been called.
func (l *Limiter) Wait(ctx context.Context) (slept bool, err error) {
	if l == nil {
		return false, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return slept, err
		}

		l.mu.Lock()
		now := l.clk.Now()
		elapsed := now.Sub(l.lastRefill)
		if elapsed > 0 {
			l.tokens += elapsed.Seconds() * float64(l.ratePerSec)
			if l.tokens > float64(l.ratePerSec) {
				l.tokens = float64(l.ratePerSec)
			}
			l.lastRefill = now
		}

		if l.tokens >= 1.0 {
			l.tokens -= 1.0
			l.mu.Unlock()
			return slept, nil
		}

		needed := 1.0 - l.tokens
		dur := time.Duration(float64(time.Second) * needed / float64(l.ratePerSec))
		if dur <= 0 {
			dur = time.Millisecond
		}
		l.mu.Unlock()

		slept = true
		if err := l.sleep(ctx, dur); err != nil {
			return slept, err
		}
	}
}
