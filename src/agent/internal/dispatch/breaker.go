// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Circuit breaker for transitiond RPC availability.
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §4, §4.2; docs/PLANS/agent-backoff/FIX_v1.md §3.2
// Key Invariant: ABI6: in-memory dispatch guards only; agent does not write State or Schedule Store for backoff.
// Boundary: In-memory dispatch guards; no RADOS or transitiond I/O.

package dispatch

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
)

// BreakerConfig holds configuration for the circuit breaker.
type BreakerConfig struct {
	Failures   int
	OpenBaseMs int
	OpenMaxMs  int
}

type breakerState int

const (
	stateClosed breakerState = iota
	stateOpen
	stateProbing
)

// Breaker tracks consecutive transitiond failures and halts dispatch during outages.
// Invariant: ABI6: A, B, C are in-memory only; agent does not write State or Schedule Store for backoff.
type Breaker struct {
	mu        sync.Mutex
	cfg       BreakerConfig
	state     breakerState
	consec    int
	opens     int
	openUntil time.Time
	clk       clock.Clock
	sleep     SleepFunc
	jitter    JitterFunc
	m         *observability.Metrics
}

// NewBreaker creates a new Breaker. Returns nil if Failures <= 0.
func NewBreaker(cfg BreakerConfig, clk clock.Clock, sleep SleepFunc, jitter JitterFunc, m *observability.Metrics) *Breaker {
	if cfg.Failures <= 0 {
		return nil
	}
	if clk == nil {
		clk = clock.NewRealClock()
	}
	if sleep == nil {
		sleep = RealSleep
	}
	if jitter == nil {
		r := rand.New(rand.NewSource(time.Now().UnixNano()))
		var rmu sync.Mutex
		jitter = func() float64 {
			rmu.Lock()
			defer rmu.Unlock()
			return r.Float64()
		}
	}
	return &Breaker{
		cfg:    cfg,
		state:  stateClosed,
		clk:    clk,
		sleep:  sleep,
		jitter: jitter,
		m:      m,
	}
}

func computeOpenDuration(baseMs, maxMs, opens int) int {
	if opens-1 >= 30 {
		return maxMs
	}
	shift := uint(opens - 1)
	val := baseMs << shift
	if val < 0 || val > maxMs {
		return maxMs
	}
	return val
}

// IsOpen returns true if breaker is open and open_until has not passed.
func (b *Breaker) IsOpen() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == stateOpen {
		now := b.clk.Now()
		if now.Before(b.openUntil) {
			return true
		}
		b.state = stateProbing
		if b.m != nil {
			b.m.SetBreakerOpen(false)
		}
	}
	return false
}

// WaitClosed returns immediately if closed/probing, or sleeps until open_until and re-checks.
func (b *Breaker) WaitClosed(ctx context.Context) error {
	if b == nil {
		return nil
	}
	for {
		b.mu.Lock()
		if b.state != stateOpen {
			b.mu.Unlock()
			return nil
		}
		now := b.clk.Now()
		if !now.Before(b.openUntil) {
			b.state = stateProbing
			if b.m != nil {
				b.m.SetBreakerOpen(false)
			}
			b.mu.Unlock()
			return nil
		}
		dur := b.openUntil.Sub(now)
		b.mu.Unlock()

		if err := ctx.Err(); err != nil {
			return err
		}
		if err := b.sleep(ctx, dur); err != nil {
			return err
		}
	}
}

// RecordSuccess records a successful transitiond RPC, closing the breaker and resetting counts.
func (b *Breaker) RecordSuccess() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = stateClosed
	b.consec = 0
	b.opens = 0
	if b.m != nil {
		b.m.SetBreakerOpen(false)
	}
}

// RecordFailure records a failed transitiond RPC, potentially opening the breaker.
func (b *Breaker) RecordFailure() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	// A failure reported while open is ignored, even after open_until has passed;
	// only IsOpen and WaitClosed move an expired open breaker to probing (PLAN_v1 §4.2).
	if b.state == stateOpen {
		return
	}

	switch b.state {
	case stateClosed:
		b.consec++
		if b.consec >= b.cfg.Failures {
			b.state = stateOpen
			b.opens = 1
			b.consec = 0
			d := computeOpenDuration(b.cfg.OpenBaseMs, b.cfg.OpenMaxMs, b.opens)
			j := b.jitter()
			openDur := time.Duration(float64(d) * (0.5 + 0.5*j) * float64(time.Millisecond))
			b.openUntil = b.clk.Now().Add(openDur)
			if b.m != nil {
				b.m.IncBreakerOpens()
				b.m.SetBreakerOpen(true)
			}
		}
	case stateProbing:
		b.state = stateOpen
		b.opens++
		d := computeOpenDuration(b.cfg.OpenBaseMs, b.cfg.OpenMaxMs, b.opens)
		j := b.jitter()
		openDur := time.Duration(float64(d) * (0.5 + 0.5*j) * float64(time.Millisecond))
		b.openUntil = b.clk.Now().Add(openDur)
		if b.m != nil {
			b.m.IncBreakerOpens()
			b.m.SetBreakerOpen(true)
		}
	}
}
