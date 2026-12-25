// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: In-memory exponential backoff holdoff for dropped object keys.
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §4, §4.3
// Key Invariant: ABI6: in-memory dispatch guards only; agent does not write State or Schedule Store for backoff.
// Boundary: In-memory dispatch guards; no RADOS or transitiond I/O.

package dispatch

import (
	"math/rand"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/observability"
)

// HoldoffConfig holds configuration for key holdoff.
type HoldoffConfig struct {
	BaseMs     int
	MaxMs      int
	MaxEntries int
}

type holdoffEntry struct {
	fails     int
	notBefore uint64
}

// Holdoff implements exponential backoff holdoff per object key.
// Invariant: ABI6: A, B, C are in-memory only; agent does not write State or Schedule Store for backoff.
type Holdoff struct {
	mu      sync.Mutex
	cfg     HoldoffConfig
	entries map[string]*holdoffEntry
	jitter  JitterFunc
	m       *observability.Metrics
}

// NewHoldoff creates a new Holdoff tracker. Returns nil if MaxEntries <= 0.
func NewHoldoff(cfg HoldoffConfig, jitter JitterFunc, m *observability.Metrics) *Holdoff {
	if cfg.MaxEntries <= 0 {
		return nil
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
	return &Holdoff{
		cfg:     cfg,
		entries: make(map[string]*holdoffEntry),
		jitter:  jitter,
		m:       m,
	}
}

func computeHoldoffDuration(baseMs, maxMs, fails int) int {
	if fails-1 >= 30 {
		return maxMs
	}
	shift := uint(fails - 1)
	val := baseMs << shift
	if val < 0 || val > maxMs {
		return maxMs
	}
	return val
}

// Blocked returns true if key exists and nowMs is before not_before.
func (h *Holdoff) Blocked(key string, nowMs uint64) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.entries[key]
	if !ok {
		return false
	}
	return nowMs < entry.notBefore
}

// Fail records a drop failure for key, doubling backoff up to MaxMs.
func (h *Holdoff) Fail(key string, nowMs uint64) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	entry, ok := h.entries[key]
	if !ok {
		if len(h.entries) >= h.cfg.MaxEntries {
			for k, v := range h.entries {
				if nowMs >= v.notBefore+uint64(h.cfg.MaxMs) {
					delete(h.entries, k)
				}
			}
			if len(h.entries) >= h.cfg.MaxEntries {
				if h.m != nil {
					h.m.IncHoldoffFull()
				}
				return
			}
		}
		entry = &holdoffEntry{fails: 0}
		h.entries[key] = entry
	}

	entry.fails++
	d := computeHoldoffDuration(h.cfg.BaseMs, h.cfg.MaxMs, entry.fails)
	j := h.jitter()
	durMs := uint64(float64(d) * (0.5 + 0.5*j))
	entry.notBefore = nowMs + durMs

	if h.m != nil {
		h.m.SetHoldoffEntries(len(h.entries))
	}
}

// Clear removes holdoff state for key.
func (h *Holdoff) Clear(key string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.entries[key]; ok {
		delete(h.entries, key)
		if h.m != nil {
			h.m.SetHoldoffEntries(len(h.entries))
		}
	}
}

// Len returns the number of active entries in holdoff.
func (h *Holdoff) Len() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.entries)
}
