// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Dropped job log summarization to prevent retry storm log fill.
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §7, §7.2
// Key Invariant: ABI4: each dropped job is logged once or counted once in suppressed; ABI5: non-dropped jobs always logged in full.
// Boundary: In-memory log rate limiting and aggregation.

package observability

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// DropSummary represents aggregated count of dropped jobs for a reason.
type DropSummary struct {
	Ts         string `json:"ts"`
	Event      string `json:"event"`
	Level      string `json:"level"`
	DropReason string `json:"drop_reason"`
	IntervalMs int64  `json:"interval_ms"`
	Logged     uint64 `json:"logged"`
	Suppressed uint64 `json:"suppressed"`
}

type reasonCounters struct {
	logged     uint64
	suppressed uint64
}

// DropLogLimiter summarizes repetitive dropped job logs across intervals.
// Invariant: ABI4: Each dropped job in run mode is logged once or counted once in suppressed.
type DropLogLimiter struct {
	mu              sync.Mutex
	intervalMs      int
	fullPerInterval int
	m               *Metrics
	counts          map[string]*reasonCounters
}

// NewDropLogLimiter creates a new limiter for dropped job logs.
func NewDropLogLimiter(intervalMs, fullPerInterval int, m *Metrics) *DropLogLimiter {
	return &DropLogLimiter{
		intervalMs:      intervalMs,
		fullPerInterval: fullPerInterval,
		m:               m,
		counts:          make(map[string]*reasonCounters),
	}
}

// Allow records an occurrence of dropped reason and returns true if it should be fully logged.
func (d *DropLogLimiter) Allow(reason string) bool {
	if d == nil {
		return true
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	c, ok := d.counts[reason]
	if !ok {
		c = &reasonCounters{}
		d.counts[reason] = c
	}

	if c.logged < uint64(d.fullPerInterval) {
		c.logged++
		return true
	}
	c.suppressed++
	if d.m != nil {
		d.m.IncJobLogSuppressed()
	}
	return false
}

// Flush returns summaries for all reasons with counts > 0, sorted by drop_reason, and resets counts.
func (d *DropLogLimiter) Flush() []DropSummary {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if len(d.counts) == 0 {
		return nil
	}

	reasons := make([]string, 0, len(d.counts))
	for r, c := range d.counts {
		if c.logged > 0 || c.suppressed > 0 {
			reasons = append(reasons, r)
		}
	}
	sort.Strings(reasons)

	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	res := make([]DropSummary, 0, len(reasons))
	for _, r := range reasons {
		c := d.counts[r]
		res = append(res, DropSummary{
			Ts:         nowStr,
			Event:      "drop_summary",
			Level:      "warn",
			DropReason: r,
			IntervalMs: int64(d.intervalMs),
			Logged:     c.logged,
			Suppressed: c.suppressed,
		})
	}
	d.counts = make(map[string]*reasonCounters)
	return res
}

// IntervalMs returns the configured interval in milliseconds.
func (d *DropLogLimiter) IntervalMs() int {
	if d == nil {
		return 60000
	}
	return d.intervalMs
}

// DropSummary writes a drop summary JSON line to the logger output.
func (l *Logger) DropSummary(s DropSummary) error {
	if s.Ts == "" {
		s.Ts = time.Now().UTC().Format(time.RFC3339Nano)
	}
	s.Event = "drop_summary"
	s.Level = "warn"
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = fmt.Fprintf(l.w, "%s\n", data)
	return err
}
