// SPDX-License-Identifier: LGPL-2.1-or-later

// Package clock provides abstraction for system and virtual time in rgw-tiering-agent.
// Spec: docs/PLANS/agent/PLAN_v1.md §4.1, §5.3
// Invariant: System time is monotonic or UTC; fake clock transitions are thread-safe.
// Boundary: Does not calculate day boundaries or scale intervals; pure time abstraction.

package clock

import (
	"sync"
	"time"
)

// Clock provides current time interface.
type Clock interface {
	Now() time.Time
}

// RealClock implements Clock using system wall-clock time in UTC.
type RealClock struct{}

func NewRealClock() *RealClock {
	return &RealClock{}
}

func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// FakeClock implements Clock for deterministic testing.
type FakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

func NewFakeClock(t time.Time) *FakeClock {
	return &FakeClock{now: t.UTC()}
}

func (f *FakeClock) Now() time.Time {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.now
}

func (f *FakeClock) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = t.UTC()
}

func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}
