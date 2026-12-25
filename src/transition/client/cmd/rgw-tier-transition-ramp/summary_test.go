// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"math"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

func TestPercentile(t *testing.T) {
	// n = 0
	_, ok0 := percentile(nil, 50)
	if ok0 {
		t.Fatalf("expected ok=false for n=0")
	}

	// n = 1
	d1 := []time.Duration{42 * time.Millisecond}
	p50_1, ok1 := percentile(d1, 50)
	if !ok1 || p50_1 != 42*time.Millisecond {
		t.Fatalf("expected 42ms for n=1, got %v", p50_1)
	}

	// n = 100 with values 1ms..100ms
	d100 := make([]time.Duration, 100)
	for i := 0; i < 100; i++ {
		d100[i] = time.Duration(i+1) * time.Millisecond
	}

	// nearest-rank: idx = ceil(p/100 * 100) - 1
	// p50: ceil(50) - 1 = 49 -> 50ms
	p50, ok := percentile(d100, 50)
	if !ok || p50 != 50*time.Millisecond {
		t.Fatalf("expected p50=50ms, got %v", p50)
	}

	// p95: ceil(95) - 1 = 94 -> 95ms
	p95, ok := percentile(d100, 95)
	if !ok || p95 != 95*time.Millisecond {
		t.Fatalf("expected p95=95ms, got %v", p95)
	}

	// p99: ceil(99) - 1 = 98 -> 99ms
	p99, ok := percentile(d100, 99)
	if !ok || p99 != 99*time.Millisecond {
		t.Fatalf("expected p99=99ms, got %v", p99)
	}
}

func TestAggregateMixed(t *testing.T) {
	results := []itemResult{
		{
			Final:              "COMPLETED",
			TransitionAttempts: 1,
			CompletedBytes:     1048576,
			Latency:            10 * time.Millisecond,
			AttemptLatencies:   []time.Duration{10 * time.Millisecond},
			AttemptOutcomes:    []protocol.Outcome{protocol.OutcomeCompleted},
		},
		{
			Final:              "ALREADY_IN_TARGET",
			TransitionAttempts: 1,
			Latency:            5 * time.Millisecond,
			AttemptLatencies:   []time.Duration{5 * time.Millisecond},
			AttemptOutcomes:    []protocol.Outcome{protocol.OutcomeAlreadyInTarget},
		},
		{
			Final:              "STALE",
			TransitionAttempts: 1,
			Latency:            6 * time.Millisecond,
			AttemptLatencies:   []time.Duration{6 * time.Millisecond},
			AttemptOutcomes:    []protocol.Outcome{protocol.OutcomeStale},
		},
		{
			Final:              "NOT_FOUND",
			TransitionAttempts: 1,
			Latency:            4 * time.Millisecond,
			AttemptLatencies:   []time.Duration{4 * time.Millisecond},
			AttemptOutcomes:    []protocol.Outcome{protocol.OutcomeNotFound},
		},
		{
			Final:                     "TRANSPORT_EXHAUSTED",
			TransitionAttempts:        11,
			TransportErrorsTransition: 11,
			Latency:                   50 * time.Millisecond,
		},
	}

	s := aggregate(results, 100*time.Millisecond)

	totalFinal := 0
	for _, v := range s.ItemsByFinal {
		totalFinal += v
	}

	if totalFinal != s.ItemsTotal {
		t.Fatalf("expected totalFinal == items_total (%d == %d)", totalFinal, s.ItemsTotal)
	}
	if s.ItemsTotal != 5 {
		t.Fatalf("expected items_total == 5, got %d", s.ItemsTotal)
	}
	if s.CompletedLogicalBytes != 1048576 {
		t.Fatalf("expected completed bytes 1048576, got %d", s.CompletedLogicalBytes)
	}
	if math.Abs(s.CompletedObjectsPerSec-10.0) > 0.01 {
		t.Fatalf("expected completed_objects_per_sec=10.0, got %f", s.CompletedObjectsPerSec)
	}
}
