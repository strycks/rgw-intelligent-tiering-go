// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for DropLogLimiter and DropSummary logging (U-AB-23, U-AB-24).
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §7.2, §9.1.
// Key Invariant: Enforces strict drop count thresholds, alphabetical summary flush, and key ordering in JSON.
// Boundary: In-memory observability tests.

package observability

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// U-AB-23: DropLogLimiter full 2: 5 drop reason a, 1 drop reason b ->
// Allow a: true, true, false, false, false; b: true;
// Flush = [{a,2,3},{b,1,0}] sorted; second Flush empty;
// full 0 -> all Allow false; job_log_suppressed=3.
func TestU_AB_23(t *testing.T) {
	m := NewMetrics()
	limiter := NewDropLogLimiter(60000, 2, m)

	// Reason "a" 5 times
	expectedA := []bool{true, true, false, false, false}
	for i, exp := range expectedA {
		got := limiter.Allow("a")
		if got != exp {
			t.Fatalf("Allow(a) call %d: expected %v, got %v", i+1, exp, got)
		}
	}

	// Reason "b" 1 time
	if !limiter.Allow("b") {
		t.Fatal("Allow(b) expected true")
	}

	// Flush sorted by reason: [{a, 2, 3}, {b, 1, 0}]
	summaries := limiter.Flush()
	if len(summaries) != 2 {
		t.Fatalf("expected 2 summaries, got %d", len(summaries))
	}

	if summaries[0].DropReason != "a" || summaries[0].Logged != 2 || summaries[0].Suppressed != 3 {
		t.Fatalf("expected summary 0 {a, 2, 3}, got %+v", summaries[0])
	}
	if summaries[1].DropReason != "b" || summaries[1].Logged != 1 || summaries[1].Suppressed != 0 {
		t.Fatalf("expected summary 1 {b, 1, 0}, got %+v", summaries[1])
	}

	// Second flush is empty
	second := limiter.Flush()
	if len(second) != 0 {
		t.Fatalf("expected second flush empty, got %d entries", len(second))
	}

	// Metrics: job_log_suppressed should be 3
	snap := m.Snapshot(0, 0)
	if snap.JobLogSuppressed != 3 {
		t.Fatalf("expected job_log_suppressed=3, got %d", snap.JobLogSuppressed)
	}

	// full 0 -> all Allow false
	limiter0 := NewDropLogLimiter(60000, 0, m)
	if limiter0.Allow("c") {
		t.Fatal("full 0: expected Allow(c) false")
	}
	if limiter0.Allow("d") {
		t.Fatal("full 0: expected Allow(d) false")
	}
}

// U-AB-24: JSON: drop_summary line has keys in order ts, event, level, drop_reason, interval_ms, logged, suppressed;
// event=drop_summary, level=warn; job log has drop_detail at end.
func TestU_AB_24(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf)

	// 1. DropSummary serialization and key order
	s := DropSummary{
		Ts:         "2026-03-29T10:00:00Z",
		Event:      "drop_summary",
		Level:      "warn",
		DropReason: "discover_rpc",
		IntervalMs: 60000,
		Logged:     5,
		Suppressed: 25,
	}

	if err := logger.DropSummary(s); err != nil {
		t.Fatalf("logger.DropSummary failed: %v", err)
	}

	line := strings.TrimSpace(buf.String())

	var smap map[string]any
	if err := json.Unmarshal([]byte(line), &smap); err != nil {
		t.Fatalf("unmarshal drop_summary failed: %v", err)
	}

	if smap["event"] != "drop_summary" {
		t.Fatalf("expected event=drop_summary, got %v", smap["event"])
	}
	if smap["level"] != "warn" {
		t.Fatalf("expected level=warn, got %v", smap["level"])
	}

	expectedOrder := []string{
		`"ts":`,
		`"event":`,
		`"level":`,
		`"drop_reason":`,
		`"interval_ms":`,
		`"logged":`,
		`"suppressed":`,
	}
	lastIdx := -1
	for _, key := range expectedOrder {
		idx := strings.Index(line, key)
		if idx == -1 {
			t.Fatalf("key %s missing in %s", key, line)
		}
		if idx <= lastIdx {
			t.Fatalf("key %s out of order at index %d (previous was %d) in %s", key, idx, lastIdx, line)
		}
		lastIdx = idx
	}

	// 2. JobLog has drop_detail at the end
	buf.Reset()
	jl := JobLog{
		Event:      "job",
		DropReason: "discover_rpc",
		Result:     "dropped",
		DropDetail: "dial connection refused",
	}
	if err := logger.Job(jl); err != nil {
		t.Fatalf("logger.Job failed: %v", err)
	}

	jline := strings.TrimSpace(buf.String())
	idxDropDetail := strings.Index(jline, `"drop_detail":`)
	if idxDropDetail == -1 {
		t.Fatalf("drop_detail missing in %s", jline)
	}

	// Verify no other key occurs after drop_detail
	afterDropDetail := jline[idxDropDetail:]
	// Must only have "drop_detail":"..."}
	if strings.Contains(afterDropDetail, `,"`) {
		t.Fatalf("drop_detail must be the last field in JobLog, but found subsequent fields: %s", afterDropDetail)
	}
}
