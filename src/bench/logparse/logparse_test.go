// SPDX-License-Identifier: LGPL-2.1-or-later

package logparse

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// U-07: logparse | Split timestamp/payload;
// agent/transitiond grouped by event;
// ingress INGRESS_METRICS → ingress_metrics;
// a line that does not match → unparsable with its line number;
// a line longer than 64 KiB parses.
func TestU07_LogParseFormat(t *testing.T) {
	// 1. Agent line
	agentLine := `2026-10-08T12:00:00.123456789Z {"event":"job","level":"info","path":"cold_to_glacier","result":"committed","key_hex":"616263","duration_ms":15}`
	entry, unparsable := ParseLogLine(agentLine, "agent", 1)
	if unparsable != nil {
		t.Fatalf("unexpected unparsable for agent: %+v", unparsable)
	}
	if entry.Event != "job" {
		t.Errorf("expected event 'job', got %q", entry.Event)
	}
	if entry.Payload["path"] != "cold_to_glacier" {
		t.Errorf("expected path 'cold_to_glacier', got %v", entry.Payload["path"])
	}
	expectedTs := time.Date(2026, 10, 8, 12, 0, 0, 123456789, time.UTC)
	if !entry.Timestamp.Equal(expectedTs) {
		t.Errorf("timestamp mismatch: got %v, want %v", entry.Timestamp, expectedTs)
	}

	// 2. Transitiond line
	transLine := `2026-10-08T12:00:01.000000000Z {"event":"metrics","outcome_completed":42,"requests_timed_out":0}`
	entry, unparsable = ParseLogLine(transLine, "transitiond", 2)
	if unparsable != nil {
		t.Fatalf("unexpected unparsable for transitiond: %+v", unparsable)
	}
	if entry.Event != "metrics" {
		t.Errorf("expected event 'metrics', got %q", entry.Event)
	}

	// 3. Ingress line
	ingressLine := `2026-10-08T12:00:02.000000000Z [2026-10-08T12:00:02Z] INGRESS_METRICS: {"received_packets":100,"valid_events":95,"worker_queue_drop":0}`
	entry, unparsable = ParseLogLine(ingressLine, "ingress", 3)
	if unparsable != nil {
		t.Fatalf("unexpected unparsable for ingress: %+v", unparsable)
	}
	if entry.Event != "ingress_metrics" {
		t.Errorf("expected event 'ingress_metrics', got %q", entry.Event)
	}
	if entry.Payload["valid_events"].(float64) != 95 {
		t.Errorf("expected valid_events 95, got %v", entry.Payload["valid_events"])
	}

	// 4. Unparsable lines (do not panic!)
	badLines := []string{
		"not_a_timestamp",
		"2026-10-08T12:00:00Z not valid json",
		"2026-10-08T12:00:00Z {\"no_event_field\": true}",
		"2026-10-08T12:00:00Z [2026-10-08T12:00:02Z] BAD_PREFIX: {}",
	}

	for i, bad := range badLines {
		entry, unparsable := ParseLogLine(bad, "agent", i+10)
		if entry != nil {
			t.Errorf("expected entry to be nil for bad line %q, got: %+v", bad, entry)
		}
		if unparsable == nil {
			t.Errorf("expected unparsable for bad line %q, got nil", bad)
		} else if unparsable.LineNum != i+10 {
			t.Errorf("expected line num %d, got %d", i+10, unparsable.LineNum)
		}
	}

	// 5. Line longer than 64 KiB
	largePayload := strings.Repeat("A", 70*1024) // 70 KiB
	largeLine := fmt.Sprintf(`2026-10-08T12:00:03.000000000Z {"event":"large","data":"%s"}`, largePayload)
	res, err := ParseReader(strings.NewReader(largeLine), "agent")
	if err != nil {
		t.Fatalf("failed to parse reader with > 64 KiB line: %v", err)
	}
	if len(res.Entries) != 1 || res.Entries[0].Event != "large" {
		t.Fatalf("expected 1 large entry parsed, got %d entries, %d unparsable", len(res.Entries), len(res.Unparsable))
	}
	if len(res.Entries[0].Payload["data"].(string)) != 70*1024 {
		t.Errorf("expected data length 70 KiB, got %d", len(res.Entries[0].Payload["data"].(string)))
	}
}

// U-08: logparse | Fixture copied from the source format (PLAN_v1 §1.1 item 5)
// parses the right fields event, ts, key_hex, path, result, target, queue_len, outcome_completed.
func TestU08_SourceLogFixtures(t *testing.T) {
	// 1. Agent JobLog from src/agent/internal/observability/observability.go
	agentJob := `2026-10-08T14:30:00.000000000Z {"ts":"2026-10-08T14:30:00Z","event":"job","level":"info","tenant":"","bucket_instance":"b1.1","shard_version":1,"shard":0,"key_hex":"66696c6531","day":10,"today":10,"path":"tier_glacier","result":"committed","drop_reason":"","discover_outcome":"ok","transition_outcome":"ok","target":"GLACIER","blocked_reason":"","revived":false,"hint_moved":false,"entry_deleted":false,"state_deleted":false,"counters_deleted":0,"duration_ms":25}`
	res, err := ParseReader(strings.NewReader(agentJob), "agent")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res.Unparsable) != 0 || len(res.Entries) != 1 {
		t.Fatalf("expected 1 parsed entry, 0 unparsable; got entries=%d, unparsable=%d", len(res.Entries), len(res.Unparsable))
	}
	e := res.Entries[0]
	// Assertions for required fields: event, ts, key_hex, path, result, target
	if e.Event != "job" {
		t.Errorf("expected event 'job', got %q", e.Event)
	}
	if e.Payload["ts"] != "2026-10-08T14:30:00Z" {
		t.Errorf("expected ts '2026-10-08T14:30:00Z', got %v", e.Payload["ts"])
	}
	if e.Payload["key_hex"] != "66696c6531" {
		t.Errorf("expected key_hex '66696c6531', got %v", e.Payload["key_hex"])
	}
	if e.Payload["path"] != "tier_glacier" {
		t.Errorf("expected path 'tier_glacier', got %v", e.Payload["path"])
	}
	if e.Payload["result"] != "committed" {
		t.Errorf("expected result 'committed', got %v", e.Payload["result"])
	}
	if e.Payload["target"] != "GLACIER" {
		t.Errorf("expected target 'GLACIER', got %v", e.Payload["target"])
	}

	// 2. Ingress metrics from src/ingress/service/internal/observability/observability.go
	ingressLog := `2026-10-08T14:30:10.000000000Z [2026-10-08T14:30:10Z] INGRESS_METRICS: {"received_packets":500,"valid_events":500,"worker_queue_drop":0,"active_limit_drop":0,"delta_overflow_drop":0,"handoff_retry_exhausted":0,"dropped_delta_handoff":0,"dropped_deltas_blocked_bucket":0,"dropped_delta_control":0,"dropped_deltas_deleted_bucket":0,"read_retry_exhausted":0,"dropped_delta_read":0,"set_conflict_retry_exhausted":0,"dropped_delta_conflict":0}`
	resIng, err := ParseReader(strings.NewReader(ingressLog), "ingress")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resIng.Entries) != 1 || len(resIng.Unparsable) != 0 {
		t.Fatalf("expected 1 parsed entry, 0 unparsable; got entries=%d, unparsable=%d", len(resIng.Entries), len(resIng.Unparsable))
	}
	ingEntry := resIng.Entries[0]
	if ingEntry.Payload["valid_events"].(float64) != 500 {
		t.Errorf("expected valid_events 500, got %v", ingEntry.Payload["valid_events"])
	}
	if ingEntry.Payload["worker_queue_drop"].(float64) != 0 {
		t.Errorf("expected worker_queue_drop 0, got %v", ingEntry.Payload["worker_queue_drop"])
	}

	// 3. Transitiond metrics from src/transition/daemon/metrics.cc with queue_len and outcome_completed
	transLog := `2026-10-08T14:30:20.000000000Z {"event":"metrics","outcome_completed":100,"queue_len":15,"outcome_skipped":5,"outcome_failed":0,"requests_timed_out":0,"log_records_dropped":0,"log_write_errors":0}`
	resTrans, err := ParseReader(strings.NewReader(transLog), "transitiond")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(resTrans.Entries) != 1 || len(resTrans.Unparsable) != 0 {
		t.Fatalf("expected 1 parsed entry, 0 unparsable; got entries=%d, unparsable=%d", len(resTrans.Entries), len(resTrans.Unparsable))
	}
	transEntry := resTrans.Entries[0]
	// Assertions for required fields: queue_len, outcome_completed
	if transEntry.Payload["queue_len"].(float64) != 15 {
		t.Errorf("expected queue_len 15, got %v", transEntry.Payload["queue_len"])
	}
	if transEntry.Payload["outcome_completed"].(float64) != 100 {
		t.Errorf("expected outcome_completed 100, got %v", transEntry.Payload["outcome_completed"])
	}
}
