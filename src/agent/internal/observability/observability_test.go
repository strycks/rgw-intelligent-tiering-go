// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for observability log format and metrics (U-OBS-01).
// Spec reference: PLAN_v1.md section 15.1, section 15.2, section 21.1 (U-OBS-01); docs/PLANS/sched-recon/PLAN_v1.md §4.4, §8.1 (U-SR-11); docs/PLANS/agent-backoff/PLAN_v1.md §5.2, §8; docs/PLANS/sched-scale/PLAN_v1.md §5.2, §8.
// Key Invariant: JSON keys match exact specified ordering; key_hex correctly encodes raw bytes including 0xFF.
// Boundary: In-memory serialization tests.

package observability

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

var expectedJobLogKeys = []string{
	"ts",
	"event",
	"level",
	"tenant",
	"bucket_instance",
	"shard_version",
	"shard",
	"key_hex",
	"day",
	"today",
	"path",
	"result",
	"drop_reason",
	"discover_outcome",
	"transition_outcome",
	"target",
	"blocked_reason",
	"revived",
	"hint_moved",
	"entry_deleted",
	"state_deleted",
	"counters_deleted",
	"gen_before",
	"gen_after",
	"score_before",
	"score_after",
	"delta",
	"k",
	"next_eval_day",
	"duration_ms",
	"lease_requeued",
	"lane_wait_ms",
	"drop_detail",
}

var expectedMetricsSnapshotKeys = []string{
	"ts",
	"event",
	"queue_len",
	"inflight",
	"passes",
	"jobs_pushed",
	"jobs_done",
	"path_defer_pending",
	"path_k0",
	"path_recalc",
	"path_transition",
	"path_resume",
	"path_tombstone",
	"path_dropped",
	"result_committed",
	"result_conflict",
	"result_deferred",
	"result_dropped",
	"outcome_COMPLETED",
	"outcome_ALREADY_IN_TARGET",
	"outcome_STALE",
	"outcome_NOT_FOUND",
	"outcome_BUSY",
	"outcome_OVERLOADED",
	"outcome_RETRYABLE",
	"outcome_UNKNOWN",
	"outcome_INVALID_REQUEST",
	"outcome_UNSUPPORTED",
	"outcome_INTERNAL_ERROR",
	"outcome_SHUTTING_DOWN",
	"oid_unparsed",
	"list_error",
	"schedule_oid_removed",
	"entry_delete_error",
	"rados_permanent",
	"path_no_data",
	"path_gc_wait",
	"path_gc",
	"path_bucket_deleted",
	"gc_state_deleted",
	"gc_counter_deleted",
	"gc_counter_conflict",
	"bucket_marked_deleted",
	"pending_cache_hit",
	"transition_requeued",
	"transition_lane_queued",
	"transition_lane_active",
	"schedule_oid_listings",
	"schedule_due_oids",
	"discover_rpc_calls",
	"breaker_open",
	"breaker_opens",
	"breaker_rejected",
	"holdoff_skipped",
	"holdoff_entries",
	"holdoff_full",
	"dispatch_throttled",
	"job_log_suppressed",
	"schedule_oid_foreign",
	"schedule_reap_enqueued",
	"schedule_reap_queue_full",
	"schedule_reap_version_mismatch",
	"schedule_reap_errors",
	"schedule_reap_pending",
}

func extractJSONKeysInOrder(t *testing.T, data []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		t.Fatalf("expected '{', got %v (err: %v)", tok, err)
	}

	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("error reading token: %v", err)
		}
		key, ok := tok.(string)
		if !ok {
			t.Fatalf("expected string key, got %v", tok)
		}
		keys = append(keys, key)

		// Read value to advance token stream
		var val interface{}
		if err := dec.Decode(&val); err != nil {
			t.Fatalf("error decoding value for key %s: %v", key, err)
		}
	}
	return keys
}

func TestU_OBS_01(t *testing.T) {
	// Raw key with 0xFF byte (versioned object key representation)
	rawKey := "photo.jpg\xffversion-123"
	hexKey := KeyToHex(rawKey)
	expectedHex := "70686f746f2e6a7067ff76657273696f6e2d313233"
	if hexKey != expectedHex {
		t.Fatalf("expected key_hex %s, got %s", expectedHex, hexKey)
	}

	genBefore := uint64(2)
	genAfter := uint64(3)
	scoreBefore := 1.0
	scoreAfter := 0.5
	delta := int64(0)
	k := int64(1)
	nextEvalDay := int64(29000003)

	job := JobLog{
		Ts:                "2026-09-27T00:00:00.123456789Z",
		Event:             "job",
		Tenant:            "mytenant",
		BucketInstance:    "bucket1.1234",
		ShardVersion:      0,
		Shard:             7,
		KeyHex:            hexKey,
		Day:               29000000,
		Today:             29000001,
		Path:              "recalc",
		Result:            "committed",
		DropReason:        "",
		DiscoverOutcome:   "DISCOVERED",
		TransitionOutcome: "",
		Target:            "",
		BlockedReason:     "",
		Revived:           false,
		HintMoved:         false,
		EntryDeleted:      true,
		GenBefore:         &genBefore,
		GenAfter:          &genAfter,
		ScoreBefore:       &scoreBefore,
		ScoreAfter:        &scoreAfter,
		Delta:             &delta,
		K:                 &k,
		NextEvalDay:       &nextEvalDay,
		DurationMs:        12,
	}

	var buf bytes.Buffer
	if err := LogJobTo(&buf, job); err != nil {
		t.Fatalf("LogJobTo failed: %v", err)
	}

	keys := extractJSONKeysInOrder(t, buf.Bytes())
	if !reflect.DeepEqual(keys, expectedJobLogKeys) {
		t.Fatalf("keys ordering mismatch:\nexpected: %v\ngot:      %v", expectedJobLogKeys, keys)
	}
}

func TestMetricsSnapshot(t *testing.T) {
	m := NewMetrics()
	m.IncPasses()
	m.IncJobsPushed()
	m.IncJobsDone()
	m.IncPath("recalc")
	m.IncResult("committed")
	m.IncOutcome("COMPLETED")

	var buf bytes.Buffer
	if err := LogMetricsTo(&buf, m, 5, 2); err != nil {
		t.Fatalf("LogMetricsTo failed: %v", err)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
		t.Fatalf("failed to unmarshal metrics JSON: %v", err)
	}

	if parsed["event"] != "metrics" {
		t.Fatalf("expected event=metrics, got %v", parsed["event"])
	}
	if parsed["queue_len"] != float64(5) {
		t.Fatalf("expected queue_len=5, got %v", parsed["queue_len"])
	}
	if parsed["inflight"] != float64(2) {
		t.Fatalf("expected inflight=2, got %v", parsed["inflight"])
	}
	if parsed["passes"] != float64(1) {
		t.Fatalf("expected passes=1, got %v", parsed["passes"])
	}
	if parsed["path_recalc"] != float64(1) {
		t.Fatalf("expected path_recalc=1, got %v", parsed["path_recalc"])
	}
	if parsed["result_committed"] != float64(1) {
		t.Fatalf("expected result_committed=1, got %v", parsed["result_committed"])
	}
	if parsed["outcome_COMPLETED"] != float64(1) {
		t.Fatalf("expected outcome_COMPLETED=1, got %v", parsed["outcome_COMPLETED"])
	}
}

func TestU_OBS_02(t *testing.T) {
	// Table-driven test for section 5.9(f) level calculation and serialization order
	cases := []struct {
		name      string
		job       JobLog
		deleteKey bool
		wantLevel string
	}{
		{
			name: "error on rados_permanent",
			job: JobLog{
				DropReason: "rados_permanent",
				Result:     "dropped",
			},
			wantLevel: "error",
		},
		{
			name: "error on UNSUPPORTED",
			job: JobLog{
				TransitionOutcome: "UNSUPPORTED",
				Result:            "dropped",
			},
			wantLevel: "error",
		},
		{
			name: "error on INVALID_REQUEST",
			job: JobLog{
				TransitionOutcome: "INVALID_REQUEST",
				Result:            "dropped",
			},
			wantLevel: "error",
		},
		{
			name: "error on INTERNAL_ERROR",
			job: JobLog{
				TransitionOutcome: "INTERNAL_ERROR",
				Result:            "dropped",
			},
			wantLevel: "error",
		},
		{
			name: "warn on other dropped",
			job: JobLog{
				DropReason: "score_invalid",
				Result:     "dropped",
			},
			wantLevel: "warn",
		},
		{
			name: "warn on unknown_storage_class",
			job: JobLog{
				BlockedReason: "unknown_storage_class",
				Result:        "committed",
			},
			wantLevel: "warn",
		},
		{
			name: "warn on deleteKeyErr",
			job: JobLog{
				Result: "committed",
			},
			deleteKey: true,
			wantLevel: "warn",
		},
		{
			name: "info on normal committed",
			job: JobLog{
				Result: "committed",
			},
			wantLevel: "info",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lvl := JobLogLevel(tc.job.DropReason, tc.job.TransitionOutcome, tc.job.BlockedReason, tc.job.Result, tc.deleteKey)
			if lvl != tc.wantLevel {
				t.Fatalf("JobLogLevel returned %q, want %q", lvl, tc.wantLevel)
			}

			tc.job.Level = lvl
			var buf bytes.Buffer
			logger := NewLogger(&buf)
			if err := logger.Job(tc.job); err != nil {
				t.Fatalf("logger.Job failed: %v", err)
			}

			keys := extractJSONKeysInOrder(t, buf.Bytes())
			if !reflect.DeepEqual(keys, expectedJobLogKeys) {
				t.Fatalf("keys ordering mismatch:\nexpected: %v\ngot:      %v", expectedJobLogKeys, keys)
			}

			var parsed map[string]interface{}
			if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			if parsed["level"] != tc.wantLevel {
				t.Fatalf("expected level=%q, got %q", tc.wantLevel, parsed["level"])
			}
		})
	}
}

func TestU_OBS_03(t *testing.T) {
	expectedDiagKeys := []string{
		"ts",
		"event",
		"level",
		"component",
		"op",
		"oid",
		"key_hex",
		"error",
	}

	diag := DiagLog{
		Ts:        "2026-09-27T00:00:00.123456789Z",
		Event:     "diag",
		Level:     "warn",
		Component: "scheduler",
		Op:        "read_page",
		Oid:       "1.tenant.b1.0.7",
		KeyHex:    "",
		Error:     "test read error",
	}

	var buf bytes.Buffer
	logger := NewLogger(&buf)
	if err := logger.Diag(diag); err != nil {
		t.Fatalf("logger.Diag failed: %v", err)
	}

	keys := extractJSONKeysInOrder(t, buf.Bytes())
	if !reflect.DeepEqual(keys, expectedDiagKeys) {
		t.Fatalf("diag keys ordering mismatch:\nexpected: %v\ngot:      %v", expectedDiagKeys, keys)
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &parsed); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if parsed["event"] != "diag" {
		t.Fatalf("expected event=diag, got %v", parsed["event"])
	}
	if parsed["level"] != "warn" {
		t.Fatalf("expected level=warn, got %v", parsed["level"])
	}
	if parsed["component"] != "scheduler" {
		t.Fatalf("expected component=scheduler, got %v", parsed["component"])
	}
	if parsed["op"] != "read_page" {
		t.Fatalf("expected op=read_page, got %v", parsed["op"])
	}
	if parsed["oid"] != "1.tenant.b1.0.7" {
		t.Fatalf("expected oid=1.tenant.b1.0.7, got %v", parsed["oid"])
	}
	if parsed["error"] != "test read error" {
		t.Fatalf("expected error='test read error', got %v", parsed["error"])
	}
}

// U-OBS-04: Marshal JobLog and MetricsSnapshot
// Assert: JobLog key ordering places state_deleted, counters_deleted right after entry_deleted;
// snapshot has 8 new keys from section 10.8 with exact names in exact trailing order
func TestU_OBS_04(t *testing.T) {
	// 1. JobLog keys ordering
	job := JobLog{
		Ts:              "2026-09-29T00:00:00Z",
		Event:           "job",
		EntryDeleted:    true,
		StateDeleted:    true,
		CountersDeleted: 1,
	}
	var buf bytes.Buffer
	if err := LogJobTo(&buf, job); err != nil {
		t.Fatalf("LogJobTo failed: %v", err)
	}
	keys := extractJSONKeysInOrder(t, buf.Bytes())
	if !reflect.DeepEqual(keys, expectedJobLogKeys) {
		t.Fatalf("job keys mismatch:\nexpected: %v\ngot:      %v", expectedJobLogKeys, keys)
	}

	// Verify position of state_deleted and counters_deleted right after entry_deleted
	entryIdx := -1
	stateIdx := -1
	countersIdx := -1
	for i, k := range keys {
		switch k {
		case "entry_deleted":
			entryIdx = i
		case "state_deleted":
			stateIdx = i
		case "counters_deleted":
			countersIdx = i
		}
	}
	if entryIdx < 0 || stateIdx != entryIdx+1 || countersIdx != entryIdx+2 {
		t.Fatalf("expected state_deleted at %d and counters_deleted at %d after entry_deleted at %d", entryIdx+1, entryIdx+2, entryIdx)
	}

	// 2. MetricsSnapshot keys ordering
	m := NewMetrics()
	m.IncPath("no_data")
	m.IncPath("gc_wait")
	m.IncPath("gc")
	m.IncPath("bucket_deleted")
	m.IncGCStateDeleted()
	m.AddGCCounterDeleted(5)
	m.IncGCCounterConflict()
	m.IncBucketMarkedDeleted()

	snap := m.Snapshot(1, 2)
	snapData, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("failed to marshal MetricsSnapshot: %v", err)
	}
	snapKeys := extractJSONKeysInOrder(t, snapData)

	if !reflect.DeepEqual(snapKeys, expectedMetricsSnapshotKeys) {
		t.Fatalf("metrics snapshot keys mismatch:\nexpected: %v\ngot:      %v", expectedMetricsSnapshotKeys, snapKeys)
	}
}

// U-WO-26: JSON snapshot has pending_cache_hit, transition_requeued, transition_lane_queued, transition_lane_active;
// job log has lease_requeued (default false) and lane_wait_ms (default null).
func TestU_WO_26(t *testing.T) {
	// 1. JobLog defaults
	job := JobLog{
		Ts:    "2026-10-10T00:00:00Z",
		Event: "job",
	}
	var buf bytes.Buffer
	if err := LogJobTo(&buf, job); err != nil {
		t.Fatalf("LogJobTo failed: %v", err)
	}
	var rawJob map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &rawJob); err != nil {
		t.Fatalf("unmarshal job failed: %v", err)
	}
	if rawJob["lease_requeued"] != false {
		t.Fatalf("expected lease_requeued=false, got %v", rawJob["lease_requeued"])
	}
	if rawJob["lane_wait_ms"] != nil {
		t.Fatalf("expected lane_wait_ms=null, got %v", rawJob["lane_wait_ms"])
	}

	// 2. MetricsSnapshot fields
	m := NewMetrics()
	m.IncPendingCacheHit()
	m.IncTransitionRequeued()
	m.SetTransitionLaneQueued(5)
	m.IncTransitionLaneActive()

	snap := m.Snapshot(1, 2)
	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	var rawSnap map[string]interface{}
	if err := json.Unmarshal(data, &rawSnap); err != nil {
		t.Fatalf("unmarshal snapshot failed: %v", err)
	}
	if rawSnap["pending_cache_hit"] != float64(1) {
		t.Fatalf("expected pending_cache_hit=1, got %v", rawSnap["pending_cache_hit"])
	}
	if rawSnap["transition_requeued"] != float64(1) {
		t.Fatalf("expected transition_requeued=1, got %v", rawSnap["transition_requeued"])
	}
	if rawSnap["transition_lane_queued"] != float64(5) {
		t.Fatalf("expected transition_lane_queued=5, got %v", rawSnap["transition_lane_queued"])
	}
	if rawSnap["transition_lane_active"] != float64(1) {
		t.Fatalf("expected transition_lane_active=1, got %v", rawSnap["transition_lane_active"])
	}

	keys := extractJSONKeysInOrder(t, data)
	if !reflect.DeepEqual(keys, expectedMetricsSnapshotKeys) {
		t.Fatalf("metrics keys mismatch:\nexpected: %v\ngot:      %v", expectedMetricsSnapshotKeys, keys)
	}
}

// U-SR-11: JSON snapshot has schedule_oid_listings and schedule_due_oids; SetScheduleDueOids overwrites the old value
func TestU_SR_11(t *testing.T) {
	m := NewMetrics()
	m.IncScheduleOidListings()
	m.IncScheduleOidListings()
	m.SetScheduleDueOids(10)
	m.SetScheduleDueOids(5)

	snap := m.Snapshot(0, 0)
	if snap.ScheduleOidListings != 2 {
		t.Fatalf("expected ScheduleOidListings=2, got %d", snap.ScheduleOidListings)
	}
	if snap.ScheduleDueOids != 5 {
		t.Fatalf("expected ScheduleDueOids=5, got %d", snap.ScheduleDueOids)
	}

	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	var raw map[string]interface{}
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if raw["schedule_oid_listings"] != float64(2) {
		t.Fatalf("expected schedule_oid_listings=2, got %v", raw["schedule_oid_listings"])
	}
	if raw["schedule_due_oids"] != float64(5) {
		t.Fatalf("expected schedule_due_oids=5, got %v", raw["schedule_due_oids"])
	}
}

// U-AB-25: New metrics: Inc*/Set* show up in Snapshot; SetBreakerOpen(false) and SetHoldoffEntries overwrite the old value
func TestU_AB_25(t *testing.T) {
	m := NewMetrics()
	m.IncDiscoverRpcCalls()
	m.IncDiscoverRpcCalls()
	m.SetBreakerOpen(true)
	m.SetBreakerOpen(false)
	m.IncBreakerOpens()
	m.IncBreakerRejected()
	m.IncHoldoffSkipped()
	m.SetHoldoffEntries(10)
	m.SetHoldoffEntries(4)
	m.IncHoldoffFull()
	m.IncDispatchThrottled()
	m.IncJobLogSuppressed()

	snap := m.Snapshot(0, 0)
	if snap.DiscoverRpcCalls != 2 {
		t.Fatalf("expected DiscoverRpcCalls=2, got %d", snap.DiscoverRpcCalls)
	}
	if snap.BreakerOpen != 0 {
		t.Fatalf("expected BreakerOpen=0, got %d", snap.BreakerOpen)
	}
	if snap.BreakerOpens != 1 {
		t.Fatalf("expected BreakerOpens=1, got %d", snap.BreakerOpens)
	}
	if snap.BreakerRejected != 1 {
		t.Fatalf("expected BreakerRejected=1, got %d", snap.BreakerRejected)
	}
	if snap.HoldoffSkipped != 1 {
		t.Fatalf("expected HoldoffSkipped=1, got %d", snap.HoldoffSkipped)
	}
	if snap.HoldoffEntries != 4 {
		t.Fatalf("expected HoldoffEntries=4, got %d", snap.HoldoffEntries)
	}
	if snap.HoldoffFull != 1 {
		t.Fatalf("expected HoldoffFull=1, got %d", snap.HoldoffFull)
	}
	if snap.DispatchThrottled != 1 {
		t.Fatalf("expected DispatchThrottled=1, got %d", snap.DispatchThrottled)
	}
	if snap.JobLogSuppressed != 1 {
		t.Fatalf("expected JobLogSuppressed=1, got %d", snap.JobLogSuppressed)
	}

	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	keys := extractJSONKeysInOrder(t, data)
	if !reflect.DeepEqual(keys, expectedMetricsSnapshotKeys) {
		t.Fatalf("metrics keys mismatch:\nexpected: %v\ngot:      %v", expectedMetricsSnapshotKeys, keys)
	}
}

func TestU_SS_04(t *testing.T) {
	m := NewMetrics()
	m.IncScheduleOidForeign()
	m.IncScheduleReapEnqueued()
	m.IncScheduleReapQueueFull()
	m.IncScheduleReapVersionMismatch()
	m.IncScheduleReapErrors()
	m.SetScheduleReapPending(5)
	m.SetScheduleReapPending(10) // overwrite old value

	snap := m.Snapshot(0, 0)
	if snap.ScheduleOidForeign != 1 {
		t.Fatalf("expected ScheduleOidForeign=1, got %d", snap.ScheduleOidForeign)
	}
	if snap.ScheduleReapEnqueued != 1 {
		t.Fatalf("expected ScheduleReapEnqueued=1, got %d", snap.ScheduleReapEnqueued)
	}
	if snap.ScheduleReapQueueFull != 1 {
		t.Fatalf("expected ScheduleReapQueueFull=1, got %d", snap.ScheduleReapQueueFull)
	}
	if snap.ScheduleReapVersionMismatch != 1 {
		t.Fatalf("expected ScheduleReapVersionMismatch=1, got %d", snap.ScheduleReapVersionMismatch)
	}
	if snap.ScheduleReapErrors != 1 {
		t.Fatalf("expected ScheduleReapErrors=1, got %d", snap.ScheduleReapErrors)
	}
	if snap.ScheduleReapPending != 10 {
		t.Fatalf("expected ScheduleReapPending=10, got %d", snap.ScheduleReapPending)
	}

	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	keys := extractJSONKeysInOrder(t, data)
	if !reflect.DeepEqual(keys, expectedMetricsSnapshotKeys) {
		t.Fatalf("metrics keys mismatch:\nexpected: %v\ngot:      %v", expectedMetricsSnapshotKeys, keys)
	}
	// Verify last 6 keys match C11 exactly
	expectedLast6 := []string{
		"schedule_oid_foreign",
		"schedule_reap_enqueued",
		"schedule_reap_queue_full",
		"schedule_reap_version_mismatch",
		"schedule_reap_errors",
		"schedule_reap_pending",
	}
	if len(keys) < 6 {
		t.Fatalf("expected at least 6 keys, got %d", len(keys))
	}
	last6 := keys[len(keys)-6:]
	if !reflect.DeepEqual(last6, expectedLast6) {
		t.Fatalf("last 6 keys mismatch: expected %v, got %v", expectedLast6, last6)
	}
}
