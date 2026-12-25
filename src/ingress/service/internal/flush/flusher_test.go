// SPDX-License-Identifier: LGPL-2.1-or-later

package flush

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/retry"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func TestFlusherFrozenSetRetries(t *testing.T) {
	// Section 13.3:
	// persisted A = 100; frozen delta A = 7
	// read once -> prepared A = 107
	// set attempt 1 error; attempt 2 error; attempt 3 success
	// every attempt sends 107; total read calls = 1
	// next batch delta 5 -> read 107 -> prepared 112
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 5

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "test-inst"}
	keyA, err := protocol.BuildStorageKey("report.pdf", 'u', "")
	if err != nil {
		t.Fatalf("BuildStorageKey: %v", err)
	}
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	// Bootstrap control
	_, err = cache.GetOrCreate(ctx, bucketID, "test-bucket")
	if err != nil {
		t.Fatalf("cache.GetOrCreate: %v", err)
	}

	shardNumber := protocol.ObjectShardID(protocol.DJB32([]byte(keyA)), 65536)
	oidA := protocol.CounterOID("", "test-inst", 0, cfg.IngressID, shardNumber)

	// Pre-seed A = 100
	st.Counters[oidA] = map[string]int64{keyA: 100}

	// First batch: delta = 7
	batch1 := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "test-bucket",
			Count:      7,
		},
	}

	// Set fails twice before success
	st.SetFailuresLeft = 2
	st.SetErrorToReturn = store.ErrTransient

	err = fl.FlushBatch(ctx, batch1)
	if err != nil {
		t.Fatalf("FlushBatch 1 failed: %v", err)
	}

	// Check assertions for batch 1:
	// 1. Exactly 1 read call
	if st.ReadCalls != 1 {
		t.Errorf("expected exactly 1 read call for batch 1, got %d", st.ReadCalls)
	}
	// 2. Exactly 3 set attempts
	if st.SetCalls != 3 {
		t.Errorf("expected 3 set attempts for batch 1, got %d", st.SetCalls)
	}
	// 3. Every set attempt sent 107
	for idx, snap := range st.SetHistory[:3] {
		if snap[keyA] != 107 {
			t.Errorf("set attempt %d sent %d; want 107", idx+1, snap[keyA])
		}
	}
	// 4. Committed total is 107
	if st.GetCounter(oidA, keyA) != 107 {
		t.Errorf("committed total = %d; want 107", st.GetCounter(oidA, keyA))
	}

	// Second batch: delta = 5
	batch2 := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "test-bucket",
			Count:      5,
		},
	}

	err = fl.FlushBatch(ctx, batch2)
	if err != nil {
		t.Fatalf("FlushBatch 2 failed: %v", err)
	}

	// Total reads = 2 (1 per batch)
	if st.ReadCalls != 2 {
		t.Errorf("expected total 2 read calls, got %d", st.ReadCalls)
	}
	// Total set calls = 4 (3 from batch1 + 1 from batch2)
	if st.SetCalls != 4 {
		t.Errorf("expected total 4 set calls, got %d", st.SetCalls)
	}
	// Fourth attempt sent 112
	if st.SetHistory[3][keyA] != 112 {
		t.Errorf("attempt 4 sent %d; want 112", st.SetHistory[3][keyA])
	}
	if st.GetCounter(oidA, keyA) != 112 {
		t.Errorf("committed total = %d; want 112", st.GetCounter(oidA, keyA))
	}
}

func TestFlusherOverflowDrop(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 2
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "t1", Instance: "b-overflow"}
	keyA, _ := protocol.BuildStorageKey("big-file", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	_, _ = cache.GetOrCreate(ctx, bucketID, "overflow-bucket")
	shardNumber := protocol.ObjectShardID(protocol.DJB32([]byte(keyA)), 65536)
	oidA := protocol.CounterOID("t1", "b-overflow", 0, cfg.IngressID, shardNumber)

	// Pre-seed A near MaxInt64
	st.Counters[oidA] = map[string]int64{keyA: math.MaxInt64 - 2}

	// Try to add 5 (overflows)
	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "overflow-bucket",
			Count:      5,
		},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch error: %v", err)
	}

	// Value must NOT be updated or wrapped
	if st.GetCounter(oidA, keyA) != math.MaxInt64-2 {
		t.Errorf("counter changed after overflow attempt: %d", st.GetCounter(oidA, keyA))
	}

	snap := col.Snapshot()
	if snap.InvalidCounterDeltaDropped != 5 {
		t.Errorf("expected 5 delta dropped, got %d", snap.InvalidCounterDeltaDropped)
	}
}

func TestFlusherScheduleExhausted(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 3
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 2
	cfg.ScheduleMaxAttempts = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-sched"}
	keyA, _ := protocol.BuildStorageKey("sched-file", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	// Schedule always fails
	st.ScheduleFailuresLeft = 10
	st.ScheduleErrorToReturn = store.ErrTransient

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-sched-name",
			Count:      3,
		},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch error: %v", err)
	}

	// Counter was committed successfully
	snap := col.Snapshot()
	if snap.CommittedCounterDelta != 3 {
		t.Errorf("counter delta committed = %d; want 3", snap.CommittedCounterDelta)
	}
	if snap.ScheduleAttempts != 2 {
		t.Errorf("schedule attempts = %d; want 2", snap.ScheduleAttempts)
	}
	if snap.ScheduleMissing != 1 {
		t.Errorf("schedule missing = %d; want 1", snap.ScheduleMissing)
	}
}

func TestFlusherReshardingBlockedBucket(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 4

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-resharding"}
	// Pre-seed control with RESHARDING status
	st.Controls[bucketID.String()] = &store.BucketControl{
		BucketName:      "reshard-bucket",
		ShardVersion:    1,
		NumShards:       65536,
		ReshardStatus:   "RESHARDING",
		TargetNumShards: 131072,
	}

	keyA, _ := protocol.BuildStorageKey("blocked-file", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "reshard-bucket",
			Count:      10,
		},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch should succeed while dropping blocked bucket delta: %v", err)
	}

	// No counter write should have been executed
	if st.SetCalls != 0 {
		t.Errorf("expected 0 set calls for resharding bucket, got %d", st.SetCalls)
	}

	snap := col.Snapshot()
	if snap.DroppedDeltasBlockedBucket != 10 {
		t.Errorf("expected 10 dropped deltas for blocked bucket, got %d", snap.DroppedDeltasBlockedBucket)
	}
}

func TestFlusherTransientControlReadRetries(t *testing.T) {
	// Section 25.8 Scenario 1:
	// Control read fails transiently twice, then succeeds.
	// Delta 7 must commit as 107 (baseline 100), no blocked drop, completed only after persist.
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 5
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-transient"}
	st.Controls[bucketID.String()] = &store.BucketControl{
		BucketName:      "transient-bucket",
		ShardVersion:    0,
		NumShards:       65536,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}

	keyA, _ := protocol.BuildStorageKey("file1.dat", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}
	shardNumber := protocol.ObjectShardID(protocol.DJB32([]byte(keyA)), 65536)
	oidA := protocol.CounterOID("", "b-transient", 0, cfg.IngressID, shardNumber)

	st.Counters[oidA] = map[string]int64{keyA: 100}

	// Control read fails transiently twice
	st.ControlReadFailuresLeft = 2
	st.ControlReadErrorToReturn = store.ErrTransient

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "transient-bucket",
			Count:      7,
		},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	// Delta must NOT be dropped
	snap := col.Snapshot()
	if snap.DroppedDeltasBlockedBucket != 0 {
		t.Errorf("expected 0 dropped deltas for transient failure, got %d", snap.DroppedDeltasBlockedBucket)
	}
	if snap.CompletedBatches != 1 {
		t.Errorf("expected 1 completed batch, got %d", snap.CompletedBatches)
	}

	// Counter must be 107
	if st.GetCounter(oidA, keyA) != 107 {
		t.Errorf("committed total = %d; want 107", st.GetCounter(oidA, keyA))
	}
	if st.ControlReadCalls != 3 {
		t.Errorf("expected 3 control read calls, got %d", st.ControlReadCalls)
	}
}

func TestFlusherPermanentErrorHandling(t *testing.T) {
	// Section 25.8 Scenario 3:
	// Permanent error marks service unhealthy and returns error without proceeding
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 6
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-perm"}
	st.Controls[bucketID.String()] = &store.BucketControl{
		BucketName:      "perm-bucket",
		ShardVersion:    0,
		NumShards:       65536,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}

	keyA, _ := protocol.BuildStorageKey("perm.dat", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	// Store returns permanent EACCES error on ReadCounters
	st.ReadFailuresLeft = 1
	st.ReadErrorToReturn = store.ErrPermanent

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "perm-bucket",
			Count:      7,
		},
	}

	err := fl.FlushBatch(ctx, batch)
	if err == nil {
		t.Fatalf("expected error for permanent failure, got nil")
	}

	snap := col.Snapshot()
	if snap.PermanentErrors == 0 {
		t.Errorf("expected PermanentErrors metric incremented, got %d", snap.PermanentErrors)
	}
	if snap.ReadyState != 0 {
		t.Errorf("expected ReadyState = 0 (unhealthy) on permanent error, got %d", snap.ReadyState)
	}
}

func TestFlusherInvalidCounterResetAndOrdering(t *testing.T) {
	// Section 25.8 Scenario 4:
	// Invalid counter bytes + delta 7 -> baseline 0, prepare 7.
	// set attempt 1 apply-then-error, attempt 2 keeps 7 without re-read/re-add into 14.
	// next batch delta 5 -> read 7 -> prepare 12.
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 7
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-invalid-cnt"}
	_, _ = cache.GetOrCreate(ctx, bucketID, "b-invalid-name")

	keyA, _ := protocol.BuildStorageKey("invalid.dat", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}
	shardNumber := protocol.ObjectShardID(protocol.DJB32([]byte(keyA)), 65536)
	oidA := protocol.CounterOID("", "b-invalid-cnt", 0, cfg.IngressID, shardNumber)

	// Inject malformed counter string representation (e.g. leading zero or garbage)
	st.SetRawCounter(oidA, keyA, "00123_invalid")

	// Apply-then-error on set attempt 1
	st.ApplyThenErrorOnSet = true
	st.SetFailuresLeft = 1

	batch1 := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-invalid-name",
			Count:      7,
		},
	}

	err := fl.FlushBatch(ctx, batch1)
	if err != nil {
		t.Fatalf("batch1 failed: %v", err)
	}

	// Must have committed 7 (not 14 from re-reading applied 7)
	if st.GetCounter(oidA, keyA) != 7 {
		t.Errorf("committed total after reset = %d; want 7", st.GetCounter(oidA, keyA))
	}

	snap := col.Snapshot()
	if snap.InvalidCounterResets != 1 {
		t.Errorf("InvalidCounterResets = %d; want 1", snap.InvalidCounterResets)
	}

	// Next batch: delta = 5 -> should read 7 -> prepare 12
	batch2 := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-invalid-name",
			Count:      5,
		},
	}

	err = fl.FlushBatch(ctx, batch2)
	if err != nil {
		t.Fatalf("batch2 failed: %v", err)
	}

	if st.GetCounter(oidA, keyA) != 12 {
		t.Errorf("committed total for batch2 = %d; want 12", st.GetCounter(oidA, keyA))
	}
}

func TestRetryBudgetUnit(t *testing.T) {
	// Section 26.1 & 26.6:
	// Verify attempts include first, time budget stops before next attempt, jitter/cap doesn't exceed remaining time,
	// no sleep after final attempt, cancellation interrupts wait.
	budget := retry.NewRetryBudget(3, 100*time.Millisecond, 10*time.Millisecond, 50*time.Millisecond)

	if !budget.CanAttempt() {
		t.Fatal("expected CanAttempt to be true on start")
	}
	if budget.Attempts() != 0 {
		t.Fatalf("expected initial attempts = 0, got %d", budget.Attempts())
	}

	// First attempt
	budget.RecordAttempt()
	if budget.Attempts() != 1 {
		t.Fatalf("expected attempts = 1, got %d", budget.Attempts())
	}

	// Sleep 1
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if !budget.Sleep(ctx, nil) {
		t.Fatal("expected Sleep to succeed")
	}

	// Second attempt
	budget.RecordAttempt()
	if !budget.Sleep(ctx, nil) {
		t.Fatal("expected Sleep to succeed")
	}

	// Third attempt (max_attempts = 3)
	budget.RecordAttempt()
	if budget.CanAttempt() {
		t.Fatal("expected CanAttempt to be false after 3 attempts")
	}
	// Invariant: Do NOT sleep after final attempt
	if budget.Sleep(ctx, nil) {
		t.Fatal("expected Sleep to return false immediately without sleeping after final attempt")
	}

	// Test cancellation interrupts sleep
	cancelCtx, cancelFn := context.WithCancel(context.Background())
	cancelFn() // cancel immediately
	cBudget := retry.NewRetryBudget(5, 5*time.Second, 1*time.Second, 2*time.Second)
	cBudget.RecordAttempt()
	if cBudget.Sleep(cancelCtx, nil) {
		t.Fatal("expected Sleep to return false on cancelled context")
	}
}

func TestReadRetryExhaustedDropsChunk(t *testing.T) {
	// Section 26.3 & 26.6:
	// Counter read transient error repeatedly -> exhaust budget -> drop unread chunk,
	// record metrics, do not set counter or upsert schedule, proceed to next chunk.
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 10
	cfg.CounterReadMaxAttempts = 3
	cfg.CounterReadMaxElapsedMs = 50
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 5

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-read-exhaust"}
	_, _ = cache.GetOrCreate(ctx, bucketID, "b-read-exhaust")

	keyA, _ := protocol.BuildStorageKey("file1.txt", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-read-exhaust",
			Count:      7,
		},
	}

	// Fail all reads transiently
	st.FailRead = true
	st.ReadErrorToReturn = store.ErrTransient

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch should not error out when unread chunk is dropped, got: %v", err)
	}

	snap := col.Snapshot()
	if snap.ReadRetryExhausted != 1 {
		t.Errorf("ReadRetryExhausted = %d; want 1", snap.ReadRetryExhausted)
	}
	if snap.DroppedDeltaRead != 7 {
		t.Errorf("DroppedDeltaRead = %d; want 7", snap.DroppedDeltaRead)
	}
	if st.SetCalls != 0 {
		t.Errorf("SetCalls = %d; want 0 when read is exhausted", st.SetCalls)
	}
	if st.ScheduleCalls != 0 {
		t.Errorf("ScheduleCalls = %d; want 0 when read is exhausted", st.ScheduleCalls)
	}
}

func TestSetConfirmedNotAppliedExhaustedDropsChunk(t *testing.T) {
	// Section 26.3 & 26.6:
	// Set confirmed not-applied transient error -> retry exact prepared totals -> exhaust budget -> drop chunk delta,
	// decrement PendingPreparedChunks.
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 11
	cfg.CounterSetMaxAttempts = 3
	cfg.CounterSetMaxElapsedMs = 50
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 5

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-set-exhaust"}
	_, _ = cache.GetOrCreate(ctx, bucketID, "b-set-exhaust")

	keyA, _ := protocol.BuildStorageKey("file2.txt", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-set-exhaust",
			Count:      9,
		},
	}

	// Fail all sets with confirmed transient not-applied
	st.SetFailuresLeft = 999
	st.SetErrorToReturn = store.ErrTransient

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch should not error out on confirmed-not-applied exhaustion, got: %v", err)
	}

	snap := col.Snapshot()
	if snap.SetRetryExhausted != 1 {
		t.Errorf("SetRetryExhausted = %d; want 1", snap.SetRetryExhausted)
	}
	if snap.DroppedDeltaSet != 9 {
		t.Errorf("DroppedDeltaSet = %d; want 9", snap.DroppedDeltaSet)
	}
	if snap.PendingPreparedChunks != 0 {
		t.Errorf("PendingPreparedChunks = %d; want 0 after dropped chunk", snap.PendingPreparedChunks)
	}
	if st.ScheduleCalls != 0 {
		t.Errorf("ScheduleCalls = %d; want 0 when set failed", st.ScheduleCalls)
	}
}

func TestSetUnknownOutcomeParksWorker(t *testing.T) {
	// Section 26.3 & 26.5:
	// Set unknown outcome -> marks unhealthy -> returns error (causing worker to park) -> PendingPreparedChunks remains 1!
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 12

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-set-unknown"}
	_, _ = cache.GetOrCreate(ctx, bucketID, "b-set-unknown")

	keyA, _ := protocol.BuildStorageKey("file3.txt", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-set-unknown",
			Count:      4,
		},
	}

	// Return ErrUnknownOutcome on Set
	st.SetFailuresLeft = 1
	st.SetErrorToReturn = store.ErrUnknownOutcome
	st.ReadHook = func(n int, oid string) error {
		if n > 1 { // n == 1 is initial counter read; subsequent read is in resolveUnknown
			return store.ErrPermanent
		}
		return nil
	}

	err := fl.FlushBatch(ctx, batch)
	if err == nil {
		t.Fatal("expected FlushBatch to return error on ErrUnknownOutcome, got nil")
	}

	snap := col.Snapshot()
	if snap.SetUnknown != 1 {
		t.Errorf("SetUnknown = %d; want 1", snap.SetUnknown)
	}
	if snap.ReadyState != 0 {
		t.Errorf("ReadyState = %d; want 0 (unhealthy)", snap.ReadyState)
	}
	// Invariant (section 26.5): PendingPreparedChunks remains 1 while parked!
	if snap.PendingPreparedChunks != 1 {
		t.Errorf("PendingPreparedChunks = %d; want 1 while worker is parked", snap.PendingPreparedChunks)
	}
}

func TestScheduleRetryExhaustedRecordsMissing(t *testing.T) {
	// Section 26.3:
	// Schedule retry exhausted -> record schedule_missing and schedule_retry_exhausted,
	// complete chunk, committed counter delta is NOT dropped or undone.
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 13
	cfg.ScheduleMaxAttempts = 2
	cfg.ScheduleMaxElapsedMs = 50
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 5

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	bucketID := protocol.BucketID{Tenant: "", Instance: "b-sched-exhaust"}
	_, _ = cache.GetOrCreate(ctx, bucketID, "b-sched-exhaust")

	keyA, _ := protocol.BuildStorageKey("file4.txt", 'u', "")
	objA := protocol.ObjectID{Bucket: bucketID, Key: keyA}

	batch := DeltaBatch{
		objA: &DeltaEntry{
			BucketName: "b-sched-exhaust",
			Count:      8,
		},
	}

	// Fail all schedule upserts
	st.FailSched = true

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch should complete when schedule is exhausted, got: %v", err)
	}

	snap := col.Snapshot()
	if snap.ScheduleMissing != 1 {
		t.Errorf("ScheduleMissing = %d; want 1", snap.ScheduleMissing)
	}
	if snap.ScheduleRetryExhausted != 1 {
		t.Errorf("ScheduleRetryExhausted = %d; want 1", snap.ScheduleRetryExhausted)
	}
	// Counter was committed
	if snap.CommittedCounterDelta != 8 {
		t.Errorf("CommittedCounterDelta = %d; want 8", snap.CommittedCounterDelta)
	}
}

func TestControlRetryExhaustedDropsBucketOnly(t *testing.T) {
	// Section 26.3:
	// Multi-bucket batch: Bucket 1 exhausted during control resolution -> drops bucket 1 deltas,
	// but Bucket 2 continues and commits successfully!
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 14
	cfg.ControlMaxAttempts = 2
	cfg.ControlMaxElapsedMs = 50
	cfg.RetryBaseMs = 1
	cfg.RetryMaxMs = 5

	st := store.NewFakeStore()
	col := observability.NewCollector()
	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	b1 := protocol.BucketID{Tenant: "", Instance: "b-fail"}
	b2 := protocol.BucketID{Tenant: "", Instance: "b-ok"}

	// Pre-seed b2 control in fake store
	st.Controls[protocol.ControlOID("", "b-ok")] = &store.BucketControl{
		BucketName:      "b-ok",
		ShardVersion:    0,
		NumShards:       65536,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}

	// Make ReadBucketControl fail transiently for b-fail
	st.FailControlReadForBucket = "b-fail"

	k1, _ := protocol.BuildStorageKey("f1.txt", 'u', "")
	k2, _ := protocol.BuildStorageKey("f2.txt", 'u', "")

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b-fail", Count: 10},
		protocol.ObjectID{Bucket: b2, Key: k2}: &DeltaEntry{BucketName: "b-ok", Count: 20},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if snap.ControlRetryExhausted != 1 {
		t.Errorf("ControlRetryExhausted = %d; want 1", snap.ControlRetryExhausted)
	}
	if snap.DroppedDeltaControl != 10 {
		t.Errorf("DroppedDeltaControl = %d; want 10", snap.DroppedDeltaControl)
	}
	if snap.CommittedCounterDelta != 20 {
		t.Errorf("CommittedCounterDelta = %d; want 20", snap.CommittedCounterDelta)
	}
}

func TestFlusherCancellationSemantics(t *testing.T) {
	cfg := config.DefaultConfig()
	b1 := protocol.BucketID{Tenant: "t", Instance: "b1"}
	k1, _ := protocol.BuildStorageKey("f1.txt", 'u', "")

	// 1. Context already canceled before FlushBatch:
	// Zero backend calls, returns error, accounts to ShutdownDroppedDelta!
	{
		col := observability.NewCollector()
		st := store.NewFakeStore()
		cache := store.NewBucketControlCache(st, col)
		fl := NewFlusher(0, &cfg, st, cache, col)

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		batch := DeltaBatch{
			protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 15},
		}

		err := fl.FlushBatch(canceledCtx, batch)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if st.ControlReadCalls != 0 || st.ReadCalls != 0 || st.SetCalls != 0 {
			t.Errorf("expected 0 backend calls on pre-canceled context, got reads=%d sets=%d", st.ReadCalls, st.SetCalls)
		}
		// Caller / worker accounts unwritten entries remaining in batch upon cancel (section 28.2)
		for _, entry := range batch {
			col.AddShutdownDroppedDelta(uint64(entry.Count))
		}
		snap := col.Snapshot()
		if snap.ShutdownDroppedDelta != 15 {
			t.Errorf("ShutdownDroppedDelta = %d; want 15", snap.ShutdownDroppedDelta)
		}
	}

	// 2. Read succeeds, but context canceled before Set:
	// Does NOT invoke SetCounters, returns ctx.Err(), accounts to ShutdownDroppedDelta!
	{
		col := observability.NewCollector()
		st := store.NewFakeStore()
		st.Controls[b1.String()] = &store.BucketControl{
			BucketName:      "b1",
			ShardVersion:    0,
			NumShards:       65536,
			ReshardStatus:   "ACTIVE",
			TargetNumShards: 65536,
		}
		cache := store.NewBucketControlCache(st, col)
		fl := NewFlusher(0, &cfg, st, cache, col)

		ctx, cancel := context.WithCancel(context.Background())
		// Cancel inside ReadCounters
		st.BlockReadCh = make(chan struct{})
		go func() {
			time.Sleep(5 * time.Millisecond)
			cancel()
			close(st.BlockReadCh)
		}()

		batch := DeltaBatch{
			protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 25},
		}

		err := fl.FlushBatch(ctx, batch)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if st.SetCalls != 0 {
			t.Errorf("SetCounters called %d times; want 0 (must not start set after cancel)", st.SetCalls)
		}
		// Caller / worker accounts unwritten entries remaining in batch upon cancel (section 28.2)
		for _, entry := range batch {
			col.AddShutdownDroppedDelta(uint64(entry.Count))
		}
		snap := col.Snapshot()
		if snap.CommittedCounterDelta != 0 {
			t.Errorf("CommittedCounterDelta = %d; want 0", snap.CommittedCounterDelta)
		}
		if snap.ShutdownDroppedDelta != 25 {
			t.Errorf("ShutdownDroppedDelta = %d; want 25", snap.ShutdownDroppedDelta)
		}
	}

	// 3. Set succeeds, but context canceled before Schedule:
	// CommittedCounterDelta is incremented, ScheduleMissing incremented, no schedule calls, no lost delta!
	{
		col := observability.NewCollector()
		st := store.NewFakeStore()
		st.Controls[b1.String()] = &store.BucketControl{
			BucketName:      "b1",
			ShardVersion:    0,
			NumShards:       65536,
			ReshardStatus:   "ACTIVE",
			TargetNumShards: 65536,
		}
		cache := store.NewBucketControlCache(st, col)
		fl := NewFlusher(0, &cfg, st, cache, col)

		ctx, cancel := context.WithCancel(context.Background())

		// Cancel right after SetCounters completes
		batch := DeltaBatch{
			protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 30},
		}

		st.ApplyThenErrorOnSet = false
		st.OnSetCounters = func() {
			cancel()
		}

		err := fl.FlushBatch(ctx, batch)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		snap := col.Snapshot()
		if snap.CommittedCounterDelta != 30 {
			t.Errorf("CommittedCounterDelta = %d; want 30", snap.CommittedCounterDelta)
		}
		if snap.ScheduleMissing != 1 {
			t.Errorf("ScheduleMissing = %d; want 1", snap.ScheduleMissing)
		}
		if snap.ScheduleAttempts != 0 {
			t.Errorf("ScheduleAttempts = %d; want 0", snap.ScheduleAttempts)
		}
		// Counter was committed, so it must NOT be marked lost in ShutdownDroppedDelta!
		if snap.ShutdownDroppedDelta != 0 {
			t.Errorf("ShutdownDroppedDelta = %d; want 0 (committed counter must not be dropped)", snap.ShutdownDroppedDelta)
		}
	}

	// 4. Set unknown outcome:
	// Increments SetUnknown and UnresolvedDelta, worker parks!
	{
		col := observability.NewCollector()
		st := store.NewFakeStore()
		st.Controls[b1.String()] = &store.BucketControl{
			BucketName:      "b1",
			ShardVersion:    0,
			NumShards:       65536,
			ReshardStatus:   "ACTIVE",
			TargetNumShards: 65536,
		}
		st.SetFailuresLeft = 1
		st.SetErrorToReturn = store.ErrUnknownOutcome
		st.ReadHook = func(n int, oid string) error {
			if n > 1 { // n == 1 is initial counter read; subsequent read is in resolveUnknown
				return store.ErrPermanent
			}
			return nil
		}

		cache := store.NewBucketControlCache(st, col)
		fl := NewFlusher(0, &cfg, st, cache, col)

		batch := DeltaBatch{
			protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 40},
		}

		err := fl.FlushBatch(context.Background(), batch)
		if !errors.Is(err, store.ErrUnknownOutcome) {
			t.Fatalf("expected ErrUnknownOutcome, got %v", err)
		}
		snap := col.Snapshot()
		if snap.SetUnknown != 1 {
			t.Errorf("SetUnknown = %d; want 1", snap.SetUnknown)
		}
		if snap.UnresolvedDelta != 40 {
			t.Errorf("UnresolvedDelta = %d; want 40", snap.UnresolvedDelta)
		}
		// Must not double count as committed or dropped
		if snap.CommittedCounterDelta != 0 || snap.ShutdownDroppedDelta != 0 {
			t.Errorf("expected 0 committed/dropped on unknown, got committed=%d dropped=%d",
				snap.CommittedCounterDelta, snap.ShutdownDroppedDelta)
		}
	}
}

// TestU_ICAS_02 tests CASHook deleting key on attempt 1 (simulating GC), retrying from scratch per PLAN_v1 section 15.1.
func TestU_ICAS_02(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")
	shardNum := protocol.ObjectShardID(protocol.DJB32([]byte(k1)), 64)
	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, shardNum)

	// Pre-seed key with 5
	st.Counters[ctrlOID] = map[string]int64{k1: 5}

	// CASHook deletes key on attempt 1 (simulates GC)
	st.CASHook = func(n int, oid string) error {
		if n == 1 {
			st.DeleteCounterKey(oid, k1)
		}
		return nil
	}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 1},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if st.GetCounter(ctrlOID, k1) != 1 {
		t.Fatalf("final counter = %d; want 1", st.GetCounter(ctrlOID, k1))
	}
	if snap.SetConflicts != 1 {
		t.Fatalf("set_conflicts = %d; want 1", snap.SetConflicts)
	}
	if snap.CommittedCounterDelta != 1 {
		t.Fatalf("committed_counter_delta = %d; want 1", snap.CommittedCounterDelta)
	}
	if st.ScheduleCalls < 1 {
		t.Fatalf("expected schedule upserted, got %d calls", st.ScheduleCalls)
	}
	if snap.ReadyState != 1 {
		t.Fatalf("ready_state = %d; want 1", snap.ReadyState)
	}
}

// TestU_ICAS_03 tests counter_cas_conflict_max_attempts=3 exhausting retries per PLAN_v1 section 15.1.
func TestU_ICAS_03(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.CounterCASConflictMaxAttempts = 3
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")

	// CASHook on attempt n sets key = 1000*n (always conflict, doesn't match prepared)
	st.CASHook = func(n int, oid string) error {
		if st.Counters[oid] == nil {
			st.Counters[oid] = make(map[string]int64)
		}
		st.Counters[oid][k1] = int64(1000 * n)
		return nil
	}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 5},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("expected flush to return nil on conflict exhaustion, got: %v", err)
	}

	snap := col.Snapshot()
	if st.CASCalls != 3 {
		t.Fatalf("expected 3 CAS calls, got %d", st.CASCalls)
	}
	if snap.SetConflictRetryExhausted != 1 {
		t.Fatalf("set_conflict_retry_exhausted = %d; want 1", snap.SetConflictRetryExhausted)
	}
	if snap.DroppedDeltaConflict != 5 {
		t.Fatalf("dropped_delta_conflict = %d; want 5", snap.DroppedDeltaConflict)
	}
	if st.ScheduleCalls != 0 {
		t.Fatalf("expected 0 schedule calls, got %d", st.ScheduleCalls)
	}
	if snap.ReadyState != 1 {
		t.Fatalf("ready_state = %d; want 1", snap.ReadyState)
	}
}

// TestU_ICAS_04 tests CASResults=[CASUnknownApplied], key 10, delta 2 per PLAN_v1 section 15.1.
func TestU_ICAS_04(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")
	shardNum := protocol.ObjectShardID(protocol.DJB32([]byte(k1)), 64)
	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, shardNum)

	st.Counters[ctrlOID] = map[string]int64{k1: 10}
	st.CASResults = []store.CASResult{store.CASUnknownApplied}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 2},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if st.GetCounter(ctrlOID, k1) != 12 {
		t.Fatalf("counter = %d; want 12 (not 14)", st.GetCounter(ctrlOID, k1))
	}
	if snap.SetUnknown != 1 {
		t.Fatalf("set_unknown = %d; want 1", snap.SetUnknown)
	}
	if snap.SetUnknownApplied != 1 {
		t.Fatalf("set_unknown_applied = %d; want 1", snap.SetUnknownApplied)
	}
	if st.CASCalls != 1 {
		t.Fatalf("expected 1 CAS call, got %d", st.CASCalls)
	}
	if st.ScheduleCalls < 1 {
		t.Fatalf("expected schedule upserted, got %d calls", st.ScheduleCalls)
	}
	if snap.ReadyState != 1 {
		t.Fatalf("ready_state = %d; want 1", snap.ReadyState)
	}
}

// TestU_ICAS_05 tests CASResults=[CASUnknownNotApplied, CASApply], key 10, delta 2 per PLAN_v1 section 15.1.
func TestU_ICAS_05(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")
	shardNum := protocol.ObjectShardID(protocol.DJB32([]byte(k1)), 64)
	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, shardNum)

	st.Counters[ctrlOID] = map[string]int64{k1: 10}
	st.CASResults = []store.CASResult{store.CASUnknownNotApplied, store.CASApply}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 2},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if st.GetCounter(ctrlOID, k1) != 12 {
		t.Fatalf("counter = %d; want 12", st.GetCounter(ctrlOID, k1))
	}
	if st.CASCalls != 2 {
		t.Fatalf("expected 2 CAS calls, got %d", st.CASCalls)
	}
	if snap.SetUnknownNotApplied != 1 {
		t.Fatalf("set_unknown_not_applied = %d; want 1", snap.SetUnknownNotApplied)
	}
	if len(st.ExpectHistory) != 2 {
		t.Fatalf("len(ExpectHistory) = %d; want 2", len(st.ExpectHistory))
	}
	for i, h := range st.ExpectHistory {
		if len(h) != 1 || h[k1] != "10" {
			t.Fatalf("ExpectHistory[%d] = %v; want map{%q: \"10\"}", i, h, k1)
		}
	}
}

// TestU_ICAS_06 tests ghost commit: CASResults=[CASUnknownNotApplied], CASHook #2 sets key=12 before cmp per PLAN_v1 section 15.1.
func TestU_ICAS_06(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")
	shardNum := protocol.ObjectShardID(protocol.DJB32([]byte(k1)), 64)
	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, shardNum)

	st.Counters[ctrlOID] = map[string]int64{k1: 10}
	st.CASResults = []store.CASResult{store.CASUnknownNotApplied}

	// CASHook on call 2 sets key = 12 (simulates late arrival of first op before compare)
	st.CASHook = func(n int, oid string) error {
		if n == 2 {
			st.Counters[oid][k1] = 12
		}
		return nil
	}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 2},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if st.GetCounter(ctrlOID, k1) != 12 {
		t.Fatalf("final counter = %d; want 12", st.GetCounter(ctrlOID, k1))
	}
	if snap.GhostCommits != 1 {
		t.Fatalf("ghost_commits = %d; want 1", snap.GhostCommits)
	}
	if st.CASCalls != 2 {
		t.Fatalf("total CAS count = %d; want 2", st.CASCalls)
	}
	if snap.CommittedCounterDelta != 2 {
		t.Fatalf("committed_counter_delta = %d; want 2", snap.CommittedCounterDelta)
	}
}

// TestU_ICAS_07 tests CASUnknownApplied then GC deletes key before readback per PLAN_v1 section 15.1.
func TestU_ICAS_07(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")
	shardNum := protocol.ObjectShardID(protocol.DJB32([]byte(k1)), 64)
	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, shardNum)

	st.Counters[ctrlOID] = map[string]int64{k1: 10}
	st.CASResults = []store.CASResult{store.CASUnknownApplied}

	// Read hook: read 1 is initial read; read 2 is during resolveUnknown. Delete key at read 2!
	st.ReadHook = func(n int, oid string) error {
		if n == 2 {
			st.DeleteCounterKey(oid, k1)
		}
		return nil
	}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 2},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if snap.SetUnknownConflict != 1 {
		t.Fatalf("set_unknown_conflict = %d; want 1", snap.SetUnknownConflict)
	}
	// Final counter should be delta (2)
	if st.GetCounter(ctrlOID, k1) != 2 {
		t.Fatalf("final counter = %d; want 2 (delta)", st.GetCounter(ctrlOID, k1))
	}
}

// TestU_ICAS_08 tests CASUnknownNotApplied with transient read error exhausting read budget -> parks worker per PLAN_v1 section 15.1.
func TestU_ICAS_08(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.CounterReadMaxAttempts = 2
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")

	st.CASResults = []store.CASResult{store.CASUnknownNotApplied}
	// Fail subsequent reads (in resolveUnknown) with transient error
	st.ReadHook = func(n int, oid string) error {
		if n > 1 {
			return store.ErrTransient
		}
		return nil
	}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 3},
	}

	err := fl.FlushBatch(ctx, batch)
	if err == nil {
		t.Fatal("expected FlushBatch to return error, got nil")
	}

	snap := col.Snapshot()
	if snap.ReadyState != 0 {
		t.Fatalf("ready_state = %d; want 0", snap.ReadyState)
	}
	if snap.UnresolvedDelta != 3 {
		t.Fatalf("unresolved_delta = %d; want 3", snap.UnresolvedDelta)
	}
	if snap.PendingPreparedChunks != 1 {
		t.Fatalf("pending_prepared_chunks = %d; want 1", snap.PendingPreparedChunks)
	}
}

// TestU_ICAS_10 tests invalid raw counter "007" being reset to delta 3 with CAS expect "007" per PLAN_v1 section 15.1.
func TestU_ICAS_10(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	k1, _ := protocol.BuildStorageKey("file.txt", 'u', "")
	shardNum := protocol.ObjectShardID(protocol.DJB32([]byte(k1)), 64)
	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, shardNum)

	// Pre-seed raw invalid counter "007"
	st.SetRawCounter(ctrlOID, k1, "007")

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: k1}: &DeltaEntry{BucketName: "b1", Count: 3},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if st.GetCounter(ctrlOID, k1) != 3 {
		t.Fatalf("counter = %d; want 3", st.GetCounter(ctrlOID, k1))
	}
	if snap.InvalidCounterResets != 1 {
		t.Fatalf("invalid_counter_resets = %d; want 1", snap.InvalidCounterResets)
	}
}

// TestU_ICTL_02 tests batch with 2 buckets: A DELETED (delta 4), B ACTIVE (delta 1) per PLAN_v1 section 15.1.
func TestU_ICTL_02(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)

	bA := protocol.BucketID{Tenant: "t1", Instance: "b-del"}
	bB := protocol.BucketID{Tenant: "t1", Instance: "b-act"}

	st.Controls[bA.String()] = &store.BucketControl{
		BucketName:      "b-del",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusDeleted,
		TargetNumShards: 64,
		DeletedDay:      20000,
	}
	st.Controls[bB.String()] = &store.BucketControl{
		BucketName:      "b-act",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 64,
	}

	kA, _ := protocol.BuildStorageKey("objA.txt", 'u', "")
	kB, _ := protocol.BuildStorageKey("objB.txt", 'u', "")

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: bA, Key: kA}: &DeltaEntry{BucketName: "b-del", Count: 4},
		protocol.ObjectID{Bucket: bB, Key: kB}: &DeltaEntry{BucketName: "b-act", Count: 1},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("expected FlushBatch to succeed, got: %v", err)
	}

	snap := col.Snapshot()
	if snap.DroppedDeltasDeletedBucket != 4 {
		t.Fatalf("dropped_deltas_deleted_bucket = %d; want 4", snap.DroppedDeltasDeletedBucket)
	}

	shardNumB := protocol.ObjectShardID(protocol.DJB32([]byte(kB)), 64)
	oidB := protocol.CounterOID("t1", "b-act", 0, cfg.IngressID, shardNumB)
	if st.GetCounter(oidB, kB) != 1 {
		t.Fatalf("counter of B = %d; want 1", st.GetCounter(oidB, kB))
	}
	if snap.ReadyState != 1 {
		t.Fatalf("ready_state = %d; want 1", snap.ReadyState)
	}
}

// TestU_ICAS_11 tests that overflowing key is dropped from CAS while valid key is committed without parking worker per FIX_v1 section 5.1, section 6.2.
func TestU_ICAS_11(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.IngressID = 1
	cfg.FlushIntervalMs = 15
	st := store.NewFakeStore()
	col := observability.NewCollector()
	col.SetReadyState(true)

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}
	st.Controls[b1.String()] = &store.BucketControl{
		BucketName:      "b1",
		ShardVersion:    0,
		NumShards:       1,
		ReshardStatus:   protocol.ControlStatusActive,
		TargetNumShards: 1,
	}

	kA, err := protocol.BuildStorageKey("big.bin", 'u', "")
	if err != nil {
		t.Fatalf("BuildStorageKey kA failed: %v", err)
	}
	kB, err := protocol.BuildStorageKey("small.bin", 'u', "")
	if err != nil {
		t.Fatalf("BuildStorageKey kB failed: %v", err)
	}

	ctrlOID := protocol.CounterOID("t1", "b1", 0, cfg.IngressID, 0)
	st.Counters[ctrlOID] = map[string]int64{
		kA: math.MaxInt64,
		kB: 5,
	}

	cache := store.NewBucketControlCache(st, col)
	fl := NewFlusher(0, &cfg, st, cache, col)

	batch := DeltaBatch{
		protocol.ObjectID{Bucket: b1, Key: kA}: &DeltaEntry{BucketName: "b1", Count: 1},
		protocol.ObjectID{Bucket: b1, Key: kB}: &DeltaEntry{BucketName: "b1", Count: 1},
	}

	err = fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch failed: %v", err)
	}

	snap := col.Snapshot()
	if st.GetCounter(ctrlOID, kA) != math.MaxInt64 {
		t.Fatalf("kA counter = %d; want %d", st.GetCounter(ctrlOID, kA), int64(math.MaxInt64))
	}
	if st.GetCounter(ctrlOID, kB) != 6 {
		t.Fatalf("kB counter = %d; want 6", st.GetCounter(ctrlOID, kB))
	}
	if st.CASCalls != 1 {
		t.Fatalf("expected 1 CAS call, got %d", st.CASCalls)
	}
	if len(st.ExpectHistory) != 1 {
		t.Fatalf("len(ExpectHistory) = %d; want 1", len(st.ExpectHistory))
	}
	if len(st.ExpectHistory[0]) != 1 || st.ExpectHistory[0][kB] != "5" {
		t.Fatalf("ExpectHistory[0] = %v; want map{%q: \"5\"}", st.ExpectHistory[0], kB)
	}
	if _, hasKA := st.ExpectHistory[0][kA]; hasKA {
		t.Fatalf("ExpectHistory[0] unexpectedly contains kA: %v", st.ExpectHistory[0])
	}
	if snap.InvalidCounterDeltaDropped != 1 {
		t.Fatalf("invalid_counter_delta_dropped = %d; want 1", snap.InvalidCounterDeltaDropped)
	}
	if snap.CommittedCounterDelta != 1 {
		t.Fatalf("committed_counter_delta = %d; want 1", snap.CommittedCounterDelta)
	}
	if snap.ReadyState != 1 {
		t.Fatalf("ready_state = %d; want 1", snap.ReadyState)
	}
	if snap.PendingPreparedChunks != 0 {
		t.Fatalf("pending_prepared_chunks = %d; want 0", snap.PendingPreparedChunks)
	}
	if len(st.Schedules) != 1 {
		t.Fatalf("expected 1 schedule OID upserted, got %d", len(st.Schedules))
	}
	for schedOID, keys := range st.Schedules {
		if keys[kB] != "1" {
			t.Fatalf("schedule %s missing key %s", schedOID, kB)
		}
		if _, hasKA := keys[kA]; hasKA {
			t.Fatalf("schedule %s unexpectedly contains key %s", schedOID, kA)
		}
	}
	if len(batch) != 0 {
		t.Fatalf("batch not empty after flush, len=%d", len(batch))
	}
}
