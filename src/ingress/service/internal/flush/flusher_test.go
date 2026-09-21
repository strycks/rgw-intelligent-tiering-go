package flush

import (
	"context"
	"math"
	"testing"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/protocol"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
)

func TestFlusherFrozenSetRetries(t *testing.T) {
	// Section 10.3 & 17.3:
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
	fl := NewFlusher(&cfg, st, col)

	// Pre-seed A = 100
	canonA := "canon-identity-A"
	hA := protocol.DJB32([]byte(canonA))
	omapKeyA := protocol.EncodeOMAPKey([]byte(canonA))
	omapIDA := protocol.OmapShardID(hA, cfg.OmapShardCnt)
	oidA := protocol.CounterOID(cfg.IngressID, omapIDA)

	st.Counters[oidA] = map[string]int64{omapKeyA: 100}

	// First batch: delta = 7
	batch1 := DeltaBatch{
		omapKeyA: &DeltaEntry{
			Canonical: canonA,
			Hash:      hA,
			Count:     7,
		},
	}

	// Set fails twice before success
	st.SetFailuresLeft = 2
	st.SetErrorToReturn = store.ErrRetryable

	err := fl.FlushBatch(ctx, batch1)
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
		if snap[omapKeyA] != 107 {
			t.Errorf("set attempt %d sent %d; want 107", idx+1, snap[omapKeyA])
		}
	}
	// 4. Committed total is 107
	if st.GetCounter(oidA, omapKeyA) != 107 {
		t.Errorf("committed total = %d; want 107", st.GetCounter(oidA, omapKeyA))
	}

	// Second batch: delta = 5
	batch2 := DeltaBatch{
		omapKeyA: &DeltaEntry{
			Canonical: canonA,
			Hash:      hA,
			Count:     5,
		},
	}

	err = fl.FlushBatch(ctx, batch2)
	if err != nil {
		t.Fatalf("FlushBatch 2 failed: %v", err)
	}

	// Check assertions for batch 2:
	// Total reads = 2 (1 per batch)
	if st.ReadCalls != 2 {
		t.Errorf("expected total 2 read calls, got %d", st.ReadCalls)
	}
	// Total set calls = 4 (3 from batch1 + 1 from batch2)
	if st.SetCalls != 4 {
		t.Errorf("expected total 4 set calls, got %d", st.SetCalls)
	}
	// Fourth attempt sent 112
	if st.SetHistory[3][omapKeyA] != 112 {
		t.Errorf("attempt 4 sent %d; want 112", st.SetHistory[3][omapKeyA])
	}
	if st.GetCounter(oidA, omapKeyA) != 112 {
		t.Errorf("committed total = %d; want 112", st.GetCounter(oidA, omapKeyA))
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
	fl := NewFlusher(&cfg, st, col)

	canonA := "overflow-key"
	hA := protocol.DJB32([]byte(canonA))
	omapKeyA := protocol.EncodeOMAPKey([]byte(canonA))
	omapIDA := protocol.OmapShardID(hA, cfg.OmapShardCnt)
	oidA := protocol.CounterOID(cfg.IngressID, omapIDA)

	// Pre-seed A near MaxInt64
	st.Counters[oidA] = map[string]int64{omapKeyA: math.MaxInt64 - 2}

	// Try to add 5 (overflows)
	batch := DeltaBatch{
		omapKeyA: &DeltaEntry{
			Canonical: canonA,
			Hash:      hA,
			Count:     5,
		},
	}

	err := fl.FlushBatch(ctx, batch)
	if err != nil {
		t.Fatalf("FlushBatch error: %v", err)
	}

	// Value must NOT be updated or wrapped
	if st.GetCounter(oidA, omapKeyA) != math.MaxInt64-2 {
		t.Errorf("counter changed after overflow attempt: %d", st.GetCounter(oidA, omapKeyA))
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
	fl := NewFlusher(&cfg, st, col)

	canonA := "test-schedule-fail"
	hA := protocol.DJB32([]byte(canonA))
	omapKeyA := protocol.EncodeOMAPKey([]byte(canonA))

	// Schedule always fails
	st.ScheduleFailuresLeft = 10
	st.ScheduleErrorToReturn = store.ErrRetryable

	batch := DeltaBatch{
		omapKeyA: &DeltaEntry{
			Canonical: canonA,
			Hash:      hA,
			Count:     3,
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
