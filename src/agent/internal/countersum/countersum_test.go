// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for countersum.Total and TakeSnapshotParallel.
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.8, section 6.4 (U-CS-01); docs/PLANS/worker-v1/PLAN_v1.md §4.1, §9.1 (U-WO-01, U-WO-02).
// Key Invariant: Test absent, normal sum, error category preservation, MaxInt64 overflow, and parallel snapshot aggregation with barrier.
// Boundary: Uses FakeCounterStore and barrierCounterStore wrapper.

package countersum

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// U-CS-01: 3 ingress IDs: absent, 5, 7; read error on 2nd ID; MaxInt64 + 1 -> 12; error retains category; ErrCounterOverflow
func TestU_CS_01(t *testing.T) {
	ctx := context.Background()
	ingressIDs := []uint32{1, 2, 3}
	tenant := "tenant1"
	bucketInst := "bucket1"
	shardVer := uint64(1)
	shard := uint64(0)
	key := "obj-key"

	// Case 1: absent (ID 1), 5 (ID 2), 7 (ID 3) -> sum = 12
	fs := store.NewFakeCounterStore()
	oid2 := protocol.CounterOID(tenant, bucketInst, shardVer, 2, shard)
	oid3 := protocol.CounterOID(tenant, bucketInst, shardVer, 3, shard)
	fs.Set(oid2, key, 5)
	fs.Set(oid3, key, 7)

	tot, err := Total(ctx, fs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tot != 12 {
		t.Fatalf("expected sum 12, got %d", tot)
	}

	// Case 2: Read error on second ID (ID 2) -> preserves category
	fsErr := store.NewFakeCounterStore()
	fsErr.ReadHook = func(n int, oid, key string) error {
		if oid == oid2 {
			return store.MapReadError("read", oid, syscall.EACCES)
		}
		return nil
	}
	_, err = Total(ctx, fsErr, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, store.ErrPermanent) {
		t.Fatalf("expected store.ErrPermanent, got %v", err)
	}
	if !errors.Is(err, syscall.EACCES) {
		t.Fatalf("expected syscall.EACCES, got %v", err)
	}

	// Case 3: MaxInt64 + 1 -> ErrCounterOverflow
	fsOverflow := store.NewFakeCounterStore()
	oid1 := protocol.CounterOID(tenant, bucketInst, shardVer, 1, shard)
	fsOverflow.Set(oid1, key, math.MaxInt64)
	fsOverflow.Set(oid2, key, 1)

	_, err = Total(ctx, fsOverflow, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err == nil {
		t.Fatal("expected overflow error, got nil")
	}
	if !errors.Is(err, store.ErrCounterOverflow) {
		t.Fatalf("expected store.ErrCounterOverflow, got %v", err)
	}
}

// U-CS-02: IDs [1,2]: I1 raw "5", I2 absent; then I2 raw "00"; then I1=MaxInt64, I2=1
// Assert: Items in order, Present, Raw byte, Total=5; ErrCounterInvalid; ErrCounterOverflow
func TestU_CS_02(t *testing.T) {
	ctx := context.Background()
	ingressIDs := []uint32{1, 2}
	tenant := "tenant1"
	bucketInst := "bucket1"
	shardVer := uint64(1)
	shard := uint64(0)
	key := "obj-key"

	oid1 := protocol.CounterOID(tenant, bucketInst, shardVer, 1, shard)
	oid2 := protocol.CounterOID(tenant, bucketInst, shardVer, 2, shard)

	// Step 1: I1 raw "5", I2 absent
	fs := store.NewFakeCounterStore()
	fs.SetRaw(oid1, key, "5")

	snap, err := TakeSnapshot(ctx, fs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err != nil {
		t.Fatalf("step 1 TakeSnapshot failed: %v", err)
	}
	if len(snap.Items) != 2 {
		t.Fatalf("step 1 expected 2 items, got %d", len(snap.Items))
	}
	// Item 0: ID 1, Present=true, Raw="5", Value=5
	if snap.Items[0].IngressID != 1 || !snap.Items[0].Present || string(snap.Items[0].Raw) != "5" || snap.Items[0].Value != 5 {
		t.Fatalf("step 1 item 0 mismatch: %+v", snap.Items[0])
	}
	// Item 1: ID 2, Present=false, Raw=nil, Value=0
	if snap.Items[1].IngressID != 2 || snap.Items[1].Present || len(snap.Items[1].Raw) != 0 || snap.Items[1].Value != 0 {
		t.Fatalf("step 1 item 1 mismatch: %+v", snap.Items[1])
	}
	if snap.Total != 5 {
		t.Fatalf("step 1 expected total 5, got %d", snap.Total)
	}

	// Step 2: I2 raw "00" (invalid canonical int64) -> ErrCounterInvalid
	fs.SetRaw(oid2, key, "00")
	_, err = TakeSnapshot(ctx, fs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err == nil || !errors.Is(err, store.ErrCounterInvalid) {
		t.Fatalf("step 2 expected ErrCounterInvalid, got %v", err)
	}

	// Step 3: I1=MaxInt64, I2=1 -> ErrCounterOverflow
	fsOverflow := store.NewFakeCounterStore()
	fsOverflow.Set(oid1, key, math.MaxInt64)
	fsOverflow.Set(oid2, key, 1)
	_, err = TakeSnapshot(ctx, fsOverflow, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err == nil || !errors.Is(err, store.ErrCounterOverflow) {
		t.Fatalf("step 3 expected ErrCounterOverflow, got %v", err)
	}
}

type barrierCounterStore struct {
	store.CounterStore
	mu       sync.Mutex
	k        int
	entered  int
	gate     chan struct{}
	timedOut bool
	err      error
	inFlight atomic.Int64
}

func newBarrierCounterStore(cs store.CounterStore, k int) *barrierCounterStore {
	return &barrierCounterStore{
		CounterStore: cs,
		k:            k,
		gate:         make(chan struct{}),
	}
}

func (b *barrierCounterStore) ReadRaw(ctx context.Context, oid, key string) ([]byte, bool, error) {
	b.inFlight.Add(1)
	defer b.inFlight.Add(-1)

	b.mu.Lock()
	b.entered++
	if b.entered == b.k {
		close(b.gate)
	}
	gate := b.gate
	b.mu.Unlock()

	select {
	case <-gate:
	case <-time.After(2 * time.Second):
		b.mu.Lock()
		b.timedOut = true
		b.err = fmt.Errorf("barrier timed out waiting for %d calls, got %d", b.k, b.entered)
		b.mu.Unlock()
	}

	return b.CounterStore.ReadRaw(ctx, oid, key)
}

// U-WO-01: TakeSnapshotParallel with 3 ingress IDs: 3 ReadRaw enter barrier concurrently;
// Items in ingress order; Items and Total match TakeSnapshot with mixed present/absent counters;
// 1 ingress does not pass through barrier.
func TestU_WO_01(t *testing.T) {
	ctx := context.Background()
	ingressIDs := []uint32{1, 2, 3}
	tenant := "tenant1"
	bucketInst := "bucket1"
	shardVer := uint64(1)
	shard := uint64(0)
	key := "obj-key"

	fs := store.NewFakeCounterStore()
	oid1 := protocol.CounterOID(tenant, bucketInst, shardVer, 1, shard)
	oid3 := protocol.CounterOID(tenant, bucketInst, shardVer, 3, shard)
	fs.Set(oid1, key, 5)
	// ID 2 absent
	fs.Set(oid3, key, 7)

	bcs := newBarrierCounterStore(fs, 3)

	snapPar, err := TakeSnapshotParallel(ctx, bcs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err != nil {
		t.Fatalf("TakeSnapshotParallel failed: %v", err)
	}
	if bcs.timedOut || bcs.err != nil {
		t.Fatalf("barrier error: timedOut=%v err=%v", bcs.timedOut, bcs.err)
	}
	if bcs.entered != 3 {
		t.Fatalf("expected 3 calls to barrier, got %d", bcs.entered)
	}

	snapSeq, err := TakeSnapshot(ctx, fs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
	if err != nil {
		t.Fatalf("TakeSnapshot failed: %v", err)
	}

	if snapPar.Total != snapSeq.Total || snapPar.Total != 12 {
		t.Fatalf("expected total 12, got parallel=%d seq=%d", snapPar.Total, snapSeq.Total)
	}
	if len(snapPar.Items) != len(snapSeq.Items) || len(snapPar.Items) != 3 {
		t.Fatalf("expected 3 items, got %d", len(snapPar.Items))
	}
	for i := range snapPar.Items {
		p := snapPar.Items[i]
		s := snapSeq.Items[i]
		if p.IngressID != s.IngressID || p.Present != s.Present || p.Value != s.Value || string(p.Raw) != string(s.Raw) || p.OID != s.OID {
			t.Fatalf("item %d mismatch: par=%+v seq=%+v", i, p, s)
		}
	}

	// 1 ingress: does not pass through barrier (direct sequential call)
	snapSingle, err := TakeSnapshotParallel(ctx, fs, []uint32{1}, tenant, bucketInst, shardVer, shard, key)
	if err != nil {
		t.Fatalf("1 ingress TakeSnapshotParallel failed: %v", err)
	}
	if snapSingle.Total != 5 || len(snapSingle.Items) != 1 || !snapSingle.Items[0].Present {
		t.Fatalf("1 ingress unexpected snapshot: %+v", snapSingle)
	}
}

// U-WO-02: TakeSnapshotParallel error ordering and in-flight cleanup.
// ingress 2 and 3 read error -> wraps ingress 2 error;
// ingress 1 corrupt and ingress 3 read error -> ErrCounterInvalid;
// ingress 1 read error and ingress 2 corrupt -> wraps ingress 1 error;
// overflow -> ErrCounterOverflow;
// no ReadRaw in-flight when function returns.
func TestU_WO_02(t *testing.T) {
	ctx := context.Background()
	ingressIDs := []uint32{1, 2, 3}
	tenant := "tenant1"
	bucketInst := "bucket1"
	shardVer := uint64(1)
	shard := uint64(0)
	key := "obj-key"

	oid1 := protocol.CounterOID(tenant, bucketInst, shardVer, 1, shard)
	oid2 := protocol.CounterOID(tenant, bucketInst, shardVer, 2, shard)
	oid3 := protocol.CounterOID(tenant, bucketInst, shardVer, 3, shard)

	// Sub-case 1: ingress 2 and 3 read error -> error wraps ingress 2 error
	t.Run("err_ingress_2_and_3", func(t *testing.T) {
		fs := store.NewFakeCounterStore()
		fs.Set(oid1, key, 5)
		err2 := errors.New("read error on ingress 2")
		err3 := errors.New("read error on ingress 3")
		fs.ReadRawHook = func(n int, oid, k string) error {
			if oid == oid2 {
				return err2
			}
			if oid == oid3 {
				return err3
			}
			return nil
		}
		bcs := newBarrierCounterStore(fs, 3)
		_, err := TakeSnapshotParallel(ctx, bcs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !errors.Is(err, err2) {
			t.Fatalf("expected error wrapping ingress 2 (%v), got %v", err2, err)
		}
		if bcs.inFlight.Load() != 0 {
			t.Fatalf("expected 0 inFlight, got %d", bcs.inFlight.Load())
		}
	})

	// Sub-case 2: ingress 1 corrupt and ingress 3 read error -> ErrCounterInvalid
	t.Run("corrupt_1_err_3", func(t *testing.T) {
		fs := store.NewFakeCounterStore()
		fs.SetRaw(oid1, key, "not-a-number")
		fs.Set(oid2, key, 5)
		err3 := errors.New("read error on ingress 3")
		fs.ReadRawHook = func(n int, oid, k string) error {
			if oid == oid3 {
				return err3
			}
			return nil
		}
		bcs := newBarrierCounterStore(fs, 3)
		_, err := TakeSnapshotParallel(ctx, bcs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !errors.Is(err, store.ErrCounterInvalid) {
			t.Fatalf("expected ErrCounterInvalid, got %v", err)
		}
		if bcs.inFlight.Load() != 0 {
			t.Fatalf("expected 0 inFlight, got %d", bcs.inFlight.Load())
		}
	})

	// Sub-case 3: ingress 1 read error and ingress 2 corrupt -> wraps ingress 1 error
	t.Run("err_1_corrupt_2", func(t *testing.T) {
		fs := store.NewFakeCounterStore()
		err1 := errors.New("read error on ingress 1")
		fs.SetRaw(oid2, key, "not-a-number")
		fs.Set(oid3, key, 5)
		fs.ReadRawHook = func(n int, oid, k string) error {
			if oid == oid1 {
				return err1
			}
			return nil
		}
		bcs := newBarrierCounterStore(fs, 3)
		_, err := TakeSnapshotParallel(ctx, bcs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !errors.Is(err, err1) {
			t.Fatalf("expected error wrapping ingress 1 (%v), got %v", err1, err)
		}
		if bcs.inFlight.Load() != 0 {
			t.Fatalf("expected 0 inFlight, got %d", bcs.inFlight.Load())
		}
	})

	// Sub-case 4: overflow -> ErrCounterOverflow
	t.Run("overflow", func(t *testing.T) {
		fs := store.NewFakeCounterStore()
		fs.Set(oid1, key, math.MaxInt64)
		fs.Set(oid2, key, 1)
		fs.Set(oid3, key, 0)
		bcs := newBarrierCounterStore(fs, 3)
		_, err := TakeSnapshotParallel(ctx, bcs, ingressIDs, tenant, bucketInst, shardVer, shard, key)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !errors.Is(err, store.ErrCounterOverflow) {
			t.Fatalf("expected ErrCounterOverflow, got %v", err)
		}
		if bcs.inFlight.Load() != 0 {
			t.Fatalf("expected 0 inFlight, got %d", bcs.inFlight.Load())
		}
	})
}
