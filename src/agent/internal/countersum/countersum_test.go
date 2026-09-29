// Purpose: Unit tests for countersum.Total.
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.8, §6.4 (U-CS-01).
// Key Invariant: Test absent, normal sum, error category preservation, and MaxInt64 overflow.
// Boundary: Uses FakeCounterStore.

package countersum

import (
	"context"
	"errors"
	"math"
	"syscall"
	"testing"

	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// U-CS-01: 3 ingress ID: absent, 5, 7; read error at the 2nd ID; MaxInt64 + 1 -> 12; error keeps its category; ErrCounterOverflow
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
// Assert: Items in the right order, Present, Raw byte, Total=5; ErrCounterInvalid; ErrCounterOverflow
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
