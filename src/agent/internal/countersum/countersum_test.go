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
