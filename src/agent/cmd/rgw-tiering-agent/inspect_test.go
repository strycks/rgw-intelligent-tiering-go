// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit test for inspectObject CLI functionality (U-INS-01).
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.8, §6.4 (U-INS-01).
// Key Invariant: inspectObject returns correct step-based error and strictly sorted schedule_days for matching identity.
// Boundary: In-memory store tests without Ceph.

package main

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func TestU_INS_01(t *testing.T) {
	ctx := context.Background()
	cfg := &config.ResolvedConfig{
		CloseGraceMs: 15000,
	}
	ds := int64(60)
	clk := clock.NewFakeClock(time.Unix(100*60+20, 0)) // day 100
	tenant := "t1"
	bucketInst := "b1"
	key := "myobject"

	ctlStore := store.NewFakeControlStore()
	ctlStore.Set(tenant, bucketInst, &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	})

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()

	stores := InspectStores{
		Control:  ctlStore,
		State:    stateStore,
		Counter:  counterStore,
		Schedule: schedStore,
	}

	ingressIDs := []uint32{1, 2}

	// 1. ListOIDs error -> step "list_schedule"
	schedStore.NextListError = errors.New("list_oids failure")
	_, err := inspectObject(ctx, stores, cfg, ds, ingressIDs, tenant, bucketInst, key, clk)
	if err == nil {
		t.Fatal("expected error on ListOIDs failure, got nil")
	}
	var inspErr *InspectError
	if !errors.As(err, &inspErr) {
		t.Fatalf("expected *InspectError, got %T: %v", err, err)
	}
	if inspErr.Step != "list_schedule" {
		t.Fatalf("expected step list_schedule, got %s", inspErr.Step)
	}

	// 2. HasKey error -> step "has_key"
	// Insert schedule OID matching tenant/bucket/shardVer/shard so HasKey gets called
	schedOIDMatch := "105.t1.b1.0.0"
	if err := schedStore.Insert(ctx, schedOIDMatch, key); err != nil {
		t.Fatalf("Insert failed: %v", err)
	}
	schedStore.NextHasKeyError = errors.New("has_key failure")
	_, err = inspectObject(ctx, stores, cfg, ds, ingressIDs, tenant, bucketInst, key, clk)
	if err == nil {
		t.Fatal("expected error on HasKey failure, got nil")
	}
	if !errors.As(err, &inspErr) {
		t.Fatalf("expected *InspectError, got %T: %v", err, err)
	}
	if inspErr.Step != "has_key" {
		t.Fatalf("expected step has_key, got %s", inspErr.Step)
	}

	// 3. Counter overflow error -> step "read_counter"
	cntOID1 := protocol.CounterOID(tenant, bucketInst, 0, 1, 0)
	cntOID2 := protocol.CounterOID(tenant, bucketInst, 0, 2, 0)
	counterStore.Set(cntOID1, key, math.MaxInt64)
	counterStore.Set(cntOID2, key, 1)

	_, err = inspectObject(ctx, stores, cfg, ds, ingressIDs, tenant, bucketInst, key, clk)
	if err == nil {
		t.Fatal("expected error on counter overflow, got nil")
	}
	if !errors.As(err, &inspErr) {
		t.Fatalf("expected *InspectError, got %T: %v", err, err)
	}
	if inspErr.Step != "read_counter" {
		t.Fatalf("expected step read_counter, got %s", inspErr.Step)
	}

	// Reset counters to valid values
	counterStore.Set(cntOID1, key, 10)
	counterStore.Set(cntOID2, key, 5)

	// 4. Normal case: multiple schedule OIDs, only matching T/B/V/S and sorted ascending
	// Clear previous entries in schedStore
	schedStore = store.NewFakeScheduleStore()
	stores.Schedule = schedStore

	// Insert entries:
	// Matching T/B/V/S: days 105, 102, 104
	_ = schedStore.Insert(ctx, "105.t1.b1.0.0", key)
	_ = schedStore.Insert(ctx, "102.t1.b1.0.0", key)
	_ = schedStore.Insert(ctx, "104.t1.b1.0.0", key)
	// Non-matching entries (different bucket, shard version, shard)
	_ = schedStore.Insert(ctx, "101.t1.b2.0.0", key)
	_ = schedStore.Insert(ctx, "103.t1.b1.1.0", key)
	_ = schedStore.Insert(ctx, "100.t1.b1.0.1", key)

	out, err := inspectObject(ctx, stores, cfg, ds, ingressIDs, tenant, bucketInst, key, clk)
	if err != nil {
		t.Fatalf("unexpected error in normal inspect: %v", err)
	}

	if out.Tenant != tenant || out.BucketInstance != bucketInst {
		t.Fatalf("expected tenant=%s bucket=%s, got %s/%s", tenant, bucketInst, out.Tenant, out.BucketInstance)
	}
	if out.ShardVersion != 0 || out.Shard != 0 {
		t.Fatalf("expected shardVer=0 shard=0, got %d/%d", out.ShardVersion, out.Shard)
	}
	if out.Tot != 15 {
		t.Fatalf("expected tot=15, got %d", out.Tot)
	}

	wantDays := []int64{102, 104, 105}
	if !reflect.DeepEqual(out.ScheduleDays, wantDays) {
		t.Fatalf("expected schedule_days %v, got %v", wantDays, out.ScheduleDays)
	}
}
