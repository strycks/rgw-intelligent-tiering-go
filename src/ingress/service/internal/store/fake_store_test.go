// SPDX-License-Identifier: LGPL-2.1-or-later

package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/retry"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func TestBucketControlAutoBootstrap(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b1"}

	// First access: Not yet in store (ENOENT) -> Auto bootstrap exclusive
	ctrl, err := cache.GetOrCreate(ctx, b1, "my-bucket")
	if err != nil {
		t.Fatalf("GetOrCreate failed: %v", err)
	}

	if ctrl.BucketName != "my-bucket" {
		t.Errorf("BucketName = %q; want my-bucket", ctrl.BucketName)
	}
	if ctrl.ShardVersion != 0 {
		t.Errorf("ShardVersion = %d; want 0", ctrl.ShardVersion)
	}
	if ctrl.NumShards != 65536 {
		t.Errorf("NumShards = %d; want 65536", ctrl.NumShards)
	}
	if ctrl.ReshardStatus != "ACTIVE" {
		t.Errorf("ReshardStatus = %q; want ACTIVE", ctrl.ReshardStatus)
	}
	if ctrl.TargetNumShards != 65536 {
		t.Errorf("TargetNumShards = %d; want 65536", ctrl.TargetNumShards)
	}

	// Verify exclusive create was called once on store
	if st.ControlCreateCalls != 1 {
		t.Errorf("ControlCreateCalls = %d; want 1", st.ControlCreateCalls)
	}

	// Subsequent access: Cache hit! No additional store calls
	ctrl2, err := cache.GetOrCreate(ctx, b1, "my-bucket")
	if err != nil {
		t.Fatalf("GetOrCreate second time failed: %v", err)
	}
	if ctrl2.NumShards != 65536 {
		t.Errorf("ctrl2.NumShards = %d; want 65536", ctrl2.NumShards)
	}
	// Calls count remains 1
	if st.ControlCreateCalls != 1 || st.ControlReadCalls != 1 {
		t.Errorf("expected 1 create and 1 read call total, got %d creates, %d reads",
			st.ControlCreateCalls, st.ControlReadCalls)
	}
}

func TestBucketControlExistingPreserved(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	b1 := protocol.BucketID{Tenant: "", Instance: "existing-inst"}

	// Prepopulate control V=3, M=131072 in store (previously resharded)
	st.Controls[b1.String()] = &BucketControl{
		BucketName:      "existing-bucket",
		ShardVersion:    3,
		NumShards:       131072,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 131072,
	}

	ctrl, err := cache.GetOrCreate(ctx, b1, "existing-bucket")
	if err != nil {
		t.Fatalf("GetOrCreate failed: %v", err)
	}

	// Invariant: Must preserve existing V=3, M=131072, never rollback to default 0/65536
	if ctrl.ShardVersion != 3 || ctrl.NumShards != 131072 {
		t.Errorf("got V=%d, M=%d; want V=3, M=131072", ctrl.ShardVersion, ctrl.NumShards)
	}
	if st.ControlCreateCalls != 0 {
		t.Errorf("ControlCreateCalls = %d; want 0 for existing bucket", st.ControlCreateCalls)
	}
}

func TestBucketControlConcurrentBootstrapEEXIST(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	b1 := protocol.BucketID{Tenant: "t", Instance: "race-b"}

	// Simulate race between two ingress nodes:
	// When this node invokes CreateBucketControlExclusive, peer has just committed (EEXIST)
	st.ControlCreateEexistTrigger = true
	// Prepare control record created by the competing peer
	st.Controls[b1.String()] = &BucketControl{
		BucketName:      "race-bucket",
		ShardVersion:    0,
		NumShards:       65536,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}

	ctrl, err := cache.GetOrCreate(ctx, b1, "race-bucket")
	if err != nil {
		t.Fatalf("GetOrCreate with EEXIST race failed: %v", err)
	}
	if ctrl.NumShards != 65536 {
		t.Errorf("NumShards = %d; want 65536", ctrl.NumShards)
	}
}

func TestBucketControlReshardingBlocked(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	b1 := protocol.BucketID{Tenant: "", Instance: "resharding-b"}
	st.Controls[b1.String()] = &BucketControl{
		BucketName:      "resharding-bucket",
		ShardVersion:    1,
		NumShards:       65536,
		ReshardStatus:   "RESHARDING",
		TargetNumShards: 131072,
	}

	_, err := cache.GetOrCreate(ctx, b1, "resharding-bucket")
	if !errors.Is(err, ErrControlResharding) {
		t.Errorf("expected ErrControlResharding, got %v", err)
	}
}

func TestBucketControlNameRepair(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	b1 := protocol.BucketID{Tenant: "", Instance: "inst-repair"}
	st.Controls[b1.String()] = &BucketControl{
		BucketName:      "old-name",
		ShardVersion:    2,
		NumShards:       131072,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 131072,
	}

	// 1. Cold cache read with newer authoritative name: repairs store, returns new name (section 25.4)
	ctrl, err := cache.GetOrCreate(ctx, b1, "new-name")
	if err != nil {
		t.Fatalf("cold cache GetOrCreate failed: %v", err)
	}
	if ctrl.BucketName != "new-name" {
		t.Errorf("expected BucketName = %q; got %q", "new-name", ctrl.BucketName)
	}
	// Routing fields must remain untouched
	if ctrl.ShardVersion != 2 || ctrl.NumShards != 131072 || ctrl.ReshardStatus != "ACTIVE" {
		t.Errorf("routing fields modified during name repair: %+v", ctrl)
	}
	// Persisted store must also be updated
	if st.Controls[b1.String()].BucketName != "new-name" {
		t.Errorf("persisted bucket name = %q; want %q", st.Controls[b1.String()].BucketName, "new-name")
	}
	if st.NameRepairCalls != 1 {
		t.Errorf("NameRepairCalls = %d; want 1", st.NameRepairCalls)
	}

	// 2. Warm cache read with yet another authoritative name: repairs store and updates cached snapshot
	ctrlWarm, err := cache.GetOrCreate(ctx, b1, "third-name")
	if err != nil {
		t.Fatalf("warm cache GetOrCreate failed: %v", err)
	}
	if ctrlWarm.BucketName != "third-name" {
		t.Errorf("expected warm repaired name = %q; got %q", "third-name", ctrlWarm.BucketName)
	}
	if st.Controls[b1.String()].BucketName != "third-name" {
		t.Errorf("persisted bucket name = %q; want %q", st.Controls[b1.String()].BucketName, "third-name")
	}
	if st.NameRepairCalls != 2 {
		t.Errorf("NameRepairCalls = %d; want 2", st.NameRepairCalls)
	}

	// 3. Name repair after EEXIST race (section 25.4)
	b2 := protocol.BucketID{Tenant: "t", Instance: "inst-eexist-repair"}
	st.ControlCreateEexistTrigger = true
	st.Controls[b2.String()] = &BucketControl{
		BucketName:      "peer-created-old-name",
		ShardVersion:    1,
		NumShards:       65536,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}

	ctrlEexist, err := cache.GetOrCreate(ctx, b2, "my-authoritative-name")
	if err != nil {
		t.Fatalf("after-EEXIST GetOrCreate failed: %v", err)
	}
	if ctrlEexist.BucketName != "my-authoritative-name" {
		t.Errorf("expected after-EEXIST repaired name = %q; got %q", "my-authoritative-name", ctrlEexist.BucketName)
	}
	if st.Controls[b2.String()].BucketName != "my-authoritative-name" {
		t.Errorf("persisted store name = %q; want %q", st.Controls[b2.String()].BucketName, "my-authoritative-name")
	}

	// 4. Assert-exists failure: repair on non-existent object must fail and NOT create partial control (section 25.4)
	nonExistentBucket := protocol.BucketID{Tenant: "none", Instance: "non-existent"}
	repairErr := st.RepairBucketName(ctx, nonExistentBucket, "ghost-bucket")
	if !errors.Is(repairErr, ErrObjectNotFound) {
		t.Errorf("expected ErrObjectNotFound on non-existent bucket repair, got: %v", repairErr)
	}
	if _, created := st.Controls[nonExistentBucket.String()]; created {
		t.Errorf("RepairBucketName must NOT create object if assert-exists fails")
	}
}

func TestBucketControlValidationBounds(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	// 1. Shard count 2^32 is accepted (section 25.7)
	b1 := protocol.BucketID{Tenant: "", Instance: "max-shards"}
	st.Controls[b1.String()] = &BucketControl{
		BucketName:      "b-max-shards",
		ShardVersion:    0,
		NumShards:       MaxShardCount, // 2^32
		ReshardStatus:   "ACTIVE",
		TargetNumShards: MaxShardCount,
	}
	ctrl, err := cache.GetOrCreate(ctx, b1, "b-max-shards")
	if err != nil {
		t.Fatalf("expected 2^32 shards accepted, got error: %v", err)
	}
	if ctrl.NumShards != MaxShardCount {
		t.Errorf("NumShards = %d; want %d", ctrl.NumShards, MaxShardCount)
	}

	// 2. Shard count 2^32 + 1 is rejected (section 25.7)
	b2 := protocol.BucketID{Tenant: "", Instance: "overflow-shards"}
	st.Controls[b2.String()] = &BucketControl{
		BucketName:      "b-overflow-shards",
		ShardVersion:    0,
		NumShards:       MaxShardCount + 1,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: MaxShardCount,
	}
	_, err2 := cache.GetOrCreate(ctx, b2, "b-overflow-shards")
	if !errors.Is(err2, ErrControlCorrupt) {
		t.Errorf("expected ErrControlCorrupt for 2^32 + 1 shards, got %v", err2)
	}

	// 3. Shard count 0 is rejected
	b3 := protocol.BucketID{Tenant: "", Instance: "zero-shards"}
	st.Controls[b3.String()] = &BucketControl{
		BucketName:      "b-zero-shards",
		ShardVersion:    0,
		NumShards:       0,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}
	_, err3 := cache.GetOrCreate(ctx, b3, "b-zero-shards")
	if !errors.Is(err3, ErrControlCorrupt) {
		t.Errorf("expected ErrControlCorrupt for 0 shards, got %v", err3)
	}

	// 4. Invalid reshard status is rejected
	b4 := protocol.BucketID{Tenant: "", Instance: "bad-status"}
	st.Controls[b4.String()] = &BucketControl{
		BucketName:      "b-bad-status",
		ShardVersion:    0,
		NumShards:       65536,
		ReshardStatus:   "UNKNOWN_STATUS",
		TargetNumShards: 65536,
	}
	_, err4 := cache.GetOrCreate(ctx, b4, "b-bad-status")
	if !errors.Is(err4, ErrControlCorrupt) {
		t.Errorf("expected ErrControlCorrupt for UNKNOWN_STATUS, got %v", err4)
	}

	// 5. BucketName containing prohibited byte 0xFF is rejected
	b5 := protocol.BucketID{Tenant: "", Instance: "bad-name"}
	st.Controls[b5.String()] = &BucketControl{
		BucketName:      "b\xFFname",
		ShardVersion:    0,
		NumShards:       65536,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 65536,
	}
	_, err5 := cache.GetOrCreate(ctx, b5, "b\xFFname")
	if !errors.Is(err5, ErrControlCorrupt) {
		t.Errorf("expected ErrControlCorrupt for bucket_name with 0xFF, got %v", err5)
	}
}

func TestBucketControlSingleflightCoalescing(t *testing.T) {
	st := NewFakeStore()
	collector := observability.NewCollector()
	cache := NewBucketControlCache(st, collector)
	ctx := context.Background()

	b1 := protocol.BucketID{Tenant: "t", Instance: "b-coalesce"}

	// Run 20 concurrent goroutines querying the uncached bucket simultaneously
	var wg sync.WaitGroup
	errs := make([]error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = cache.GetOrCreate(ctx, b1, "b-name")
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("worker %d got error: %v", i, err)
		}
	}

	// Singleflight coalescing must ensure only 1 create call executes
	if st.ControlCreateCalls != 1 {
		t.Errorf("ControlCreateCalls = %d; want 1 due to coalescing", st.ControlCreateCalls)
	}
}

func TestBucketControlSharedBudget(t *testing.T) {
	ctx := context.Background()

	// 1. max_attempts = 1: Cache miss calls Read -> ENOENT (attempt 1), exhausts budget before Create!
	{
		st := NewFakeStore()
		cache := NewBucketControlCache(st, observability.NewCollector())
		b := protocol.BucketID{Tenant: "t", Instance: "b-max1"}
		budget := retry.NewRetryBudget(1, 10*time.Second, 10*time.Millisecond, 100*time.Millisecond)

		ctrl, err := cache.GetOrCreateWithBudget(ctx, b, "name1", budget, nil)
		if ctrl != nil || !errors.Is(err, ErrBudgetExhausted) {
			t.Fatalf("expected ErrBudgetExhausted with max_attempts=1, got ctrl=%v err=%v", ctrl, err)
		}
		if st.ControlReadCalls != 1 {
			t.Errorf("ControlReadCalls = %d; want 1", st.ControlReadCalls)
		}
		if st.ControlCreateCalls != 0 {
			t.Errorf("ControlCreateCalls = %d; want 0 (must not create after exhausting 1 attempt)", st.ControlCreateCalls)
		}
	}

	// 2. Shared budget across Read -> Create(EEXIST) -> Readback -> NameRepair:
	// Needs 4 attempts:
	// Attempt 1: Read (ENOENT)
	// Attempt 2: Create (returns EEXIST)
	// Attempt 3: Readback (success, returns stale name)
	// Attempt 4: Repair (updates name)
	{
		st := NewFakeStore()
		cache := NewBucketControlCache(st, observability.NewCollector())
		b := protocol.BucketID{Tenant: "t", Instance: "b-shared4"}

		// Trigger EEXIST on create and populate existing record with stale name
		st.ControlCreateEexistTrigger = true
		st.EexistControlToSet = &BucketControl{
			BucketName:      "stale-name",
			ShardVersion:    1,
			NumShards:       16,
			ReshardStatus:   "ACTIVE",
			TargetNumShards: 16,
		}

		// With budget max_attempts = 3: exhausts before name repair!
		budget3 := retry.NewRetryBudget(3, 10*time.Second, 10*time.Millisecond, 100*time.Millisecond)
		ctrl, err := cache.GetOrCreateWithBudget(ctx, b, "new-name", budget3, nil)
		if ctrl != nil || !errors.Is(err, ErrBudgetExhausted) {
			t.Fatalf("expected ErrBudgetExhausted with 3 attempts before name repair, got ctrl=%v err=%v", ctrl, err)
		}

		// With budget max_attempts = 4: succeeds and completes all 4 phases!
		st2 := NewFakeStore()
		cache2 := NewBucketControlCache(st2, observability.NewCollector())
		st2.ControlCreateEexistTrigger = true
		st2.EexistControlToSet = &BucketControl{
			BucketName:      "stale-name",
			ShardVersion:    1,
			NumShards:       16,
			ReshardStatus:   "ACTIVE",
			TargetNumShards: 16,
		}

		budget4 := retry.NewRetryBudget(4, 10*time.Second, 10*time.Millisecond, 100*time.Millisecond)
		ctrl4, err4 := cache2.GetOrCreateWithBudget(ctx, b, "new-name", budget4, nil)
		if err4 != nil {
			t.Fatalf("expected success with 4 attempts, got err=%v", err4)
		}
		if ctrl4.BucketName != "new-name" {
			t.Errorf("BucketName = %q; want new-name", ctrl4.BucketName)
		}
		if st2.NameRepairCalls != 1 {
			t.Errorf("NameRepairCalls = %d; want 1", st2.NameRepairCalls)
		}
	}

	// 3. Cache hit consumes 0 backend calls
	{
		st := NewFakeStore()
		cache := NewBucketControlCache(st, observability.NewCollector())
		b := protocol.BucketID{Tenant: "t", Instance: "b-hit"}

		// Pre-populate cache directly
		cache.GetOrCreate(ctx, b, "hit-name") // populates
		initialReadCalls := st.ControlReadCalls
		initialCreateCalls := st.ControlCreateCalls

		// Query again with budget max_attempts = 1
		budget := retry.NewRetryBudget(1, 10*time.Second, 10*time.Millisecond, 100*time.Millisecond)
		ctrl, err := cache.GetOrCreateWithBudget(ctx, b, "hit-name", budget, nil)
		if err != nil || ctrl == nil {
			t.Fatalf("cache hit failed: %v", err)
		}
		if st.ControlReadCalls != initialReadCalls || st.ControlCreateCalls != initialCreateCalls {
			t.Errorf("cache hit made backend calls: reads %d->%d, creates %d->%d",
				initialReadCalls, st.ControlReadCalls, initialCreateCalls, st.ControlCreateCalls)
		}
		if budget.Attempts() != 0 {
			t.Errorf("cache hit consumed %d attempts, want 0", budget.Attempts())
		}
	}

	// 4. Follower elapsed budget expires while leader is blocked:
	// Follower returns ErrBudgetExhausted; leader completes later and publishes snapshot!
	{
		st := NewFakeStore()
		cache := NewBucketControlCache(st, observability.NewCollector())
		b := protocol.BucketID{Tenant: "t", Instance: "b-follower-timeout"}

		leaderStart := make(chan struct{})
		leaderUnblock := make(chan struct{})
		st.BlockControlReadCh = leaderUnblock

		var wg sync.WaitGroup
		wg.Add(2)

		var followerErr error
		var leaderCtrl *BucketControl
		var leaderErr error

		// Leader goroutine
		go func() {
			defer wg.Done()
			budgetLeader := retry.NewRetryBudget(5, 5*time.Second, 10*time.Millisecond, 100*time.Millisecond)
			close(leaderStart)
			leaderCtrl, leaderErr = cache.GetOrCreateWithBudget(ctx, b, "lead-name", budgetLeader, nil)
		}()

		// Follower goroutine with short elapsed budget
		go func() {
			defer wg.Done()
			<-leaderStart
			time.Sleep(2 * time.Millisecond) // Ensure leader acquired inflight
			budgetFollower := retry.NewRetryBudget(5, 20*time.Millisecond, 10*time.Millisecond, 100*time.Millisecond)
			_, followerErr = cache.GetOrCreateWithBudget(ctx, b, "lead-name", budgetFollower, nil)
			// Unblock leader after follower times out
			close(leaderUnblock)
		}()

		wg.Wait()

		if !errors.Is(followerErr, ErrBudgetExhausted) {
			t.Errorf("follower expected ErrBudgetExhausted, got %v", followerErr)
		}
		if leaderErr != nil || leaderCtrl == nil {
			t.Errorf("leader expected success, got ctrl=%v err=%v", leaderCtrl, leaderErr)
		}

		// Subsequent lookup hits cache
		budgetNext := retry.NewRetryBudget(1, 10*time.Second, 10*time.Millisecond, 100*time.Millisecond)
		ctrlHit, errHit := cache.GetOrCreateWithBudget(ctx, b, "lead-name", budgetNext, nil)
		if errHit != nil || ctrlHit == nil {
			t.Fatalf("subsequent lookup failed: %v", errHit)
		}
		if budgetNext.Attempts() != 0 {
			t.Errorf("subsequent lookup consumed %d attempts, want 0", budgetNext.Attempts())
		}
	}
}

// TestU_ING_ERR_01 tests ErrControlCorrupt wrapping ErrPermanent per FIX_v1 section 7.1.
func TestU_ING_ERR_01(t *testing.T) {
	// 1. ErrControlCorrupt wraps ErrPermanent
	if !errors.Is(ErrControlCorrupt, ErrPermanent) {
		t.Fatal("expected errors.Is(ErrControlCorrupt, ErrPermanent) to be true")
	}

	// 2. ParseBucketControl error with missing fields satisfies both
	missingFields := map[string][]byte{
		"bucket_name": []byte("mybucket"),
		// missing shard_version, num_shards, reshard_status, target_num_shards
	}
	_, err := protocol.ParseBucketControl(missingFields)
	if err == nil {
		t.Fatal("expected error from ParseBucketControl with missing fields, got nil")
	}
	if !errors.Is(err, ErrControlCorrupt) {
		t.Fatalf("expected errors.Is(err, ErrControlCorrupt) to be true, got: %v", err)
	}
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("expected errors.Is(err, ErrPermanent) to be true, got: %v", err)
	}
	if !IsPermanent(err) {
		t.Fatalf("expected IsPermanent(err) to be true, got false")
	}
}

// TestU_ICAS_01 tests FakeStore CASCounters 3 keys per PLAN_v1 section 15.1.
func TestU_ICAS_01(t *testing.T) {
	ctx := context.Background()
	st := NewFakeStore()
	oid := "counter_oid_1"

	// Setup: k1 absent, k2 valid (10), k3 invalid raw ("007")
	st.Counters[oid] = map[string]int64{"k2": 10}
	st.SetRawCounter(oid, "k3", "007")

	// (a) all expect match (1 absent, 1 valid, 1 invalid raw "007")
	expectMatch := map[string][]byte{
		"k1": {},
		"k2": []byte("10"),
		"k3": []byte("007"),
	}
	totals := map[string]int64{
		"k1": 1,
		"k2": 15,
		"k3": 3,
	}

	err := st.CASCounters(ctx, oid, expectMatch, totals)
	if err != nil {
		t.Fatalf("(a) CASCounters failed: %v", err)
	}

	// 3 keys = totals, RawCounters of invalid key deleted
	if st.GetCounter(oid, "k1") != 1 || st.GetCounter(oid, "k2") != 15 || st.GetCounter(oid, "k3") != 3 {
		t.Fatalf("(a) unexpected counter values: k1=%d k2=%d k3=%d",
			st.GetCounter(oid, "k1"), st.GetCounter(oid, "k2"), st.GetCounter(oid, "k3"))
	}
	if st.RawCounters[oid] != nil {
		if _, ok := st.RawCounters[oid]["k3"]; ok {
			t.Fatalf("(a) expected k3 in RawCounters to be deleted")
		}
	}

	// (b) 1 wrong key
	expectMismatch := map[string][]byte{
		"k1": []byte("99"), // wrong (actual k1 is 1)
		"k2": []byte("15"),
		"k3": []byte("3"),
	}
	totals2 := map[string]int64{
		"k1": 20,
		"k2": 30,
		"k3": 40,
	}

	historyLenBefore := len(st.SetHistory)
	err2 := st.CASCounters(ctx, oid, expectMismatch, totals2)
	if !errors.Is(err2, ErrCASConflict) {
		t.Fatalf("(b) expected ErrCASConflict, got %v", err2)
	}

	// ErrCASConflict, all 3 keys retain old values, SetHistory not added
	if st.GetCounter(oid, "k1") != 1 || st.GetCounter(oid, "k2") != 15 || st.GetCounter(oid, "k3") != 3 {
		t.Fatalf("(b) counters changed on conflict: k1=%d k2=%d k3=%d",
			st.GetCounter(oid, "k1"), st.GetCounter(oid, "k2"), st.GetCounter(oid, "k3"))
	}
	if len(st.SetHistory) != historyLenBefore {
		t.Fatalf("(b) expected SetHistory not added on conflict, got len %d want %d",
			len(st.SetHistory), historyLenBefore)
	}
}

// TestU_ICAS_09 tests fence old op: counter 112, CASCounters(expect "100", totals 107) -> ErrCASConflict, value remains 112 per PLAN_v1 section 15.1.
func TestU_ICAS_09(t *testing.T) {
	ctx := context.Background()
	st := NewFakeStore()
	oid := "counter_oid_fence"

	st.Counters[oid] = map[string]int64{"obj1": 112}

	expect := map[string][]byte{"obj1": []byte("100")}
	totals := map[string]int64{"obj1": 107}

	err := st.CASCounters(ctx, oid, expect, totals)
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("expected ErrCASConflict, got %v", err)
	}
	if st.GetCounter(oid, "obj1") != 112 {
		t.Fatalf("expected counter obj1 to remain 112, got %d", st.GetCounter(oid, "obj1"))
	}
}

// TestU_ICTL_01 tests cache control status DELETED then PURGED for 2 buckets per PLAN_v1 section 15.1.
func TestU_ICTL_01(t *testing.T) {
	ctx := context.Background()
	st := NewFakeStore()
	col := observability.NewCollector()
	cache := NewBucketControlCache(st, col)

	b1 := protocol.BucketID{Tenant: "t1", Instance: "b-del"}
	b2 := protocol.BucketID{Tenant: "t1", Instance: "b-purge"}

	st.Controls[b1.String()] = &BucketControl{
		BucketName:      "b-del",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusDeleted,
		TargetNumShards: 64,
		DeletedDay:      20000,
	}
	st.Controls[b2.String()] = &BucketControl{
		BucketName:      "b-purge",
		ShardVersion:    0,
		NumShards:       64,
		ReshardStatus:   protocol.ControlStatusPurged,
		TargetNumShards: 64,
		DeletedDay:      20000,
	}

	// First call bucket 1 -> ErrControlDeleted, IsPermanent=false
	_, err1 := cache.GetOrCreate(ctx, b1, "b-del")
	if !errors.Is(err1, ErrControlDeleted) {
		t.Fatalf("b1 expected ErrControlDeleted, got %v", err1)
	}
	if IsPermanent(err1) {
		t.Fatalf("b1 expected IsPermanent(ErrControlDeleted)==false, got true")
	}

	// Second call bucket 1 -> cached, does NOT call store
	readsBefore := st.ControlReadCalls
	_, err1Again := cache.GetOrCreate(ctx, b1, "b-del")
	if !errors.Is(err1Again, ErrControlDeleted) {
		t.Fatalf("b1 again expected ErrControlDeleted, got %v", err1Again)
	}
	if st.ControlReadCalls != readsBefore {
		t.Fatalf("b1 second call expected 0 store reads, got %d", st.ControlReadCalls-readsBefore)
	}

	// First call bucket 2 -> ErrControlDeleted, IsPermanent=false
	_, err2 := cache.GetOrCreate(ctx, b2, "b-purge")
	if !errors.Is(err2, ErrControlDeleted) {
		t.Fatalf("b2 expected ErrControlDeleted, got %v", err2)
	}
	if IsPermanent(err2) {
		t.Fatalf("b2 expected IsPermanent(ErrControlDeleted)==false, got true")
	}

	// Second call bucket 2 -> cached, does NOT call store
	readsBefore2 := st.ControlReadCalls
	_, err2Again := cache.GetOrCreate(ctx, b2, "b-purge")
	if !errors.Is(err2Again, ErrControlDeleted) {
		t.Fatalf("b2 again expected ErrControlDeleted, got %v", err2Again)
	}
	if st.ControlReadCalls != readsBefore2 {
		t.Fatalf("b2 second call expected 0 store reads, got %d", st.ControlReadCalls-readsBefore2)
	}

	// Check metric control_deleted_bucket = 2
	snap := col.Snapshot()
	if snap.ControlDeletedBucket != 2 {
		t.Fatalf("expected control_deleted_bucket = 2, got %d", snap.ControlDeletedBucket)
	}
}
