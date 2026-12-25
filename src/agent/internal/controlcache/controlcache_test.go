// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for in-memory bucket-control cache.
// Spec reference: PLAN_v1.md section 9.
// Key Invariant: Hits are served from cache; misses fetch once; errors are not cached.
// Boundary: In-memory tests using mock ControlStore.

package controlcache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type mockControlStore struct {
	readCount int32
	ctl       *protocol.BucketControl
	err       error
}

func (m *mockControlStore) Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error) {
	atomic.AddInt32(&m.readCount, 1)
	return m.ctl, m.err
}

func (m *mockControlStore) ListOIDs(ctx context.Context, fn func(oid string) error) error {
	return nil
}

func (m *mockControlStore) MarkDeleted(ctx context.Context, tenant, bucketInstance string, day int64) error {
	return nil
}

func (m *mockControlStore) MarkPurged(ctx context.Context, tenant, bucketInstance string) error {
	return nil
}

func TestControlCache(t *testing.T) {
	ctx := context.Background()

	// 1. Successful read is cached
	m := &mockControlStore{
		ctl: &protocol.BucketControl{
			BucketName:    "mybucket",
			NumShards:     16,
			ShardVersion:  0,
			ReshardStatus: "ACTIVE",
		},
	}
	cache := New(m)

	ctl1, err := cache.Get(ctx, "", "b1")
	if err != nil || ctl1.BucketName != "mybucket" {
		t.Fatalf("first Get failed: %v", err)
	}
	if atomic.LoadInt32(&m.readCount) != 1 {
		t.Fatalf("expected 1 read, got %d", m.readCount)
	}

	ctl2, err := cache.Get(ctx, "", "b1")
	if err != nil || ctl2 != ctl1 {
		t.Fatalf("second Get failed: %v", err)
	}
	if atomic.LoadInt32(&m.readCount) != 1 {
		t.Fatalf("expected readCount still 1 after cache hit, got %d", m.readCount)
	}

	// 2. Error is not cached
	mErr := &mockControlStore{
		err: errors.New("transient error"),
	}
	cacheErr := New(mErr)
	if _, err := cacheErr.Get(ctx, "", "b1"); err == nil {
		t.Fatal("expected error, got nil")
	}
	if atomic.LoadInt32(&mErr.readCount) != 1 {
		t.Fatalf("expected 1 read, got %d", mErr.readCount)
	}
	if _, err := cacheErr.Get(ctx, "", "b1"); err == nil {
		t.Fatal("expected error on retry, got nil")
	}
	if atomic.LoadInt32(&mErr.readCount) != 2 {
		t.Fatalf("expected 2 reads because errors are not cached, got %d", mErr.readCount)
	}

	// 3. NotFound is not cached
	mMissing := &mockControlStore{
		err: store.ErrObjectNotFound,
	}
	cacheMissing := New(mMissing)
	if _, err := cacheMissing.Get(ctx, "", "b1"); !errors.Is(err, store.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}
	if _, err := cacheMissing.Get(ctx, "", "b1"); !errors.Is(err, store.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound on retry, got %v", err)
	}
	if atomic.LoadInt32(&mMissing.readCount) != 2 {
		t.Fatalf("expected 2 reads because missing is not cached, got %d", mMissing.readCount)
	}
}

// U-CC-01: Get (cache ACTIVE) -> MarkDeleted ok -> Get; run 2: MarkDeleted returns error -> Get
// Assert: After each MarkDeleted, Get reads store again (read count +1) and returns new status; error returned as-is
func TestU_CC_01(t *testing.T) {
	ctx := context.Background()
	fs := store.NewFakeControlStore()
	fs.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		ReshardStatus: protocol.ControlStatusActive,
		ShardVersion:  0,
		NumShards:     1,
	})

	cache := New(fs)

	// Step 1: Get (cache miss) -> returns ACTIVE, read count = 1
	ctl1, err := cache.Get(ctx, "", "b1")
	if err != nil || ctl1.ReshardStatus != protocol.ControlStatusActive {
		t.Fatalf("step 1 Get failed: %v, ctl=%+v", err, ctl1)
	}
	if fs.ReadCalls() != 1 {
		t.Fatalf("step 1 expected 1 read call, got %d", fs.ReadCalls())
	}

	// Step 1b: Get again -> cache hit, read count still 1
	ctl1b, err := cache.Get(ctx, "", "b1")
	if err != nil || ctl1b != ctl1 {
		t.Fatalf("step 1b cached Get failed: %v", err)
	}
	if fs.ReadCalls() != 1 {
		t.Fatalf("step 1b expected readCalls still 1, got %d", fs.ReadCalls())
	}

	// Step 2: MarkDeleted ok (day 20000)
	if err := cache.MarkDeleted(ctx, "", "b1", 20000); err != nil {
		t.Fatalf("step 2 MarkDeleted failed: %v", err)
	}

	// Step 3: Get -> cache miss (invalidated!), reads store again (read count = 2), returns DELETED
	ctl2, err := cache.Get(ctx, "", "b1")
	if err != nil || ctl2.ReshardStatus != protocol.ControlStatusDeleted || ctl2.DeletedDay != 20000 {
		t.Fatalf("step 3 Get failed: %v, ctl=%+v", err, ctl2)
	}
	if fs.ReadCalls() != 2 {
		t.Fatalf("step 3 expected 2 read calls, got %d", fs.ReadCalls())
	}

	// Step 4: MarkDeleted returns error
	simErr := errors.New("simulated store error")
	fs.NextMarkDeletedError = simErr
	err = cache.MarkDeleted(ctx, "", "b1", 20001)
	if !errors.Is(err, simErr) {
		t.Fatalf("step 4 expected simulated error returned unchanged, got %v", err)
	}

	// Step 5: Get -> cache was invalidated despite error! Reads store again (read count = 3)
	ctl3, err := cache.Get(ctx, "", "b1")
	if err != nil || ctl3.ReshardStatus != protocol.ControlStatusDeleted {
		t.Fatalf("step 5 Get failed: %v, ctl=%+v", err, ctl3)
	}
	if fs.ReadCalls() != 3 {
		t.Fatalf("step 5 expected 3 read calls, got %d", fs.ReadCalls())
	}
}

type blockingControlStore struct {
	store.ControlStore
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingControlStore) Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error) {
	ctl, err := b.ControlStore.Read(ctx, tenant, bucketInstance)
	b.once.Do(func() {
		close(b.reached)
		<-b.release
	})
	return ctl, err
}

// U-CC-02: Get reading ACTIVE is blocked before publish; MarkDeleted+Invalidate interleaved; subsequent Get must see DELETED per FIX_v1 section 5.2, section 6.2.
func TestU_CC_02(t *testing.T) {
	ctx := context.Background()
	fs := store.NewFakeControlStore()
	fs.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		ReshardStatus: protocol.ControlStatusActive,
		ShardVersion:  0,
		NumShards:     1,
	})

	reached := make(chan struct{})
	release := make(chan struct{})
	bs := &blockingControlStore{
		ControlStore: fs,
		reached:      reached,
		release:      release,
	}
	cache := New(bs)

	var ctlA *protocol.BucketControl
	var errA error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctlA, errA = cache.Get(ctx, "", "b1")
	}()

	<-reached
	if err := cache.MarkDeleted(ctx, "", "b1", 100); err != nil {
		t.Fatalf("MarkDeleted failed: %v", err)
	}
	close(release)
	wg.Wait()

	if errA != nil || ctlA == nil || ctlA.ReshardStatus != protocol.ControlStatusActive {
		t.Fatalf("goroutine A expected ACTIVE, got err=%v, ctl=%+v", errA, ctlA)
	}

	ctlMain1, err := cache.Get(ctx, "", "b1")
	if err != nil || ctlMain1 == nil {
		t.Fatalf("main first Get failed: %v", err)
	}
	if ctlMain1.ReshardStatus != protocol.ControlStatusDeleted || ctlMain1.DeletedDay != 100 {
		t.Fatalf("main first Get expected DELETED with day 100, got status=%s, day=%d", ctlMain1.ReshardStatus, ctlMain1.DeletedDay)
	}
	if fs.ReadCalls() != 2 {
		t.Fatalf("expected ReadCalls==2 after first main Get, got %d", fs.ReadCalls())
	}

	ctlMain2, err := cache.Get(ctx, "", "b1")
	if err != nil || ctlMain2 == nil {
		t.Fatalf("main second Get failed: %v", err)
	}
	if ctlMain2.ReshardStatus != protocol.ControlStatusDeleted || ctlMain2.DeletedDay != 100 {
		t.Fatalf("main second Get expected DELETED with day 100, got status=%s, day=%d", ctlMain2.ReshardStatus, ctlMain2.DeletedDay)
	}
	if fs.ReadCalls() != 2 {
		t.Fatalf("expected ReadCalls still 2 after second main Get (cached), got %d", fs.ReadCalls())
	}
}
