// Purpose: Unit tests for in-memory bucket-control cache.
// Spec reference: PLAN_v1.md §9.
// Key Invariant: Hits are served from cache; misses fetch once; errors are not cached.
// Boundary: In-memory tests using mock ControlStore.

package controlcache

import (
	"context"
	"errors"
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

func (m *mockControlStore) ListStateOIDs(ctx context.Context, fn func(oid string) error) error {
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
