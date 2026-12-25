// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: In-memory bucket-control cache for tiering agent workers.
// Spec reference: PLAN_v1.md section 9; docs/PLANS/gc/PLAN_v1.md section 9.4; docs/PLANS/gc/FIX_v1.md section 5.2.
// Key Invariant: Successful reads are cached until invalidated; a read that started before an invalidation is never published; errors and missing objects are never cached.
// Boundary: Cache layer in front of ControlStore; MarkDeleted delegates the write to ControlStore and always invalidates.

package controlcache

import (
	"context"
	"sync"

	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type Cache struct {
	store  store.ControlStore
	mu     sync.RWMutex
	items  map[string]*protocol.BucketControl
	epochs map[string]uint64 // per-bucket invalidation counter; entries are never removed
}

func New(s store.ControlStore) *Cache {
	return &Cache{
		store:  s,
		items:  make(map[string]*protocol.BucketControl),
		epochs: make(map[string]uint64),
	}
}

func cacheKey(tenant, bucketInstance string) string {
	return tenant + "\x00" + bucketInstance
}

// Get returns the BucketControl for (tenant, bucketInstance).
// On cache miss, it reads from ControlStore.
// Errors and missing entries are NOT cached.
// Non-ACTIVE reshard status IS cached.
func (c *Cache) Get(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error) {
	key := cacheKey(tenant, bucketInstance)

	c.mu.RLock()
	if ctl, ok := c.items[key]; ok {
		c.mu.RUnlock()
		return ctl, nil
	}
	startEpoch := c.epochs[key]
	c.mu.RUnlock()

	// Read outside the mutex.
	ctl, err := c.store.Read(ctx, tenant, bucketInstance)
	if err != nil {
		return nil, err
	}
	if ctl == nil {
		return nil, store.ErrObjectNotFound
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.items[key]; ok {
		return existing, nil
	}
	if c.epochs[key] != startEpoch {
		// Invariant: I8 (support): a read that started before an invalidation is returned to its caller
		// but never published, so a DELETED/PURGED marker cannot be hidden by a stale ACTIVE entry.
		return ctl, nil
	}
	c.items[key] = ctl
	return ctl, nil
}

// Invalidate removes the cached entry for (tenant, bucketInstance).
func (c *Cache) Invalidate(tenant, bucketInstance string) {
	key := cacheKey(tenant, bucketInstance)
	c.mu.Lock()
	delete(c.items, key)
	c.epochs[key]++
	c.mu.Unlock()
}

// MarkDeleted delegates to ControlStore.MarkDeleted and always invalidates the cache (PLAN_v1 section 9.4).
func (c *Cache) MarkDeleted(ctx context.Context, tenant, bucketInstance string, day int64) error {
	defer c.Invalidate(tenant, bucketInstance)
	return c.store.MarkDeleted(ctx, tenant, bucketInstance, day)
}
