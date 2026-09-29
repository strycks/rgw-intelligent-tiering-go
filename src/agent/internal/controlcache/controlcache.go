// Purpose: Read-only in-memory bucket-control cache for tiering agent workers.
// Spec reference: PLAN_v1.md §9.
// Key Invariant: Successful reads are cached immutably for process lifetime; errors and missing objects are never cached.
// Boundary: In-memory cache layer in front of ControlStore; does not write or mutate bucket control.

package controlcache

import (
	"context"
	"sync"

	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type Cache struct {
	store store.ControlStore
	mu    sync.RWMutex
	items map[string]*protocol.BucketControl
}

func New(s store.ControlStore) *Cache {
	return &Cache{
		store: s,
		items: make(map[string]*protocol.BucketControl),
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
	c.mu.RUnlock()

	// Read outside mutex
	ctl, err := c.store.Read(ctx, tenant, bucketInstance)
	if err != nil {
		return nil, err
	}
	if ctl == nil {
		return nil, store.ErrObjectNotFound
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	// First writer wins
	if existing, ok := c.items[key]; ok {
		return existing, nil
	}
	c.items[key] = ctl
	return ctl, nil
}

// Invalidate removes the cached entry for (tenant, bucketInstance).
func (c *Cache) Invalidate(tenant, bucketInstance string) {
	key := cacheKey(tenant, bucketInstance)
	c.mu.Lock()
	delete(c.items, key)
	c.mu.Unlock()
}

// MarkDeleted delegates to ControlStore.MarkDeleted and always invalidates the cache (PLAN_v1 §9.4).
func (c *Cache) MarkDeleted(ctx context.Context, tenant, bucketInstance string, day int64) error {
	defer c.Invalidate(tenant, bucketInstance)
	return c.store.MarkDeleted(ctx, tenant, bucketInstance, day)
}
