// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: In-process negative cache for leased pending identities.
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §5.2.
// Key Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
// Boundary: Process-local thread-safe cache shared across workers; key is j.InflightKey().

package worker

import (
	"sync"
)

type PendingCache struct {
	mu  sync.Mutex
	m   map[string]uint64
	max int
}

func NewPendingCache() *PendingCache {
	return newPendingCacheWithMax(65536)
}

func newPendingCacheWithMax(max int) *PendingCache {
	return &PendingCache{
		m:   make(map[string]uint64),
		max: max,
	}
}

func (c *PendingCache) Get(key string, nowMs uint64) (leaseUntil uint64, ok bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	// Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
	lu, exists := c.m[key]
	if !exists {
		return 0, false
	}
	if nowMs < lu {
		return lu, true
	}
	delete(c.m, key)
	return 0, false
}

func (c *PendingCache) Put(key string, leaseUntil uint64, nowMs uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	// Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
	if leaseUntil <= nowMs {
		delete(c.m, key)
		return
	}
	if len(c.m) >= c.max {
		for k, lu := range c.m {
			if nowMs >= lu {
				delete(c.m, k)
			}
		}
		if len(c.m) >= c.max {
			return
		}
	}
	c.m[key] = leaseUntil
}

func (c *PendingCache) Delete(key string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, key)
}

func (c *PendingCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}
