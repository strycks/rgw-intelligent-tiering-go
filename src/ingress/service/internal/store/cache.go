// SPDX-License-Identifier: LGPL-2.1-or-later

package store

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/retry"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// CachedBucketEntry stores an immutable snapshot of Bucket Control throughout the process lifetime (section 10)
type CachedBucketEntry struct {
	Control BucketControl
	Err     error
}

// BucketControlCache manages a process-wide cache for Bucket Control records.
// No eviction (LRU), no TTL, no online invalidation. The snapshot remains immutable until service restart.
type BucketControlCache struct {
	store     Store
	collector *observability.Collector

	mu       sync.Mutex
	entries  map[protocol.BucketID]*CachedBucketEntry
	inflight map[protocol.BucketID]chan struct{}
}

// NewBucketControlCache creates a new BucketControlCache instance for the Go ingress service
func NewBucketControlCache(s Store, c *observability.Collector) *BucketControlCache {
	return &BucketControlCache{
		store:     s,
		collector: c,
		entries:   make(map[protocol.BucketID]*CachedBucketEntry),
		inflight:  make(map[protocol.BucketID]chan struct{}),
	}
}

// GetOrCreate retrieves the bucket control snapshot with a default 5-attempt budget (section 26.1).
func (c *BucketControlCache) GetOrCreate(ctx context.Context, bucket protocol.BucketID, bucketName string) (*BucketControl, error) {
	b := retry.NewRetryBudget(5, 10*time.Second, 100*time.Millisecond, 5*time.Second)
	return c.GetOrCreateWithBudget(ctx, bucket, bucketName, b, nil)
}

// GetOrCreateWithBudget retrieves or resolves the bucket control snapshot using a shared retry budget (sections 9.2, 10.1, 25.4, 27.1).
// Concurrency Coalescing: When multiple workers encounter an uncached bucket concurrently, exactly ONE leader
// performs the RADOS I/O; other workers await the leader's completion channel with their own remaining budget deadline.
func (c *BucketControlCache) GetOrCreateWithBudget(
	ctx context.Context,
	bucket protocol.BucketID,
	bucketName string,
	budget *retry.RetryBudget,
	rng *rand.Rand,
) (*BucketControl, error) {
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		c.mu.Lock()
		entry, exists := c.entries[bucket]
		if exists {
			if entry.Err != nil {
				c.mu.Unlock()
				return nil, entry.Err
			}

			// Fast-path: cached name matches request name or incoming name is empty
			// Consumes 0 I/O attempts, no sleep, returns immediately (section 27.1).
			if bucketName == "" || entry.Control.BucketName == bucketName {
				c.mu.Unlock()
				if c.collector != nil {
					c.collector.IncControlCacheHits()
				}
				cp := entry.Control
				return &cp, nil
			}

			// Warm cache name mismatch (section 25.4, 27.1):
			// Request.Bucket.Name is authoritative; coalesce repair to update state pool and cache
			doneCh, inProgress := c.inflight[bucket]
			if inProgress {
				c.mu.Unlock()
				if err := c.awaitInflight(ctx, doneCh, budget); err != nil {
					return nil, err
				}
				continue
			}

			leaderCh := make(chan struct{})
			c.inflight[bucket] = leaderCh
			cachedCtrl := entry.Control
			c.mu.Unlock()

			repaired, err := c.repairNameIfNeeded(ctx, bucket, &cachedCtrl, bucketName, budget, rng)

			c.mu.Lock()
			delete(c.inflight, bucket)
			close(leaderCh)

			if err == nil {
				// Store new immutable snapshot with corrected name; routing fields unchanged
				c.entries[bucket] = &CachedBucketEntry{Control: *repaired}
				c.mu.Unlock()
				if c.collector != nil {
					c.collector.IncControlCacheHits()
				}
				return repaired, nil
			}

			c.mu.Unlock()
			return nil, err
		}

		// Cache miss
		doneCh, inProgress := c.inflight[bucket]
		if inProgress {
			// Another worker is resolving this bucket: release lock and wait with follower's own deadline
			c.mu.Unlock()
			if err := c.awaitInflight(ctx, doneCh, budget); err != nil {
				return nil, err
			}
			continue
		}

		// Current goroutine becomes the leader for resolving/bootstrapping this bucket
		leaderCh := make(chan struct{})
		c.inflight[bucket] = leaderCh
		c.mu.Unlock()

		if c.collector != nil {
			c.collector.IncControlCacheMisses()
		}

		// Perform RADOS I/O outside cache mutex to avoid blocking other buckets
		ctrl, err := c.resolveBucketControl(ctx, bucket, bucketName, budget, rng)

		c.mu.Lock()
		delete(c.inflight, bucket)
		close(leaderCh)

		if err == nil {
			// Store immutable snapshot into cache
			c.entries[bucket] = &CachedBucketEntry{Control: *ctrl}
			if c.collector != nil {
				c.collector.SetControlCacheEntries(int64(len(c.entries)))
			}
			c.mu.Unlock()
			return ctrl, nil
		}

		// For permanent failures (RESHARDING, Corrupt, or DELETED/PURGED), store negative cache entry to block bucket writes
		if errors.Is(err, ErrControlResharding) || errors.Is(err, ErrControlCorrupt) || errors.Is(err, ErrControlDeleted) {
			c.entries[bucket] = &CachedBucketEntry{Err: err}
			if c.collector != nil {
				c.collector.SetControlCacheEntries(int64(len(c.entries)))
			}
			c.mu.Unlock()
			return nil, err
		}

		// Transient error: do NOT store negative cache; return error for worker retry
		c.mu.Unlock()
		return nil, err
	}
}

// awaitInflight awaits a leader's resolution channel using the follower's own remaining budget and context (section 27.1).
// Timeout ends ONLY the follower's resolve; it does not cancel leader, close leader channel, or delete inflight entries.
func (c *BucketControlCache) awaitInflight(ctx context.Context, doneCh <-chan struct{}, budget *retry.RetryBudget) error {
	var timeoutCh <-chan time.Time
	var timer *time.Timer
	if budget != nil {
		rem := budget.Remaining()
		if rem <= 0 || !budget.CanAttempt() {
			return ErrBudgetExhausted
		}
		timer = time.NewTimer(rem)
		timeoutCh = timer.C
		defer timer.Stop()
	}

	select {
	case <-doneCh:
		if timer != nil {
			timer.Stop()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if budget != nil && !budget.CanAttempt() {
			return ErrBudgetExhausted
		}
		return nil
	case <-timeoutCh:
		return ErrBudgetExhausted
	case <-ctx.Done():
		if timer != nil {
			timer.Stop()
		}
		return ctx.Err()
	}
}

// resolveBucketControl implements the shared-budget load-or-create state machine per sections 9.2, 25.4, 27.1:
// Every backend call checks context and budget, consuming exactly one attempt immediately before execution.
// Successful transitions (ENOENT -> create, EEXIST -> readback) do NOT sleep.
func (c *BucketControlCache) resolveBucketControl(
	ctx context.Context,
	bucket protocol.BucketID,
	bucketName string,
	budget *retry.RetryBudget,
	rng *rand.Rand,
) (*BucketControl, error) {
	// ==========================================
	// Phase 1: Read control
	// ==========================================
	var ctrl *BucketControl
	readSuccess := false

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if budget != nil && !budget.CanAttempt() {
			return nil, ErrBudgetExhausted
		}
		if budget != nil {
			budget.RecordAttempt()
		}
		if c.collector != nil {
			c.collector.IncControlReadAttempts()
		}

		readCtrl, err := c.store.ReadBucketControl(ctx, bucket)
		if err == nil {
			ctrl = readCtrl
			readSuccess = true
			break
		}

		if errors.Is(err, ErrObjectNotFound) {
			// ENOENT: Object does not exist. Transition directly to Create without sleeping (section 27.1).
			break
		}

		if errors.Is(err, ErrPermanent) {
			if c.collector != nil {
				c.collector.IncControlReadErrors()
			}
			return nil, WithPhase("control_read", err)
		}

		if !errors.Is(err, ErrTransient) {
			if c.collector != nil {
				c.collector.IncControlReadErrors()
			}
			return nil, WithPhase("control_read", err)
		}

		// Transient error reading control
		if c.collector != nil {
			c.collector.IncControlReadErrors()
		}
		if budget != nil {
			if !budget.Sleep(ctx, rng) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, ErrBudgetExhausted
			}
		} else {
			return nil, err
		}
	}

	if readSuccess {
		validated, valErr := c.validateControl(ctrl)
		if valErr != nil {
			return nil, WithPhase("control_validate", valErr)
		}
		return c.repairNameIfNeeded(ctx, bucket, validated, bucketName, budget, rng)
	}

	// ==========================================
	// Phase 2: Create bootstrap control
	// ==========================================
	bootstrap := BucketControl{
		BucketName:      bucketName,
		ShardVersion:    protocol.BootstrapShardVersion,
		NumShards:       protocol.BootstrapNumShards,
		ReshardStatus:   protocol.BootstrapReshardStatus,
		TargetNumShards: protocol.BootstrapTargetNumShards,
	}

	if _, valErr := c.validateControl(&bootstrap); valErr != nil {
		return nil, valErr
	}

	eexistOccurred := false
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if budget != nil && !budget.CanAttempt() {
			return nil, ErrBudgetExhausted
		}
		if budget != nil {
			budget.RecordAttempt()
		}
		if c.collector != nil {
			c.collector.IncControlCreateAttempts()
		}

		createErr := c.store.CreateBucketControlExclusive(ctx, bucket, bootstrap)
		if createErr == nil {
			// Creation succeeded
			return &bootstrap, nil
		}

		if errors.Is(createErr, ErrAlreadyExists) {
			// EEXIST: Peer ingress created the control object concurrently.
			// Transition directly to Readback without sleeping (section 27.1).
			if c.collector != nil {
				c.collector.IncControlCreateEexist()
			}
			eexistOccurred = true
			break
		}

		if errors.Is(createErr, ErrPermanent) {
			if c.collector != nil {
				c.collector.IncControlCreateErrors()
			}
			return nil, WithPhase("control_create", createErr)
		}

		if !errors.Is(createErr, ErrTransient) {
			if c.collector != nil {
				c.collector.IncControlCreateErrors()
			}
			return nil, WithPhase("control_create", createErr)
		}

		// Transient create error
		if c.collector != nil {
			c.collector.IncControlCreateErrors()
		}
		if budget != nil {
			if !budget.Sleep(ctx, rng) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, ErrBudgetExhausted
			}
		} else {
			return nil, createErr
		}
	}

	if !eexistOccurred {
		return &bootstrap, nil
	}

	// ==========================================
	// Phase 3: Readback after EEXIST
	// ==========================================
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if budget != nil && !budget.CanAttempt() {
			return nil, ErrBudgetExhausted
		}
		if budget != nil {
			budget.RecordAttempt()
		}
		if c.collector != nil {
			c.collector.IncControlReadAttempts()
		}

		actualCtrl, readErr := c.store.ReadBucketControl(ctx, bucket)
		if readErr == nil {
			validated, valErr := c.validateControl(actualCtrl)
			if valErr != nil {
				return nil, WithPhase("control_validate", valErr)
			}
			return c.repairNameIfNeeded(ctx, bucket, validated, bucketName, budget, rng)
		}

		if errors.Is(readErr, ErrPermanent) {
			if c.collector != nil {
				c.collector.IncControlReadErrors()
			}
			return nil, WithPhase("control_readback", readErr)
		}

		if !errors.Is(readErr, ErrTransient) {
			if c.collector != nil {
				c.collector.IncControlReadErrors()
			}
			return nil, WithPhase("control_readback", readErr)
		}

		// Transient readback error
		if c.collector != nil {
			c.collector.IncControlReadErrors()
		}
		if budget != nil {
			if !budget.Sleep(ctx, rng) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, ErrBudgetExhausted
			}
		} else {
			return nil, readErr
		}
	}
}

// repairNameIfNeeded checks if control bucket_name matches authoritative requestBucketName (sections 25.4, 27.1).
// If mismatched, it executes atomic compound assert-exists + omap_set2 on bucket_name only.
// Retries within the shared budget without restarting from initial read.
func (c *BucketControlCache) repairNameIfNeeded(
	ctx context.Context,
	bucket protocol.BucketID,
	ctrl *BucketControl,
	requestBucketName string,
	budget *retry.RetryBudget,
	rng *rand.Rand,
) (*BucketControl, error) {
	if requestBucketName == "" || ctrl.BucketName == requestBucketName {
		return ctrl, nil
	}

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if budget != nil && !budget.CanAttempt() {
			return nil, ErrBudgetExhausted
		}
		if budget != nil {
			budget.RecordAttempt()
		}
		if c.collector != nil {
			c.collector.IncControlNameRepairAttempts()
		}

		err := c.store.RepairBucketName(ctx, bucket, requestBucketName)
		if err == nil {
			repaired := *ctrl
			repaired.BucketName = requestBucketName
			return &repaired, nil
		}

		if errors.Is(err, ErrPermanent) || errors.Is(err, ErrObjectNotFound) {
			if c.collector != nil {
				c.collector.IncControlNameRepairErrors()
				c.collector.IncPermanentErrors()
				c.collector.SetReadyState(false)
			}
			if !errors.Is(err, ErrPermanent) {
				err = fmt.Errorf("%w: %w", ErrPermanent, err)
			}
			return nil, WithPhase("control_name_repair", err)
		}

		if !errors.Is(err, ErrTransient) {
			if c.collector != nil {
				c.collector.IncControlNameRepairErrors()
			}
			return nil, WithPhase("control_name_repair", err)
		}

		// Transient error during repair: keep phase, do not restart from read (section 27.1)
		if c.collector != nil {
			c.collector.IncControlNameRepairErrors()
		}
		if budget != nil {
			if !budget.Sleep(ctx, rng) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, ErrBudgetExhausted
			}
		} else {
			return nil, err
		}
	}
}

// validateControl validates all 5 Bucket Control fields per section 25.7
func (c *BucketControlCache) validateControl(ctrl *BucketControl) (*BucketControl, error) {
	if ctrl == nil {
		if c.collector != nil {
			c.collector.IncControlInvalid()
		}
		return nil, ErrControlCorrupt
	}
	if ctrl.ReshardStatus == protocol.ControlStatusDeleted || ctrl.ReshardStatus == protocol.ControlStatusPurged {
		if c.collector != nil {
			c.collector.IncControlDeletedBucket()
		}
		return nil, ErrControlDeleted
	}
	if ctrl.ReshardStatus == protocol.ControlStatusResharding {
		if c.collector != nil {
			c.collector.IncControlBlockedResharding()
		}
		return nil, ErrControlResharding
	}
	if ctrl.ReshardStatus != "ACTIVE" {
		if c.collector != nil {
			c.collector.IncControlInvalid()
		}
		return nil, fmt.Errorf("%w: invalid reshard_status %q", ErrControlCorrupt, ctrl.ReshardStatus)
	}
	if ctrl.NumShards < 1 || ctrl.NumShards > MaxShardCount {
		if c.collector != nil {
			c.collector.IncControlInvalid()
		}
		return nil, fmt.Errorf("%w: num_shards %d out of bounds [1, %d]", ErrControlCorrupt, ctrl.NumShards, MaxShardCount)
	}
	if ctrl.TargetNumShards < 1 || ctrl.TargetNumShards > MaxShardCount {
		if c.collector != nil {
			c.collector.IncControlInvalid()
		}
		return nil, fmt.Errorf("%w: target_num_shards %d out of bounds [1, %d]", ErrControlCorrupt, ctrl.TargetNumShards, MaxShardCount)
	}
	if len(ctrl.BucketName) == 0 || len(ctrl.BucketName) > 1024 {
		if c.collector != nil {
			c.collector.IncControlInvalid()
		}
		return nil, fmt.Errorf("%w: bucket_name length %d out of bounds [1, 1024]", ErrControlCorrupt, len(ctrl.BucketName))
	}
	for i := 0; i < len(ctrl.BucketName); i++ {
		if ctrl.BucketName[i] == 0x00 || ctrl.BucketName[i] == 0xFF {
			if c.collector != nil {
				c.collector.IncControlInvalid()
			}
			return nil, fmt.Errorf("%w: bucket_name contains prohibited byte 0x%02X", ErrControlCorrupt, ctrl.BucketName[i])
		}
	}
	return ctrl, nil
}

// Len returns the current count of cached bucket entries (for testing and metrics inspection)
func (c *BucketControlCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
