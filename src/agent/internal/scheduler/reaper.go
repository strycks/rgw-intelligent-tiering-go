// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Background removal of empty closed schedule OIDs with version guard.
// Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §6.2; docs/PLANS/sched-scale/FIX_v1.md §3.1.
// Key Invariant: SSI1, SSI4, SSI5: Safe background deletion with version check, bounded queue, per-worker store.
// Boundary: Background removal of empty closed schedule OIDs; no job dispatch.

package scheduler

import (
	"context"
	"errors"
	"sync"

	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

type EnqueueResult int

const (
	ReapAccepted EnqueueResult = iota
	ReapAlreadyPending
	ReapFull
)

type reapItem struct {
	oid string
	ver uint64
}

type Reaper struct {
	stores   []store.ScheduleStore
	capacity int
	lim      *dispatch.Limiter
	metrics  *observability.Metrics
	logger   *observability.Logger

	ch      chan reapItem
	mu      sync.Mutex
	pending map[string]struct{}
	wg      sync.WaitGroup
	started bool

	// onItemDone, when non-nil, is called after an item is fully processed (removal attempted, metrics updated and
	// the OID removed from pending). Test seam only; nil in production; set before Start.
	onItemDone func(oid string)
}

// NewReaper creates a new Reaper instance.
// stores: one per worker goroutine (len(stores) = schedule_reap_workers); each used by exactly one goroutine.
// lim may be nil (unlimited). Returns nil when len(stores) == 0 or capacity <= 0.
func NewReaper(stores []store.ScheduleStore, capacity int, lim *dispatch.Limiter,
	m *observability.Metrics, l *observability.Logger) *Reaper {
	if len(stores) == 0 || capacity <= 0 {
		return nil
	}
	return &Reaper{
		stores:   stores,
		capacity: capacity,
		lim:      lim,
		metrics:  m,
		logger:   l,
		ch:       make(chan reapItem, capacity),
		pending:  make(map[string]struct{}),
	}
}

// Enqueue enqueues an OID and observed version for background removal.
// Safe on nil receiver.
func (r *Reaper) Enqueue(oid string, ver uint64) EnqueueResult {
	if r == nil {
		return ReapFull
	}
	r.mu.Lock()
	if _, ok := r.pending[oid]; ok {
		r.mu.Unlock()
		return ReapAlreadyPending
	}

	select {
	case r.ch <- reapItem{oid: oid, ver: ver}:
		r.pending[oid] = struct{}{}
		if r.metrics != nil {
			r.metrics.IncScheduleReapEnqueued()
			r.metrics.SetScheduleReapPending(len(r.pending))
		}
		r.mu.Unlock()
		return ReapAccepted
	default:
		r.mu.Unlock()
		if r.metrics != nil {
			r.metrics.IncScheduleReapQueueFull()
		}
		return ReapFull
	}
}

// Pending reports whether oid is currently pending in the reaper queue.
// Safe on nil receiver.
func (r *Reaper) Pending(oid string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.pending[oid]
	return ok
}

// PendingLen returns the count of pending OIDs.
// Safe on nil receiver.
func (r *Reaper) PendingLen() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}

func (r *Reaper) removePending(oid string) {
	r.mu.Lock()
	delete(r.pending, oid)
	if r.metrics != nil {
		r.metrics.SetScheduleReapPending(len(r.pending))
	}
	r.mu.Unlock()
}

// Start starts len(stores) worker goroutines. Call once.
// Safe on nil receiver.
func (r *Reaper) Start(ctx context.Context) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return
	}
	r.started = true
	r.mu.Unlock()

	// Invariant: SSI4: Reaper queue is in memory only and can be lost; losing an item never loses schedule entries.
	for i := range r.stores {
		r.wg.Add(1)
		go func(storeIdx int) {
			r.worker(ctx, storeIdx)
		}(i)
	}
}

// Wait waits for all worker goroutines to exit after ctx is canceled.
// Safe on nil receiver.
func (r *Reaper) Wait() {
	if r == nil {
		return
	}
	r.wg.Wait()
}

func (r *Reaper) worker(ctx context.Context, storeIdx int) {
	defer r.wg.Done()
	s := r.stores[storeIdx]

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case it, ok := <-r.ch:
			if !ok {
				return
			}
			if ctx.Err() != nil {
				r.removePending(it.oid)
				return
			}
			if r.lim != nil {
				if _, err := r.lim.Wait(ctx); err != nil {
					r.removePending(it.oid)
					return
				}
			}

			// Invariant: SSI1: Scheduler only removes schedule OID via RemoveOIDIfVersion with version observed from empty first page, when Day <= closed_day(now).
			// Invariant: SSI5: Each ScheduleStore used to read/assert version is used by at most one goroutine at a time.
			err := s.RemoveOIDIfVersion(ctx, it.oid, it.ver)
			if err == nil {
				if r.metrics != nil {
					r.metrics.IncScheduleOidRemoved()
				}
			} else if errors.Is(err, store.ErrVersionMismatch) {
				if r.metrics != nil {
					r.metrics.IncScheduleReapVersionMismatch()
				}
			} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				r.removePending(it.oid)
				return
			} else {
				if r.metrics != nil {
					r.metrics.IncScheduleReapErrors()
				}
				if r.logger != nil {
					_ = r.logger.Diag(observability.DiagLog{
						Component: "scheduler",
						Op:        "remove_oid",
						Level:     "warn",
						Oid:       it.oid,
						Error:     err.Error(),
					})
				}
			}
			r.removePending(it.oid)
			if r.onItemDone != nil {
				r.onItemDone(it.oid)
			}
		}
	}
}
