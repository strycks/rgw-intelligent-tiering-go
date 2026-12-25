// SPDX-License-Identifier: LGPL-2.1-or-later

package observability

import (
	"encoding/json"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

type Metrics struct {
	// Packets and Events
	ReceivedPackets         uint64 `json:"received_packets"`
	ValidEvents             uint64 `json:"valid_events"`
	InvalidTruncatedPackets uint64 `json:"invalid_truncated_packets"`
	WorkerQueueDrop         uint64 `json:"worker_queue_drop"`
	ActiveLimitDrop         uint64 `json:"active_limit_drop"`
	DeltaOverflowDrop       uint64 `json:"delta_overflow_drop"`

	// Memory and Queues
	ActiveKeys             int64  `json:"active_keys"`
	ActiveIdentityBytes    int64  `json:"active_identity_bytes"`
	EventQueueDepth        int64  `json:"event_queue_depth"`
	FrozenQueueDepth       int64  `json:"frozen_queue_depth"`
	HandoffRetryAttempts   uint64 `json:"handoff_retry_attempts"`
	HandoffRetryExhausted  uint64 `json:"handoff_retry_exhausted"`
	DroppedDeltaHandoff    uint64 `json:"dropped_delta_handoff"`

	// Bucket Control & Cache (section 18)
	ControlCacheEntries        int64  `json:"control_cache_entries"`
	ControlCacheHits           uint64 `json:"control_cache_hits"`
	ControlCacheMisses         uint64 `json:"control_cache_misses"`
	ControlReadAttempts        uint64 `json:"control_read_attempts"`
	ControlReadErrors          uint64 `json:"control_read_errors"`
	ControlCreateAttempts      uint64 `json:"control_create_attempts"`
	ControlCreateErrors        uint64 `json:"control_create_errors"`
	ControlCreateEexist        uint64 `json:"control_create_eexist"`
	ControlBlockedResharding   uint64 `json:"control_blocked_resharding"`
	ControlInvalid             uint64 `json:"control_invalid"`
	ControlNameConflict        uint64 `json:"control_name_conflict"`
	ControlNameRepairAttempts  uint64 `json:"control_name_repair_attempts"`
	ControlNameRepairErrors    uint64 `json:"control_name_repair_errors"`
	ControlRetryAttempts       uint64 `json:"control_retry_attempts"`
	ControlRetryExhausted      uint64 `json:"control_retry_exhausted"`
	DroppedDeltasBlockedBucket uint64 `json:"dropped_deltas_blocked_bucket"`
	DroppedDeltaControl        uint64 `json:"dropped_delta_control"`
	ControlDeletedBucket       uint64 `json:"control_deleted_bucket"`
	DroppedDeltasDeletedBucket uint64 `json:"dropped_deltas_deleted_bucket"`

	// Counter RADOS I/O
	ReadAttempts               uint64 `json:"read_attempts"`
	ReadErrors                 uint64 `json:"read_errors"`
	ReadRetryExhausted         uint64 `json:"read_retry_exhausted"`
	DroppedDeltaRead           uint64 `json:"dropped_delta_read"`
	SetAttempts                uint64 `json:"set_attempts"`
	SetErrors                  uint64 `json:"set_errors"`
	SetConflicts               uint64 `json:"set_conflicts"`
	SetConflictRetryExhausted  uint64 `json:"set_conflict_retry_exhausted"`
	DroppedDeltaConflict       uint64 `json:"dropped_delta_conflict"`
	SetUnknown                 uint64 `json:"set_unknown"`
	SetUnknownApplied          uint64 `json:"set_unknown_applied"`
	SetUnknownNotApplied       uint64 `json:"set_unknown_not_applied"`
	SetUnknownConflict         uint64 `json:"set_unknown_conflict"`
	GhostCommits               uint64 `json:"ghost_commits"`
	SetRetryExhausted          uint64 `json:"set_retry_exhausted"`
	DroppedDeltaSet            uint64 `json:"dropped_delta_set"`
	PendingPreparedChunks      int64  `json:"pending_prepared_chunks"`
	CommittedCounterDelta      uint64 `json:"committed_counter_delta"`
	UnresolvedDelta            uint64 `json:"unresolved_delta"`
	ShutdownDroppedDelta       uint64 `json:"shutdown_dropped_delta"`
	InvalidCounterResets       uint64 `json:"invalid_counter_resets"`
	InvalidCounterDeltaDropped uint64 `json:"invalid_counter_delta_dropped"`

	// Schedule Hints RADOS I/O
	ScheduleAttempts       uint64 `json:"schedule_attempts"`
	ScheduleErrors         uint64 `json:"schedule_errors"`
	ScheduleMissing        uint64 `json:"schedule_missing"`
	ScheduleRetryExhausted uint64 `json:"schedule_retry_exhausted"`

	// Performance and Daemon State
	CompletedBatches    uint64 `json:"completed_batches"`
	LastBatchSize       int64  `json:"last_batch_size"`
	LastFlushDurationMs int64  `json:"last_flush_duration_ms"`
	PermanentErrors     uint64 `json:"permanent_errors"`
	ResourceErrors      uint64 `json:"resource_errors"`
	ParkedWorkers       int64  `json:"parked_workers"`
	ShutdownIncomplete  uint64 `json:"shutdown_incomplete"`
	ReadyState          int64  `json:"ready_state"`
}

type Collector struct {
	m Metrics
}

func NewCollector() *Collector {
	return &Collector{}
}

func (c *Collector) IncReceivedPackets()         { atomic.AddUint64(&c.m.ReceivedPackets, 1) }
func (c *Collector) IncValidEvents()             { atomic.AddUint64(&c.m.ValidEvents, 1) }
func (c *Collector) IncInvalidTruncatedPackets() { atomic.AddUint64(&c.m.InvalidTruncatedPackets, 1) }
func (c *Collector) IncWorkerQueueDrop()         { atomic.AddUint64(&c.m.WorkerQueueDrop, 1) }
func (c *Collector) IncActiveLimitDrop()         { atomic.AddUint64(&c.m.ActiveLimitDrop, 1) }
func (c *Collector) IncDeltaOverflowDrop()       { atomic.AddUint64(&c.m.DeltaOverflowDrop, 1) }

func (c *Collector) AddActiveKeys(delta int64)          { atomic.AddInt64(&c.m.ActiveKeys, delta) }
func (c *Collector) AddActiveIdentityBytes(delta int64) { atomic.AddInt64(&c.m.ActiveIdentityBytes, delta) }
func (c *Collector) SetEventQueueDepth(depth int64)     { atomic.StoreInt64(&c.m.EventQueueDepth, depth) }
func (c *Collector) SetFrozenQueueDepth(depth int64)    { atomic.StoreInt64(&c.m.FrozenQueueDepth, depth) }
func atomicAddSaturating(addr *uint64, delta uint64) {
	if delta == 0 {
		return
	}
	for {
		cur := atomic.LoadUint64(addr)
		var next uint64
		if math.MaxUint64-cur < delta {
			next = math.MaxUint64
		} else {
			next = cur + delta
		}
		if atomic.CompareAndSwapUint64(addr, cur, next) {
			return
		}
	}
}

func (c *Collector) IncHandoffRetryAttempts()           { atomic.AddUint64(&c.m.HandoffRetryAttempts, 1) }
func (c *Collector) IncHandoffRetryExhausted()          { atomic.AddUint64(&c.m.HandoffRetryExhausted, 1) }
func (c *Collector) AddDroppedDeltaHandoff(n uint64)    { atomicAddSaturating(&c.m.DroppedDeltaHandoff, n) }

// Bucket Control metrics
func (c *Collector) SetControlCacheEntries(n int64)       { atomic.StoreInt64(&c.m.ControlCacheEntries, n) }
func (c *Collector) IncControlCacheHits()                 { atomic.AddUint64(&c.m.ControlCacheHits, 1) }
func (c *Collector) IncControlCacheMisses()               { atomic.AddUint64(&c.m.ControlCacheMisses, 1) }
func (c *Collector) IncControlReadAttempts()              { atomic.AddUint64(&c.m.ControlReadAttempts, 1) }
func (c *Collector) IncControlReadErrors()                { atomic.AddUint64(&c.m.ControlReadErrors, 1) }
func (c *Collector) IncControlCreateAttempts()            { atomic.AddUint64(&c.m.ControlCreateAttempts, 1) }
func (c *Collector) IncControlCreateErrors()              { atomic.AddUint64(&c.m.ControlCreateErrors, 1) }
func (c *Collector) IncControlCreateEexist()              { atomic.AddUint64(&c.m.ControlCreateEexist, 1) }
func (c *Collector) IncControlBlockedResharding()         { atomic.AddUint64(&c.m.ControlBlockedResharding, 1) }
func (c *Collector) IncControlInvalid()                   { atomic.AddUint64(&c.m.ControlInvalid, 1) }
func (c *Collector) IncControlNameConflict()              { atomic.AddUint64(&c.m.ControlNameConflict, 1) }
func (c *Collector) IncControlNameRepairAttempts()         { atomic.AddUint64(&c.m.ControlNameRepairAttempts, 1) }
func (c *Collector) IncControlNameRepairErrors()           { atomic.AddUint64(&c.m.ControlNameRepairErrors, 1) }
func (c *Collector) IncControlRetryAttempts()              { atomic.AddUint64(&c.m.ControlRetryAttempts, 1) }
func (c *Collector) IncControlRetryExhausted()             { atomic.AddUint64(&c.m.ControlRetryExhausted, 1) }
func (c *Collector) AddDroppedDeltasBlockedBucket(n uint64) { atomicAddSaturating(&c.m.DroppedDeltasBlockedBucket, n) }
func (c *Collector) AddDroppedDeltaControl(n uint64)        { atomicAddSaturating(&c.m.DroppedDeltaControl, n) }
func (c *Collector) IncControlDeletedBucket()               { atomic.AddUint64(&c.m.ControlDeletedBucket, 1) }
func (c *Collector) AddDroppedDeltasDeletedBucket(n uint64) { atomicAddSaturating(&c.m.DroppedDeltasDeletedBucket, n) }

// Counter metrics
func (c *Collector) IncReadAttempts()                 { atomic.AddUint64(&c.m.ReadAttempts, 1) }
func (c *Collector) IncReadErrors()                   { atomic.AddUint64(&c.m.ReadErrors, 1) }
func (c *Collector) IncReadRetryExhausted()           { atomic.AddUint64(&c.m.ReadRetryExhausted, 1) }
func (c *Collector) AddDroppedDeltaRead(n uint64)     { atomicAddSaturating(&c.m.DroppedDeltaRead, n) }
func (c *Collector) IncSetAttempts()                  { atomic.AddUint64(&c.m.SetAttempts, 1) }
func (c *Collector) IncSetErrors()                    { atomic.AddUint64(&c.m.SetErrors, 1) }
func (c *Collector) IncSetConflicts()                 { atomic.AddUint64(&c.m.SetConflicts, 1) }
func (c *Collector) IncSetConflictRetryExhausted()    { atomic.AddUint64(&c.m.SetConflictRetryExhausted, 1) }
func (c *Collector) AddDroppedDeltaConflict(n uint64) { atomicAddSaturating(&c.m.DroppedDeltaConflict, n) }
func (c *Collector) IncSetUnknown()                   { atomic.AddUint64(&c.m.SetUnknown, 1) }
func (c *Collector) IncSetUnknownApplied()            { atomic.AddUint64(&c.m.SetUnknownApplied, 1) }
func (c *Collector) IncSetUnknownNotApplied()         { atomic.AddUint64(&c.m.SetUnknownNotApplied, 1) }
func (c *Collector) IncSetUnknownConflict()           { atomic.AddUint64(&c.m.SetUnknownConflict, 1) }
func (c *Collector) IncGhostCommits()                 { atomic.AddUint64(&c.m.GhostCommits, 1) }
func (c *Collector) IncSetRetryExhausted()            { atomic.AddUint64(&c.m.SetRetryExhausted, 1) }
func (c *Collector) AddDroppedDeltaSet(n uint64)      { atomicAddSaturating(&c.m.DroppedDeltaSet, n) }
func (c *Collector) AddPendingPreparedChunks(n int64) { atomic.AddInt64(&c.m.PendingPreparedChunks, n) }

func (c *Collector) AddCommittedCounterDelta(n uint64)      { atomicAddSaturating(&c.m.CommittedCounterDelta, n) }
func (c *Collector) AddUnresolvedDelta(n uint64)            { atomicAddSaturating(&c.m.UnresolvedDelta, n) }
func (c *Collector) AddShutdownDroppedDelta(n uint64)       { atomicAddSaturating(&c.m.ShutdownDroppedDelta, n) }
func (c *Collector) IncInvalidCounterResets()               { atomic.AddUint64(&c.m.InvalidCounterResets, 1) }
func (c *Collector) AddInvalidCounterDeltaDropped(n uint64) { atomicAddSaturating(&c.m.InvalidCounterDeltaDropped, n) }

// Schedule metrics
func (c *Collector) IncScheduleAttempts()       { atomic.AddUint64(&c.m.ScheduleAttempts, 1) }
func (c *Collector) IncScheduleErrors()         { atomic.AddUint64(&c.m.ScheduleErrors, 1) }
func (c *Collector) IncScheduleMissing()        { atomic.AddUint64(&c.m.ScheduleMissing, 1) }
func (c *Collector) IncScheduleRetryExhausted() { atomic.AddUint64(&c.m.ScheduleRetryExhausted, 1) }
func (c *Collector) IncCompletedBatches()       { atomic.AddUint64(&c.m.CompletedBatches, 1) }

func (c *Collector) SetLastBatchSize(size int64)        { atomic.StoreInt64(&c.m.LastBatchSize, size) }
func (c *Collector) SetLastFlushDurationMs(durMs int64) { atomic.StoreInt64(&c.m.LastFlushDurationMs, durMs) }
func (c *Collector) IncPermanentErrors()                { atomic.AddUint64(&c.m.PermanentErrors, 1) }
func (c *Collector) IncResourceErrors()                 { atomic.AddUint64(&c.m.ResourceErrors, 1) }
func (c *Collector) AddParkedWorkers(n int64)           { atomic.AddInt64(&c.m.ParkedWorkers, n) }
func (c *Collector) IncShutdownIncomplete()             { atomic.AddUint64(&c.m.ShutdownIncomplete, 1) }
func (c *Collector) SetReadyState(ready bool) {
	var val int64
	if ready {
		val = 1
	}
	atomic.StoreInt64(&c.m.ReadyState, val)
}

func (c *Collector) Snapshot() Metrics {
	return Metrics{
		ReceivedPackets:            atomic.LoadUint64(&c.m.ReceivedPackets),
		ValidEvents:                atomic.LoadUint64(&c.m.ValidEvents),
		InvalidTruncatedPackets:    atomic.LoadUint64(&c.m.InvalidTruncatedPackets),
		WorkerQueueDrop:            atomic.LoadUint64(&c.m.WorkerQueueDrop),
		ActiveLimitDrop:            atomic.LoadUint64(&c.m.ActiveLimitDrop),
		DeltaOverflowDrop:          atomic.LoadUint64(&c.m.DeltaOverflowDrop),
		ActiveKeys:                 atomic.LoadInt64(&c.m.ActiveKeys),
		ActiveIdentityBytes:        atomic.LoadInt64(&c.m.ActiveIdentityBytes),
		EventQueueDepth:            atomic.LoadInt64(&c.m.EventQueueDepth),
		FrozenQueueDepth:           atomic.LoadInt64(&c.m.FrozenQueueDepth),
		HandoffRetryAttempts:       atomic.LoadUint64(&c.m.HandoffRetryAttempts),
		HandoffRetryExhausted:      atomic.LoadUint64(&c.m.HandoffRetryExhausted),
		DroppedDeltaHandoff:        atomic.LoadUint64(&c.m.DroppedDeltaHandoff),
		ControlCacheEntries:        atomic.LoadInt64(&c.m.ControlCacheEntries),
		ControlCacheHits:           atomic.LoadUint64(&c.m.ControlCacheHits),
		ControlCacheMisses:         atomic.LoadUint64(&c.m.ControlCacheMisses),
		ControlReadAttempts:        atomic.LoadUint64(&c.m.ControlReadAttempts),
		ControlReadErrors:          atomic.LoadUint64(&c.m.ControlReadErrors),
		ControlCreateAttempts:      atomic.LoadUint64(&c.m.ControlCreateAttempts),
		ControlCreateErrors:        atomic.LoadUint64(&c.m.ControlCreateErrors),
		ControlCreateEexist:        atomic.LoadUint64(&c.m.ControlCreateEexist),
		ControlBlockedResharding:   atomic.LoadUint64(&c.m.ControlBlockedResharding),
		ControlInvalid:             atomic.LoadUint64(&c.m.ControlInvalid),
		ControlNameConflict:        atomic.LoadUint64(&c.m.ControlNameConflict),
		ControlNameRepairAttempts:  atomic.LoadUint64(&c.m.ControlNameRepairAttempts),
		ControlNameRepairErrors:    atomic.LoadUint64(&c.m.ControlNameRepairErrors),
		ControlRetryAttempts:       atomic.LoadUint64(&c.m.ControlRetryAttempts),
		ControlRetryExhausted:      atomic.LoadUint64(&c.m.ControlRetryExhausted),
		DroppedDeltasBlockedBucket: atomic.LoadUint64(&c.m.DroppedDeltasBlockedBucket),
		DroppedDeltaControl:        atomic.LoadUint64(&c.m.DroppedDeltaControl),
		ControlDeletedBucket:       atomic.LoadUint64(&c.m.ControlDeletedBucket),
		DroppedDeltasDeletedBucket: atomic.LoadUint64(&c.m.DroppedDeltasDeletedBucket),
		ReadAttempts:               atomic.LoadUint64(&c.m.ReadAttempts),
		ReadErrors:                 atomic.LoadUint64(&c.m.ReadErrors),
		ReadRetryExhausted:         atomic.LoadUint64(&c.m.ReadRetryExhausted),
		DroppedDeltaRead:           atomic.LoadUint64(&c.m.DroppedDeltaRead),
		SetAttempts:                atomic.LoadUint64(&c.m.SetAttempts),
		SetErrors:                  atomic.LoadUint64(&c.m.SetErrors),
		SetConflicts:               atomic.LoadUint64(&c.m.SetConflicts),
		SetConflictRetryExhausted:  atomic.LoadUint64(&c.m.SetConflictRetryExhausted),
		DroppedDeltaConflict:       atomic.LoadUint64(&c.m.DroppedDeltaConflict),
		SetUnknown:                 atomic.LoadUint64(&c.m.SetUnknown),
		SetUnknownApplied:          atomic.LoadUint64(&c.m.SetUnknownApplied),
		SetUnknownNotApplied:       atomic.LoadUint64(&c.m.SetUnknownNotApplied),
		SetUnknownConflict:         atomic.LoadUint64(&c.m.SetUnknownConflict),
		GhostCommits:               atomic.LoadUint64(&c.m.GhostCommits),
		SetRetryExhausted:          atomic.LoadUint64(&c.m.SetRetryExhausted),
		DroppedDeltaSet:            atomic.LoadUint64(&c.m.DroppedDeltaSet),
		PendingPreparedChunks:      atomic.LoadInt64(&c.m.PendingPreparedChunks),
		CommittedCounterDelta:      atomic.LoadUint64(&c.m.CommittedCounterDelta),
		UnresolvedDelta:            atomic.LoadUint64(&c.m.UnresolvedDelta),
		ShutdownDroppedDelta:       atomic.LoadUint64(&c.m.ShutdownDroppedDelta),
		InvalidCounterResets:       atomic.LoadUint64(&c.m.InvalidCounterResets),
		InvalidCounterDeltaDropped: atomic.LoadUint64(&c.m.InvalidCounterDeltaDropped),
		ScheduleAttempts:           atomic.LoadUint64(&c.m.ScheduleAttempts),
		ScheduleErrors:             atomic.LoadUint64(&c.m.ScheduleErrors),
		ScheduleMissing:            atomic.LoadUint64(&c.m.ScheduleMissing),
		ScheduleRetryExhausted:     atomic.LoadUint64(&c.m.ScheduleRetryExhausted),
		CompletedBatches:           atomic.LoadUint64(&c.m.CompletedBatches),
		LastBatchSize:              atomic.LoadInt64(&c.m.LastBatchSize),
		LastFlushDurationMs:        atomic.LoadInt64(&c.m.LastFlushDurationMs),
		PermanentErrors:            atomic.LoadUint64(&c.m.PermanentErrors),
		ResourceErrors:             atomic.LoadUint64(&c.m.ResourceErrors),
		ParkedWorkers:              atomic.LoadInt64(&c.m.ParkedWorkers),
		ShutdownIncomplete:         atomic.LoadUint64(&c.m.ShutdownIncomplete),
		ReadyState:                 atomic.LoadInt64(&c.m.ReadyState),
	}
}

func (c *Collector) LogSummary() {
	snap := c.Snapshot()
	data, err := json.Marshal(snap)
	if err == nil {
		fmt.Printf("[%s] INGRESS_METRICS: %s\n", time.Now().UTC().Format(time.RFC3339), string(data))
	}
}
