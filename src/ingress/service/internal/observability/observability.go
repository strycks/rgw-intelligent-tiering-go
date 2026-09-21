package observability

import (
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"
)

type Metrics struct {
	ReceivedPackets            uint64 `json:"received_packets"`
	ValidEvents                uint64 `json:"valid_events"`
	InvalidTruncatedPackets    uint64 `json:"invalid_truncated_packets"`
	WorkerQueueDrop            uint64 `json:"worker_queue_drop"`
	ActiveLimitDrop            uint64 `json:"active_limit_drop"`
	DeltaOverflowDrop          uint64 `json:"delta_overflow_drop"`
	ActiveKeys                 int64  `json:"active_keys"`
	ActiveIdentityBytes        int64  `json:"active_identity_bytes"`
	EventQueueDepth            int64  `json:"event_queue_depth"`
	FrozenQueueDepth           int64  `json:"frozen_queue_depth"`
	ReadAttempts               uint64 `json:"read_attempts"`
	ReadErrors                 uint64 `json:"read_errors"`
	SetAttempts                uint64 `json:"set_attempts"`
	SetErrors                  uint64 `json:"set_errors"`
	SetUnknown                 uint64 `json:"set_unknown"`
	PendingPreparedChunks      int64  `json:"pending_prepared_chunks"`
	CommittedCounterDelta      uint64 `json:"committed_counter_delta"`
	InvalidCounterDeltaDropped uint64 `json:"invalid_counter_delta_dropped"`
	ScheduleAttempts           uint64 `json:"schedule_attempts"`
	ScheduleErrors             uint64 `json:"schedule_errors"`
	ScheduleMissing            uint64 `json:"schedule_missing"`
	CompletedBatches           uint64 `json:"completed_batches"`
	LastBatchSize              int64  `json:"last_batch_size"`
	LastFlushDurationMs        int64  `json:"last_flush_duration_ms"`
	OldestPendingAgeMs         int64  `json:"oldest_pending_age_ms"`
	ReadyState                 int64  `json:"ready_state"`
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

func (c *Collector) IncReadAttempts()                 { atomic.AddUint64(&c.m.ReadAttempts, 1) }
func (c *Collector) IncReadErrors()                   { atomic.AddUint64(&c.m.ReadErrors, 1) }
func (c *Collector) IncSetAttempts()                  { atomic.AddUint64(&c.m.SetAttempts, 1) }
func (c *Collector) IncSetErrors()                    { atomic.AddUint64(&c.m.SetErrors, 1) }
func (c *Collector) IncSetUnknown()                   { atomic.AddUint64(&c.m.SetUnknown, 1) }
func (c *Collector) AddPendingPreparedChunks(n int64) { atomic.AddInt64(&c.m.PendingPreparedChunks, n) }

func (c *Collector) AddCommittedCounterDelta(n uint64)      { atomic.AddUint64(&c.m.CommittedCounterDelta, n) }
func (c *Collector) AddInvalidCounterDeltaDropped(n uint64) { atomic.AddUint64(&c.m.InvalidCounterDeltaDropped, n) }

func (c *Collector) IncScheduleAttempts() { atomic.AddUint64(&c.m.ScheduleAttempts, 1) }
func (c *Collector) IncScheduleErrors()   { atomic.AddUint64(&c.m.ScheduleErrors, 1) }
func (c *Collector) IncScheduleMissing()  { atomic.AddUint64(&c.m.ScheduleMissing, 1) }
func (c *Collector) IncCompletedBatches() { atomic.AddUint64(&c.m.CompletedBatches, 1) }

func (c *Collector) SetLastBatchSize(size int64)          { atomic.StoreInt64(&c.m.LastBatchSize, size) }
func (c *Collector) SetLastFlushDurationMs(durMs int64)   { atomic.StoreInt64(&c.m.LastFlushDurationMs, durMs) }
func (c *Collector) SetOldestPendingAgeMs(ageMs int64)    { atomic.StoreInt64(&c.m.OldestPendingAgeMs, ageMs) }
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
		ReadAttempts:               atomic.LoadUint64(&c.m.ReadAttempts),
		ReadErrors:                 atomic.LoadUint64(&c.m.ReadErrors),
		SetAttempts:                atomic.LoadUint64(&c.m.SetAttempts),
		SetErrors:                  atomic.LoadUint64(&c.m.SetErrors),
		SetUnknown:                 atomic.LoadUint64(&c.m.SetUnknown),
		PendingPreparedChunks:      atomic.LoadInt64(&c.m.PendingPreparedChunks),
		CommittedCounterDelta:      atomic.LoadUint64(&c.m.CommittedCounterDelta),
		InvalidCounterDeltaDropped: atomic.LoadUint64(&c.m.InvalidCounterDeltaDropped),
		ScheduleAttempts:           atomic.LoadUint64(&c.m.ScheduleAttempts),
		ScheduleErrors:             atomic.LoadUint64(&c.m.ScheduleErrors),
		ScheduleMissing:            atomic.LoadUint64(&c.m.ScheduleMissing),
		CompletedBatches:           atomic.LoadUint64(&c.m.CompletedBatches),
		LastBatchSize:              atomic.LoadInt64(&c.m.LastBatchSize),
		LastFlushDurationMs:        atomic.LoadInt64(&c.m.LastFlushDurationMs),
		OldestPendingAgeMs:         atomic.LoadInt64(&c.m.OldestPendingAgeMs),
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
