// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Structured JSON logging and cumulative atomic metrics for agent observability.
// Spec reference: PLAN_v1.md section 15.1, section 15.2; docs/PLANS/worker-v1/PLAN_v1.md §8.8; docs/PLANS/sched-recon/PLAN_v1.md §4.4; docs/PLANS/agent-backoff/PLAN_v1.md §5.2; docs/PLANS/sched-scale/PLAN_v1.md §5.2.
// Key Invariant: JSON log keys follow exact specification order; metrics use thread-safe atomics.
// Boundary: Stdout JSON formatting and metrics aggregation.

package observability

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type JobLog struct {
	Ts                string   `json:"ts"`
	Event             string   `json:"event"`
	Level             string   `json:"level"`
	Tenant            string   `json:"tenant"`
	BucketInstance    string   `json:"bucket_instance"`
	ShardVersion      uint64   `json:"shard_version"`
	Shard             uint64   `json:"shard"`
	KeyHex            string   `json:"key_hex"`
	Day               int64    `json:"day"`
	Today             int64    `json:"today"`
	Path              string   `json:"path"`
	Result            string   `json:"result"`
	DropReason        string   `json:"drop_reason"`
	DiscoverOutcome   string   `json:"discover_outcome"`
	TransitionOutcome string   `json:"transition_outcome"`
	Target            string   `json:"target"`
	BlockedReason     string   `json:"blocked_reason"`
	Revived           bool     `json:"revived"`
	HintMoved         bool     `json:"hint_moved"`
	EntryDeleted      bool     `json:"entry_deleted"`
	StateDeleted      bool     `json:"state_deleted"`
	CountersDeleted   int      `json:"counters_deleted"`
	GenBefore         *uint64  `json:"gen_before"`
	GenAfter          *uint64  `json:"gen_after"`
	ScoreBefore       *float64 `json:"score_before"`
	ScoreAfter        *float64 `json:"score_after"`
	Delta             *int64   `json:"delta"`
	K                 *int64   `json:"k"`
	NextEvalDay       *int64   `json:"next_eval_day"`
	DurationMs        int64    `json:"duration_ms"`
	LeaseRequeued     bool     `json:"lease_requeued"`
	LaneWaitMs        *int64   `json:"lane_wait_ms"`
	DropDetail        string   `json:"drop_detail"`
}

type DiagLog struct {
	Ts        string `json:"ts"`
	Event     string `json:"event"`
	Level     string `json:"level"`
	Component string `json:"component"`
	Op        string `json:"op"`
	Oid       string `json:"oid"`
	KeyHex    string `json:"key_hex"`
	Error     string `json:"error"`
}

type MetricsSnapshot struct {
	Ts                          string `json:"ts"`
	Event                       string `json:"event"`
	QueueLen                    int    `json:"queue_len"`
	Inflight                    int    `json:"inflight"`
	Passes                      uint64 `json:"passes"`
	JobsPushed                  uint64 `json:"jobs_pushed"`
	JobsDone                    uint64 `json:"jobs_done"`
	PathDeferPending            uint64 `json:"path_defer_pending"`
	PathK0                      uint64 `json:"path_k0"`
	PathRecalc                  uint64 `json:"path_recalc"`
	PathTransition              uint64 `json:"path_transition"`
	PathResume                  uint64 `json:"path_resume"`
	PathTombstone               uint64 `json:"path_tombstone"`
	PathDropped                 uint64 `json:"path_dropped"`
	ResultCommitted             uint64 `json:"result_committed"`
	ResultConflict              uint64 `json:"result_conflict"`
	ResultDeferred              uint64 `json:"result_deferred"`
	ResultDropped               uint64 `json:"result_dropped"`
	OutcomeCompleted            uint64 `json:"outcome_COMPLETED"`
	OutcomeAlreadyInTarget      uint64 `json:"outcome_ALREADY_IN_TARGET"`
	OutcomeStale                uint64 `json:"outcome_STALE"`
	OutcomeNotFound             uint64 `json:"outcome_NOT_FOUND"`
	OutcomeBusy                 uint64 `json:"outcome_BUSY"`
	OutcomeOverloaded           uint64 `json:"outcome_OVERLOADED"`
	OutcomeRetryable            uint64 `json:"outcome_RETRYABLE"`
	OutcomeUnknown              uint64 `json:"outcome_UNKNOWN"`
	OutcomeInvalidRequest       uint64 `json:"outcome_INVALID_REQUEST"`
	OutcomeUnsupported          uint64 `json:"outcome_UNSUPPORTED"`
	OutcomeInternalError        uint64 `json:"outcome_INTERNAL_ERROR"`
	OutcomeShuttingDown         uint64 `json:"outcome_SHUTTING_DOWN"`
	OidUnparsed                 uint64 `json:"oid_unparsed"`
	ListError                   uint64 `json:"list_error"`
	ScheduleOidRemoved          uint64 `json:"schedule_oid_removed"`
	EntryDeleteError            uint64 `json:"entry_delete_error"`
	RadosPermanent              uint64 `json:"rados_permanent"`
	PathNoData                  uint64 `json:"path_no_data"`
	PathGCWait                  uint64 `json:"path_gc_wait"`
	PathGC                      uint64 `json:"path_gc"`
	PathBucketDeleted           uint64 `json:"path_bucket_deleted"`
	GCStateDeleted              uint64 `json:"gc_state_deleted"`
	GCCounterDeleted            uint64 `json:"gc_counter_deleted"`
	GCCounterConflict           uint64 `json:"gc_counter_conflict"`
	BucketMarkedDeleted         uint64 `json:"bucket_marked_deleted"`
	PendingCacheHit             uint64 `json:"pending_cache_hit"`
	TransitionRequeued          uint64 `json:"transition_requeued"`
	TransitionLaneQueued        int    `json:"transition_lane_queued"`
	TransitionLaneActive        int    `json:"transition_lane_active"`
	ScheduleOidListings         uint64 `json:"schedule_oid_listings"`
	ScheduleDueOids             int    `json:"schedule_due_oids"`
	DiscoverRpcCalls            uint64 `json:"discover_rpc_calls"`
	BreakerOpen                 int    `json:"breaker_open"`
	BreakerOpens                uint64 `json:"breaker_opens"`
	BreakerRejected             uint64 `json:"breaker_rejected"`
	HoldoffSkipped              uint64 `json:"holdoff_skipped"`
	HoldoffEntries              int    `json:"holdoff_entries"`
	HoldoffFull                 uint64 `json:"holdoff_full"`
	DispatchThrottled           uint64 `json:"dispatch_throttled"`
	JobLogSuppressed            uint64 `json:"job_log_suppressed"`
	ScheduleOidForeign          uint64 `json:"schedule_oid_foreign"`
	ScheduleReapEnqueued        uint64 `json:"schedule_reap_enqueued"`
	ScheduleReapQueueFull       uint64 `json:"schedule_reap_queue_full"`
	ScheduleReapVersionMismatch uint64 `json:"schedule_reap_version_mismatch"`
	ScheduleReapErrors          uint64 `json:"schedule_reap_errors"`
	ScheduleReapPending         int    `json:"schedule_reap_pending"`
}

type Metrics struct {
	passes                      uint64
	jobsPushed                  uint64
	jobsDone                    uint64
	pathDeferPending            uint64
	pathK0                      uint64
	pathRecalc                  uint64
	pathTransition              uint64
	pathResume                  uint64
	pathTombstone               uint64
	pathDropped                 uint64
	resultCommitted             uint64
	resultConflict              uint64
	resultDeferred              uint64
	resultDropped               uint64
	outcomeCompleted            uint64
	outcomeAlreadyInTarget      uint64
	outcomeStale                uint64
	outcomeNotFound             uint64
	outcomeBusy                 uint64
	outcomeOverloaded           uint64
	outcomeRetryable            uint64
	outcomeUnknown              uint64
	outcomeInvalidRequest       uint64
	outcomeUnsupported          uint64
	outcomeInternalError        uint64
	outcomeShuttingDown         uint64
	oidUnparsed                 uint64
	listError                   uint64
	scheduleOidRemoved          uint64
	entryDeleteError            uint64
	radosPermanent              uint64
	pathNoData                  uint64
	pathGCWait                  uint64
	pathGC                      uint64
	pathBucketDeleted           uint64
	gcStateDeleted              uint64
	gcCounterDeleted            uint64
	gcCounterConflict           uint64
	bucketMarkedDeleted         uint64
	pendingCacheHit             uint64
	transitionRequeued          uint64
	transitionLaneQueued        int64
	transitionLaneActive        int64
	scheduleOidListings         uint64
	scheduleDueOids             int64
	discoverRpcCalls            uint64
	breakerOpen                 int64
	breakerOpens                uint64
	breakerRejected             uint64
	holdoffSkipped              uint64
	holdoffEntries              int64
	holdoffFull                 uint64
	dispatchThrottled           uint64
	jobLogSuppressed            uint64
	scheduleOidForeign          uint64
	scheduleReapEnqueued        uint64
	scheduleReapQueueFull       uint64
	scheduleReapVersionMismatch uint64
	scheduleReapErrors          uint64
	scheduleReapPending         int64
}

func NewMetrics() *Metrics {
	return &Metrics{}
}

func (m *Metrics) IncPasses()             { atomic.AddUint64(&m.passes, 1) }
func (m *Metrics) IncJobsPushed()         { atomic.AddUint64(&m.jobsPushed, 1) }
func (m *Metrics) IncJobsDone()           { atomic.AddUint64(&m.jobsDone, 1) }
func (m *Metrics) IncOidUnparsed()        { atomic.AddUint64(&m.oidUnparsed, 1) }
func (m *Metrics) IncListError()          { atomic.AddUint64(&m.listError, 1) }
func (m *Metrics) IncScheduleOidRemoved() { atomic.AddUint64(&m.scheduleOidRemoved, 1) }
func (m *Metrics) IncEntryDeleteError()   { atomic.AddUint64(&m.entryDeleteError, 1) }
func (m *Metrics) IncRadosPermanent()     { atomic.AddUint64(&m.radosPermanent, 1) }

func (m *Metrics) IncPath(path string) {
	switch path {
	case "defer_pending":
		atomic.AddUint64(&m.pathDeferPending, 1)
	case "k0":
		atomic.AddUint64(&m.pathK0, 1)
	case "recalc":
		atomic.AddUint64(&m.pathRecalc, 1)
	case "transition":
		atomic.AddUint64(&m.pathTransition, 1)
	case "resume":
		atomic.AddUint64(&m.pathResume, 1)
	case "tombstone":
		atomic.AddUint64(&m.pathTombstone, 1)
	case "no_data":
		atomic.AddUint64(&m.pathNoData, 1)
	case "gc_wait":
		atomic.AddUint64(&m.pathGCWait, 1)
	case "gc":
		atomic.AddUint64(&m.pathGC, 1)
	case "bucket_deleted":
		atomic.AddUint64(&m.pathBucketDeleted, 1)
	case "dropped":
		atomic.AddUint64(&m.pathDropped, 1)
	}
}

func (m *Metrics) IncGCStateDeleted()           { atomic.AddUint64(&m.gcStateDeleted, 1) }
func (m *Metrics) AddGCCounterDeleted(n uint64) { atomic.AddUint64(&m.gcCounterDeleted, n) }
func (m *Metrics) IncGCCounterConflict()        { atomic.AddUint64(&m.gcCounterConflict, 1) }
func (m *Metrics) IncBucketMarkedDeleted()      { atomic.AddUint64(&m.bucketMarkedDeleted, 1) }
func (m *Metrics) IncPendingCacheHit()          { atomic.AddUint64(&m.pendingCacheHit, 1) }
func (m *Metrics) IncTransitionRequeued()       { atomic.AddUint64(&m.transitionRequeued, 1) }
func (m *Metrics) SetTransitionLaneQueued(n int) {
	atomic.StoreInt64(&m.transitionLaneQueued, int64(n))
}
func (m *Metrics) IncTransitionLaneActive() { atomic.AddInt64(&m.transitionLaneActive, 1) }
func (m *Metrics) DecTransitionLaneActive() { atomic.AddInt64(&m.transitionLaneActive, -1) }
func (m *Metrics) IncScheduleOidListings()  { atomic.AddUint64(&m.scheduleOidListings, 1) }
func (m *Metrics) SetScheduleDueOids(n int) { atomic.StoreInt64(&m.scheduleDueOids, int64(n)) }

func (m *Metrics) IncDiscoverRpcCalls() {
	if m != nil {
		atomic.AddUint64(&m.discoverRpcCalls, 1)
	}
}
func (m *Metrics) SetBreakerOpen(open bool) {
	if m != nil {
		var val int64
		if open {
			val = 1
		}
		atomic.StoreInt64(&m.breakerOpen, val)
	}
}
func (m *Metrics) IncBreakerOpens() {
	if m != nil {
		atomic.AddUint64(&m.breakerOpens, 1)
	}
}
func (m *Metrics) IncBreakerRejected() {
	if m != nil {
		atomic.AddUint64(&m.breakerRejected, 1)
	}
}
func (m *Metrics) IncHoldoffSkipped() {
	if m != nil {
		atomic.AddUint64(&m.holdoffSkipped, 1)
	}
}
func (m *Metrics) SetHoldoffEntries(n int) {
	if m != nil {
		atomic.StoreInt64(&m.holdoffEntries, int64(n))
	}
}
func (m *Metrics) IncHoldoffFull() {
	if m != nil {
		atomic.AddUint64(&m.holdoffFull, 1)
	}
}
func (m *Metrics) IncDispatchThrottled() {
	if m != nil {
		atomic.AddUint64(&m.dispatchThrottled, 1)
	}
}
func (m *Metrics) IncJobLogSuppressed() {
	if m != nil {
		atomic.AddUint64(&m.jobLogSuppressed, 1)
	}
}

func (m *Metrics) IncScheduleOidForeign() {
	if m != nil {
		atomic.AddUint64(&m.scheduleOidForeign, 1)
	}
}

func (m *Metrics) IncScheduleReapEnqueued() {
	if m != nil {
		atomic.AddUint64(&m.scheduleReapEnqueued, 1)
	}
}

func (m *Metrics) IncScheduleReapQueueFull() {
	if m != nil {
		atomic.AddUint64(&m.scheduleReapQueueFull, 1)
	}
}

func (m *Metrics) IncScheduleReapVersionMismatch() {
	if m != nil {
		atomic.AddUint64(&m.scheduleReapVersionMismatch, 1)
	}
}

func (m *Metrics) IncScheduleReapErrors() {
	if m != nil {
		atomic.AddUint64(&m.scheduleReapErrors, 1)
	}
}

func (m *Metrics) SetScheduleReapPending(n int) {
	if m != nil {
		atomic.StoreInt64(&m.scheduleReapPending, int64(n))
	}
}

func (m *Metrics) IncResult(res string) {
	switch res {
	case "committed":
		atomic.AddUint64(&m.resultCommitted, 1)
	case "conflict":
		atomic.AddUint64(&m.resultConflict, 1)
	case "deferred":
		atomic.AddUint64(&m.resultDeferred, 1)
	case "dropped":
		atomic.AddUint64(&m.resultDropped, 1)
	}
}

func (m *Metrics) IncOutcome(out string) {
	switch out {
	case "COMPLETED":
		atomic.AddUint64(&m.outcomeCompleted, 1)
	case "ALREADY_IN_TARGET":
		atomic.AddUint64(&m.outcomeAlreadyInTarget, 1)
	case "STALE":
		atomic.AddUint64(&m.outcomeStale, 1)
	case "NOT_FOUND":
		atomic.AddUint64(&m.outcomeNotFound, 1)
	case "BUSY":
		atomic.AddUint64(&m.outcomeBusy, 1)
	case "OVERLOADED":
		atomic.AddUint64(&m.outcomeOverloaded, 1)
	case "RETRYABLE":
		atomic.AddUint64(&m.outcomeRetryable, 1)
	case "UNKNOWN":
		atomic.AddUint64(&m.outcomeUnknown, 1)
	case "INVALID_REQUEST":
		atomic.AddUint64(&m.outcomeInvalidRequest, 1)
	case "UNSUPPORTED":
		atomic.AddUint64(&m.outcomeUnsupported, 1)
	case "INTERNAL_ERROR":
		atomic.AddUint64(&m.outcomeInternalError, 1)
	case "SHUTTING_DOWN":
		atomic.AddUint64(&m.outcomeShuttingDown, 1)
	}
}

func (m *Metrics) Snapshot(queueLen, inflight int) MetricsSnapshot {
	return MetricsSnapshot{
		Ts:                          time.Now().UTC().Format(time.RFC3339Nano),
		Event:                       "metrics",
		QueueLen:                    queueLen,
		Inflight:                    inflight,
		Passes:                      atomic.LoadUint64(&m.passes),
		JobsPushed:                  atomic.LoadUint64(&m.jobsPushed),
		JobsDone:                    atomic.LoadUint64(&m.jobsDone),
		PathDeferPending:            atomic.LoadUint64(&m.pathDeferPending),
		PathK0:                      atomic.LoadUint64(&m.pathK0),
		PathRecalc:                  atomic.LoadUint64(&m.pathRecalc),
		PathTransition:              atomic.LoadUint64(&m.pathTransition),
		PathResume:                  atomic.LoadUint64(&m.pathResume),
		PathTombstone:               atomic.LoadUint64(&m.pathTombstone),
		PathDropped:                 atomic.LoadUint64(&m.pathDropped),
		ResultCommitted:             atomic.LoadUint64(&m.resultCommitted),
		ResultConflict:              atomic.LoadUint64(&m.resultConflict),
		ResultDeferred:              atomic.LoadUint64(&m.resultDeferred),
		ResultDropped:               atomic.LoadUint64(&m.resultDropped),
		OutcomeCompleted:            atomic.LoadUint64(&m.outcomeCompleted),
		OutcomeAlreadyInTarget:      atomic.LoadUint64(&m.outcomeAlreadyInTarget),
		OutcomeStale:                atomic.LoadUint64(&m.outcomeStale),
		OutcomeNotFound:             atomic.LoadUint64(&m.outcomeNotFound),
		OutcomeBusy:                 atomic.LoadUint64(&m.outcomeBusy),
		OutcomeOverloaded:           atomic.LoadUint64(&m.outcomeOverloaded),
		OutcomeRetryable:            atomic.LoadUint64(&m.outcomeRetryable),
		OutcomeUnknown:              atomic.LoadUint64(&m.outcomeUnknown),
		OutcomeInvalidRequest:       atomic.LoadUint64(&m.outcomeInvalidRequest),
		OutcomeUnsupported:          atomic.LoadUint64(&m.outcomeUnsupported),
		OutcomeInternalError:        atomic.LoadUint64(&m.outcomeInternalError),
		OutcomeShuttingDown:         atomic.LoadUint64(&m.outcomeShuttingDown),
		OidUnparsed:                 atomic.LoadUint64(&m.oidUnparsed),
		ListError:                   atomic.LoadUint64(&m.listError),
		ScheduleOidRemoved:          atomic.LoadUint64(&m.scheduleOidRemoved),
		EntryDeleteError:            atomic.LoadUint64(&m.entryDeleteError),
		RadosPermanent:              atomic.LoadUint64(&m.radosPermanent),
		PathNoData:                  atomic.LoadUint64(&m.pathNoData),
		PathGCWait:                  atomic.LoadUint64(&m.pathGCWait),
		PathGC:                      atomic.LoadUint64(&m.pathGC),
		PathBucketDeleted:           atomic.LoadUint64(&m.pathBucketDeleted),
		GCStateDeleted:              atomic.LoadUint64(&m.gcStateDeleted),
		GCCounterDeleted:            atomic.LoadUint64(&m.gcCounterDeleted),
		GCCounterConflict:           atomic.LoadUint64(&m.gcCounterConflict),
		BucketMarkedDeleted:         atomic.LoadUint64(&m.bucketMarkedDeleted),
		PendingCacheHit:             atomic.LoadUint64(&m.pendingCacheHit),
		TransitionRequeued:          atomic.LoadUint64(&m.transitionRequeued),
		TransitionLaneQueued:        int(atomic.LoadInt64(&m.transitionLaneQueued)),
		TransitionLaneActive:        int(atomic.LoadInt64(&m.transitionLaneActive)),
		ScheduleOidListings:         atomic.LoadUint64(&m.scheduleOidListings),
		ScheduleDueOids:             int(atomic.LoadInt64(&m.scheduleDueOids)),
		DiscoverRpcCalls:            atomic.LoadUint64(&m.discoverRpcCalls),
		BreakerOpen:                 int(atomic.LoadInt64(&m.breakerOpen)),
		BreakerOpens:                atomic.LoadUint64(&m.breakerOpens),
		BreakerRejected:             atomic.LoadUint64(&m.breakerRejected),
		HoldoffSkipped:              atomic.LoadUint64(&m.holdoffSkipped),
		HoldoffEntries:              int(atomic.LoadInt64(&m.holdoffEntries)),
		HoldoffFull:                 atomic.LoadUint64(&m.holdoffFull),
		DispatchThrottled:           atomic.LoadUint64(&m.dispatchThrottled),
		JobLogSuppressed:            atomic.LoadUint64(&m.jobLogSuppressed),
		ScheduleOidForeign:          atomic.LoadUint64(&m.scheduleOidForeign),
		ScheduleReapEnqueued:        atomic.LoadUint64(&m.scheduleReapEnqueued),
		ScheduleReapQueueFull:       atomic.LoadUint64(&m.scheduleReapQueueFull),
		ScheduleReapVersionMismatch: atomic.LoadUint64(&m.scheduleReapVersionMismatch),
		ScheduleReapErrors:          atomic.LoadUint64(&m.scheduleReapErrors),
		ScheduleReapPending:         int(atomic.LoadInt64(&m.scheduleReapPending)),
	}
}

// KeyToHex encodes a raw byte key K into lowercase hex string.
func KeyToHex(key string) string {
	return hex.EncodeToString([]byte(key))
}

// JobLogLevel determines the log level for a job according to FIX_v1 section 5.9(f).
func JobLogLevel(dropReason, transitionOutcome, blockedReason, result string, deleteKeyErr bool) string {
	if dropReason == "rados_permanent" ||
		transitionOutcome == "UNSUPPORTED" ||
		transitionOutcome == "INVALID_REQUEST" ||
		transitionOutcome == "INTERNAL_ERROR" {
		return "error"
	}
	if result == "dropped" || blockedReason == "unknown_storage_class" || deleteKeyErr {
		return "warn"
	}
	return "info"
}

// Logger writes structured JSON logs for jobs, metrics, and diagnostics.
type Logger struct {
	mu sync.Mutex
	w  io.Writer
}

func NewLogger(w io.Writer) *Logger {
	if w == nil {
		w = os.Stdout
	}
	return &Logger{w: w}
}

func (l *Logger) Job(log JobLog) error {
	if log.Ts == "" {
		log.Ts = time.Now().UTC().Format(time.RFC3339Nano)
	}
	log.Event = "job"
	if log.Level == "" {
		log.Level = JobLogLevel(log.DropReason, log.TransitionOutcome, log.BlockedReason, log.Result, false)
	}
	data, err := json.Marshal(log)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = fmt.Fprintf(l.w, "%s\n", data)
	return err
}

func (l *Logger) Metrics(m *Metrics, queueLen, inflight int) error {
	snap := m.Snapshot(queueLen, inflight)
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = fmt.Fprintf(l.w, "%s\n", data)
	return err
}

func (l *Logger) Diag(d DiagLog) error {
	if d.Ts == "" {
		d.Ts = time.Now().UTC().Format(time.RFC3339Nano)
	}
	d.Event = "diag"
	data, err := json.Marshal(d)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, err = fmt.Fprintf(l.w, "%s\n", data)
	return err
}

// LogJobTo writes a job log JSON line to the specified writer.
func LogJobTo(w io.Writer, log JobLog) error {
	return NewLogger(w).Job(log)
}

// LogJob logs a job to stdout.
func LogJob(log JobLog) error {
	return LogJobTo(os.Stdout, log)
}

// LogMetricsTo writes a metrics snapshot JSON line to the specified writer.
func LogMetricsTo(w io.Writer, m *Metrics, queueLen, inflight int) error {
	return NewLogger(w).Metrics(m, queueLen, inflight)
}

// LogMetrics logs metrics snapshot to stdout.
func LogMetrics(m *Metrics, queueLen, inflight int) error {
	return LogMetricsTo(os.Stdout, m, queueLen, inflight)
}
