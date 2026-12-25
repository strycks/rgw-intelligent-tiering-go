// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Tiering agent Worker execution engine (evaluation, transitions, CAS, and retry).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.3-5.7, section 5.9, PLAN_v1.md section 11, section 8.4, section 15.1; docs/PLANS/agent/FIX_v2.md §5.2; docs/PLANS/worker-v1/PLAN_v1.md §4, §5, §6, §7, §8; docs/PLANS/worker-v1/FIX_v1.md §2.1, §2.5; docs/PLANS/agent-backoff/PLAN_v1.md §6.2.
// Key Invariant: All state mutations execute via CAS; transitions are fenced with leased PENDING state; clock read post-I/O.
// Boundary: Consumes jobs from JobQueue or direct eval; interacts with stores, Transitioner, and Logger.

package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/countersum"
	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/ewma"
	"github.com/strycks/rgw-tiering-agent/internal/gc"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/testhooks"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

type Worker struct {
	id           int
	cfg          *config.ResolvedConfig
	ds           int64
	ingressIDs   []uint32
	clk          clock.Clock
	stateStore   store.StateStore
	counterStore store.CounterStore
	schedStore   store.ScheduleStore
	ctlCache     *controlcache.Cache
	transitioner transition.Transitioner
	metrics      *observability.Metrics
	inflight     *inflight.Set
	log          *observability.Logger
	rng          *rand.Rand
	pendingCache *PendingCache
	lane         *TransitionLane
	breaker      *dispatch.Breaker
	holdoff      *dispatch.Holdoff
}

func (w *Worker) SetPendingCache(c *PendingCache) {
	w.pendingCache = c
}

func (w *Worker) SetTransitionLane(l *TransitionLane) {
	w.lane = l
}

func (w *Worker) SetBreaker(b *dispatch.Breaker) {
	w.breaker = b
}

func (w *Worker) SetHoldoff(h *dispatch.Holdoff) {
	w.holdoff = h
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for i := maxBytes; i >= 0; i-- {
		if utf8.ValidString(s[:i]) {
			return s[:i]
		}
	}
	return ""
}

func NewWorker(
	id int,
	cfg *config.ResolvedConfig,
	ds int64,
	ingressIDs []uint32,
	clk clock.Clock,
	stateStore store.StateStore,
	counterStore store.CounterStore,
	schedStore store.ScheduleStore,
	ctlCache *controlcache.Cache,
	transitioner transition.Transitioner,
	metrics *observability.Metrics,
	inf *inflight.Set,
	log *observability.Logger,
) *Worker {
	return &Worker{
		id:           id,
		cfg:          cfg,
		ds:           ds,
		ingressIDs:   ingressIDs,
		clk:          clk,
		stateStore:   stateStore,
		counterStore: counterStore,
		schedStore:   schedStore,
		ctlCache:     ctlCache,
		transitioner: transitioner,
		metrics:      metrics,
		inflight:     inf,
		log:          log,
		rng:          rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)*1000)),
	}
}

func scheduleOID(day int64, tenant, bucketInstance string, shardVersion, shard uint64) string {
	oid, _ := protocol.ScheduleOID(day, tenant, bucketInstance, shardVersion, shard)
	return oid
}

func (w *Worker) dropReason(step string, err error) string {
	if errors.Is(err, store.ErrPermanent) {
		if w.metrics != nil {
			w.metrics.IncRadosPermanent()
		}
		return "rados_permanent"
	}
	return step
}

// Handle processes j; emit is called exactly once with the final JobLog, either before Handle returns
// or later from the transition lane.
func (w *Worker) Handle(ctx context.Context, j job.Job, emit func(observability.JobLog)) {
	w.handle(ctx, j, true, emit)
}

// Process runs j synchronously (no lane) and returns its JobLog. Used by eval and unit tests.
func (w *Worker) Process(ctx context.Context, j job.Job) observability.JobLog {
	return w.handle(ctx, j, false, nil)
}

func (w *Worker) finish(j job.Job, jlog observability.JobLog, start time.Time, deleteKeyErr bool, laneWaitMs *int64, emit func(observability.JobLog)) observability.JobLog {
	jlog.LaneWaitMs = laneWaitMs
	jlog.DurationMs = time.Since(start).Milliseconds()
	jlog.Ts = time.Now().UTC().Format(time.RFC3339Nano)
	if jlog.Today == 0 && jlog.DropReason != "" {
		tNow := w.clk.Now()
		if td, err := protocol.DayIndex(tNow.Unix(), w.ds); err == nil {
			jlog.Today = td
		}
	}
	jlog.Level = observability.JobLogLevel(jlog.DropReason, jlog.TransitionOutcome, jlog.BlockedReason, jlog.Result, deleteKeyErr)
	if jlog.Result == "conflict" && w.pendingCache != nil {
		w.pendingCache.Delete(j.InflightKey())
	}
	if w.metrics != nil {
		w.metrics.IncJobsDone()
		w.metrics.IncPath(jlog.Path)
		w.metrics.IncResult(jlog.Result)
	}

	// Invariant: ABI3: Holdoff only delays dispatch; key's holdoff is updated before key's inflight is removed.
	if w.holdoff != nil {
		if jlog.Result == "dropped" {
			if jlog.DropReason != "discover_breaker_open" &&
				jlog.DropReason != "transition_breaker_open" &&
				jlog.DropReason != "transition_lane_canceled" {
				nowMs := uint64(w.clk.Now().UnixNano() / int64(time.Millisecond))
				w.holdoff.Fail(j.InflightKey(), nowMs)
			}
		} else {
			w.holdoff.Clear(j.InflightKey())
		}
	}

	// Invariant: WI5: Inflight removed immediately before emitting the job log; exactly one emit per job.
	if w.inflight != nil {
		w.inflight.Remove(j.InflightKey())
	}
	if emit != nil {
		emit(jlog)
	}
	return jlog
}

func (w *Worker) execTask(ctx context.Context, task *transitionTask, rng *rand.Rand, laneWaitMs *int64) observability.JobLog {
	if ctx.Err() != nil {
		task.jlog.DropReason = "transition_lane_canceled"
		task.jlog.Result = "dropped"
		return w.finish(task.j, task.jlog, task.start, task.deleteKeyErr, laneWaitMs, task.emit)
	}

	now := w.clk.Now()
	todayNow, err := protocol.DayIndex(now.Unix(), w.ds)
	if err != nil || todayNow != task.today {
		task.jlog.DropReason = "transition_day_changed"
		task.jlog.Result = "dropped"
		return w.finish(task.j, task.jlog, task.start, task.deleteKeyErr, laneWaitMs, task.emit)
	}

	// Invariant: ABI1: Job rejected by breaker does not read/write RADOS, call transitiond, or record breaker/holdoff.
	if w.breaker.IsOpen() {
		task.jlog.DropReason = "transition_breaker_open"
		task.jlog.Result = "dropped"
		if w.metrics != nil {
			w.metrics.IncBreakerRejected()
		}
		return w.finish(task.j, task.jlog, task.start, task.deleteKeyErr, laneWaitMs, task.emit)
	}

	// Invariant: WI4: read clock immediately before CAS1 in lane or synchronously; lease_until clock read at that moment
	claim := task.claimBase
	claim.Pending.LeaseUntilUnixMs = uint64(now.UnixMilli()) + uint64(w.cfg.LeaseMs)
	claim.Pending.JobID = job.NewJobID()

	claimRaw, err := state.Encode(claim)
	if err != nil {
		task.jlog.DropReason = "state_corrupt"
		task.jlog.Result = "dropped"
		return w.finish(task.j, task.jlog, task.start, task.deleteKeyErr, laneWaitMs, task.emit)
	}

	deleteKeyErr := task.deleteKeyErr
	err = w.stateStore.CAS(ctx, task.oidState, task.j.Key, task.prevRaw, claimRaw)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrObjectNotFound) {
			w.onConflict(ctx, task.j, task.oidState, &task.jlog, &deleteKeyErr)
			return w.finish(task.j, task.jlog, task.start, deleteKeyErr, laneWaitMs, task.emit)
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			applied, outcomeErr := w.resolveUnknownCAS(ctx, task.oidState, task.j.Key, task.prevRaw, claimRaw)
			if outcomeErr != nil {
				task.jlog.DropReason = outcomeErr.Error()
				task.jlog.Result = "dropped"
				return w.finish(task.j, task.jlog, task.start, deleteKeyErr, laneWaitMs, task.emit)
			}
			if !applied {
				w.onConflict(ctx, task.j, task.oidState, &task.jlog, &deleteKeyErr)
				return w.finish(task.j, task.jlog, task.start, deleteKeyErr, laneWaitMs, task.emit)
			}
		} else {
			task.jlog.DropReason = w.dropReason("state_write", err)
			task.jlog.Result = "dropped"
			return w.finish(task.j, task.jlog, task.start, deleteKeyErr, laneWaitMs, task.emit)
		}
	}

	testhooks.Trigger(testhooks.PointAfterCas1)

	out := w.transitionWithRetry(ctx, task.j, task.ctl, claim.Pending, task.mtimeNs, rng)
	resLog := w.commit(ctx, task.j, task.oidState, out, claimRaw, claim, task.score, task.want, task.tot, task.today, task.hintToday, &task.jlog, &deleteKeyErr)
	return w.finish(task.j, resLog, task.start, deleteKeyErr, laneWaitMs, task.emit)
}

func (w *Worker) handle(ctx context.Context, j job.Job, allowLane bool, emit func(observability.JobLog)) (jlog observability.JobLog) {
	start := time.Now()
	keyHex := observability.KeyToHex(j.Key)

	jlog = observability.JobLog{
		Event:             "job",
		Tenant:            j.Tenant,
		BucketInstance:    j.BucketInstance,
		ShardVersion:      j.ShardVersion,
		Shard:             j.Shard,
		KeyHex:            keyHex,
		Day:               j.Day,
		Path:              "dropped",
		Result:            "dropped",
		DropReason:        "",
		DiscoverOutcome:   "",
		TransitionOutcome: "",
		Target:            "",
		BlockedReason:     "",
		Revived:           false,
		HintMoved:         false,
		EntryDeleted:      false,
	}

	deleteKeyErr := false

	// Invariant: ABI1: Job rejected by breaker does not read/write RADOS, call transitiond, or record breaker/holdoff.
	if w.breaker.IsOpen() {
		jlog.DropReason = "discover_breaker_open"
		if w.metrics != nil {
			w.metrics.IncBreakerRejected()
		}
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}

	// 1. Bucket Control & shard validation (no clock read)
	ctl, err := w.ctlCache.Get(ctx, j.Tenant, j.BucketInstance)
	if err != nil {
		if errors.Is(err, store.ErrObjectNotFound) {
			jlog.DropReason = "control_missing"
		} else {
			jlog.DropReason = w.dropReason("control_error", err)
		}
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}

	// Invariant: I8: the worker never reads or writes state/counters of a DELETED or PURGED bucket.
	if ctl.ReshardStatus == protocol.ControlStatusDeleted || ctl.ReshardStatus == protocol.ControlStatusPurged {
		return w.finish(j, w.bucketDeletedEntry(ctx, j, &jlog, &deleteKeyErr), start, deleteKeyErr, nil, emit)
	}

	if ctl.ReshardStatus != protocol.ControlStatusActive {
		jlog.DropReason = "control_resharding"
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}
	if j.ShardVersion != ctl.ShardVersion {
		jlog.DropReason = "stale_shard_version"
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}
	if j.Shard >= ctl.NumShards {
		jlog.DropReason = "bad_shard"
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}
	expectedShard := uint64(protocol.ObjectShardID(protocol.DJB32([]byte(j.Key)), ctl.NumShards))
	if expectedShard != j.Shard {
		jlog.DropReason = "shard_mismatch"
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}

	// Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
	if w.pendingCache != nil {
		nowCache := w.clk.Now()
		// Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
		if _, ok := w.pendingCache.Get(j.InflightKey(), uint64(nowCache.UnixMilli())); ok {
			td, err := protocol.DayIndex(nowCache.Unix(), w.ds)
			if err == nil {
				jlog.Today = td
			}
			jlog.Path = "defer_pending"
			jlog.Result = "deferred"
			if w.metrics != nil {
				w.metrics.IncPendingCacheHit()
			}
			return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
		}
	}

	// 2. Read state (no clock read)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	raw, err := w.stateStore.Read(ctx, oidState, j.Key)
	if err != nil {
		jlog.DropReason = w.dropReason("state_read", err)
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}

	var st state.State
	stPresent := false
	if raw != nil {
		st, err = state.Decode(raw)
		if err != nil {
			jlog.DropReason = "state_corrupt"
			return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
		}
		stPresent = true
		jlog.GenBefore = &st.Generation
		jlog.ScoreBefore = &st.Score
	}

	// W3: early defer when pending lease is still valid
	if stPresent && st.Pending != nil {
		now0 := w.clk.Now()
		today0, err := protocol.DayIndex(now0.Unix(), w.ds)
		if err == nil && today0 >= st.LastEvalDay && uint64(now0.UnixMilli()) < st.Pending.LeaseUntilUnixMs {
			jlog.Today = today0
			jlog.Path = "defer_pending"
			jlog.Result = "deferred"
			if w.pendingCache != nil {
				// Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
				w.pendingCache.Put(j.InflightKey(), st.Pending.LeaseUntilUnixMs, uint64(now0.UnixMilli()))
			}
			return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
		}
	}

	// 3. Counter aggregation via countersum.TakeSnapshotParallel (no clock read)
	// Invariant: WI1: State read of the job completes before issuing any counter read.
	// Invariant: I3: the counter snapshot is taken before any Discover of this job; gcCollect cmp-deletes exactly the raw bytes read here.
	snap, err := countersum.TakeSnapshotParallel(ctx, w.counterStore, w.ingressIDs, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard, j.Key)
	if err != nil {
		if errors.Is(err, store.ErrCounterOverflow) {
			jlog.DropReason = "overflow"
		} else {
			jlog.DropReason = w.dropReason("counter", err)
		}
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}
	tot := snap.Total

	// 4. Time checks (FIX_v1 section 5.6 step 2)
	now := w.clk.Now()
	nowSec := now.Unix()
	nowMs := uint64(now.UnixMilli())
	today, err := protocol.DayIndex(nowSec, w.ds)
	if err != nil || (stPresent && today < st.LastEvalDay) {
		jlog.DropReason = "clock_regression"
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}
	jlog.Today = today

	// 5. if !stPresent && tot == 0 -> noData() (section 10.2)
	if !stPresent && tot == 0 {
		return w.finish(j, w.noData(ctx, j, &jlog, &deleteKeyErr), start, deleteKeyErr, nil, emit)
	}

	// 6. Branch selection for pending
	if stPresent && st.Pending != nil && nowMs < st.Pending.LeaseUntilUnixMs {
		jlog.Path = "defer_pending"
		jlog.Result = "deferred"
		if w.pendingCache != nil {
			// Invariant: WI3: Early defer_pending (state or cache) writes nothing; cache never holds lease_until greater than the value this process read or wrote.
			w.pendingCache.Put(j.InflightKey(), st.Pending.LeaseUntilUnixMs, nowMs)
		}
		return w.finish(j, jlog, start, deleteKeyErr, nil, emit)
	}

	if stPresent && st.Pending != nil && nowMs >= st.Pending.LeaseUntilUnixMs {
		return w.resume(ctx, j, ctl, oidState, raw, st, tot, today, &jlog, &deleteKeyErr, start, emit, allowLane)
	}

	// 7. if stPresent && st.Deleted -> deleted() (section 10.3)
	if stPresent && st.Deleted {
		return w.deleted(ctx, j, ctl, oidState, raw, st, snap, today, &jlog, &deleteKeyErr, start, emit, allowLane)
	}

	// 8. k0 / evaluate
	if stPresent && !st.Deleted && today == st.LastEvalDay {
		return w.finish(j, w.k0(ctx, j, oidState, raw, st, tot, today, &jlog, &deleteKeyErr), start, deleteKeyErr, nil, emit)
	}

	return w.evaluate(ctx, j, ctl, oidState, raw, stPresent, st, tot, today, &jlog, &deleteKeyErr, start, emit, allowLane)
}

func (w *Worker) deleteEntryIfClosed(ctx context.Context, j job.Job, jlog *observability.JobLog, deleteKeyErr *bool) {
	if j.Day < 0 {
		return // Subcommand eval: do not delete
	}
	now := w.clk.Now()
	closedDay, err := scheduler.ClosedDay(now.Unix(), w.cfg.CloseGraceMs, w.ds)
	if err != nil {
		if w.log != nil {
			_ = w.log.Diag(observability.DiagLog{
				Component: "worker",
				Op:        "closed_day",
				Level:     "warn",
				Error:     err.Error(),
			})
		}
		return
	}

	if j.Day > closedDay {
		return // Open day: do not delete
	}

	schedOID := scheduleOID(j.Day, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	err = w.schedStore.DeleteKey(ctx, schedOID, j.Key)
	if err != nil {
		if deleteKeyErr != nil {
			*deleteKeyErr = true
		}
		if w.metrics != nil {
			w.metrics.IncEntryDeleteError()
		}
		if w.log != nil {
			_ = w.log.Diag(observability.DiagLog{
				Component: "worker",
				Op:        "delete_key",
				Level:     "warn",
				Oid:       schedOID,
				KeyHex:    observability.KeyToHex(j.Key),
				Error:     err.Error(),
			})
		}
	} else {
		jlog.EntryDeleted = true
	}
}

func (w *Worker) onConflict(ctx context.Context, j job.Job, oidState string, jlog *observability.JobLog, deleteKeyErr *bool) {
	if w.pendingCache != nil {
		w.pendingCache.Delete(j.InflightKey())
	}
	jlog.Result = "conflict"
	raw2, err := w.stateStore.Read(ctx, oidState, j.Key)
	if err != nil || raw2 == nil {
		return
	}
	st2, err := state.Decode(raw2)
	if err != nil {
		return
	}

	if j.Day >= 0 && st2.Pending == nil && (st2.Deleted || st2.LastEvalDay >= j.Day) {
		if st2.NextEvalDay >= 0 {
			schedOID := scheduleOID(st2.NextEvalDay, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			err := w.schedStore.Insert(ctx, schedOID, j.Key)
			if err != nil {
				jlog.Result = "dropped"
				jlog.DropReason = w.dropReason("schedule_insert", err)
				return // Do not delete entry
			}
		}
		w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	}
}

func (w *Worker) k0(
	ctx context.Context,
	j job.Job,
	oidState string,
	raw []byte,
	st state.State,
	tot int64,
	today int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "k0"

	if st.NextEvalDay >= 0 {
		schedOID := scheduleOID(st.NextEvalDay, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
			jlog.DropReason = w.dropReason("schedule_insert", err)
			jlog.Result = "dropped"
			return *jlog
		}
	}

	if tot > st.LastCnt {
		todayOID := scheduleOID(today, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, todayOID, j.Key); err != nil {
			jlog.DropReason = w.dropReason("schedule_insert", err)
			jlog.Result = "dropped"
			return *jlog
		}
		jlog.HintMoved = true
	}

	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) noData(
	ctx context.Context,
	j job.Job,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "no_data"
	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) bucketDeletedEntry(
	ctx context.Context,
	j job.Job,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "bucket_deleted"
	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) gcWait(
	ctx context.Context,
	j job.Job,
	day int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "gc_wait"
	schedOID := scheduleOID(day, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
		jlog.DropReason = w.dropReason("schedule_insert", err)
		jlog.Result = "dropped"
		return *jlog
	}
	jlog.NextEvalDay = &day
	// Invariant: I6: the current entry is deleted only after the next entry was inserted successfully.
	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) gcCollect(
	ctx context.Context,
	j job.Job,
	oidState string,
	rawState []byte,
	snap countersum.Snapshot,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "gc"

	type cmpResult struct {
		idx int
		err error
	}

	presentCount := 0
	lastPresentIdx := -1
	for i, item := range snap.Items {
		if item.Present {
			presentCount++
			lastPresentIdx = i
		}
	}

	cmpResults := make(map[int]error, presentCount)

	if presentCount == 1 {
		item := snap.Items[lastPresentIdx]
		cmpResults[lastPresentIdx] = w.counterStore.CmpDelete(ctx, item.OID, j.Key, item.Raw)
	} else if presentCount > 1 {
		resCh := make(chan cmpResult, presentCount)
		var wg sync.WaitGroup
		wg.Add(presentCount)

		for i, item := range snap.Items {
			if !item.Present {
				continue
			}
			go func(c context.Context, idx int, it countersum.Item, k string) {
				defer wg.Done()
				err := w.counterStore.CmpDelete(c, it.OID, k, it.Raw)
				resCh <- cmpResult{idx: idx, err: err}
			}(ctx, i, item, j.Key)
		}

		wg.Wait()
		close(resCh)

		for res := range resCh {
			cmpResults[res.idx] = res.err
		}
	}

	type outcomeKind int
	const (
		outcomeConflict outcomeKind = iota
		outcomeDropped
	)

	type firstOutcome struct {
		kind       outcomeKind
		dropReason string
	}

	var first *firstOutcome

	for i, item := range snap.Items {
		if !item.Present {
			continue
		}
		err := cmpResults[i]
		if err == nil {
			jlog.CountersDeleted++
			continue
		}
		if errors.Is(err, store.ErrObjectNotFound) {
			continue
		}
		if errors.Is(err, store.ErrCASConflict) {
			_, present, rerr := w.counterStore.ReadRaw(ctx, item.OID, j.Key)
			if rerr != nil {
				if first == nil {
					first = &firstOutcome{kind: outcomeDropped, dropReason: w.dropReason("gc_counter_delete", rerr)}
				}
				continue
			}
			if !present {
				continue // D7: absent
			}
			if first == nil {
				first = &firstOutcome{kind: outcomeConflict}
			}
			continue
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			raw2, present, rerr := w.counterStore.ReadRaw(ctx, item.OID, j.Key)
			if rerr != nil {
				if first == nil {
					first = &firstOutcome{kind: outcomeDropped, dropReason: w.dropReason("gc_counter_unknown", rerr)}
				}
				continue
			}
			if !present {
				jlog.CountersDeleted++
				continue
			}
			if bytes.Equal(raw2, item.Raw) {
				if first == nil {
					first = &firstOutcome{kind: outcomeDropped, dropReason: "gc_counter_unknown"}
				}
				continue
			}
			if first == nil {
				first = &firstOutcome{kind: outcomeConflict}
			}
			continue
		}
		if first == nil {
			first = &firstOutcome{kind: outcomeDropped, dropReason: w.dropReason("gc_counter_delete", err)}
		}
	}

	if first != nil {
		if first.kind == outcomeConflict {
			jlog.Result = "conflict"
			if w.metrics != nil {
				w.metrics.IncGCCounterConflict()
			}
			return *jlog
		}
		jlog.DropReason = first.dropReason
		jlog.Result = "dropped"
		return *jlog
	}

	// Invariant: WI2: State CASDelete only runs after every cmp-delete in the snapshot has returned and been classified as deleted or absent.
	// Invariant: I5: no path reaches the state CAS-delete before every counter present in the snapshot has been deleted or confirmed absent; every early return above keeps the state and the entry.
	testhooks.TriggerKey(testhooks.PointGCAfterCounters, j.Key)

	// Invariant: I4: GC deletes counters first and the state only afterwards.
	err := w.stateStore.CASDelete(ctx, oidState, j.Key, rawState)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrObjectNotFound) {
			w.onConflict(ctx, j, oidState, jlog, deleteKeyErr)
			return *jlog
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			raw2, rerr := w.stateStore.Read(ctx, oidState, j.Key)
			if rerr != nil {
				jlog.DropReason = w.dropReason("cas_unknown", rerr)
				jlog.Result = "dropped"
				return *jlog
			}
			if raw2 == nil {
				// ok (already applied)
			} else if bytes.Equal(raw2, rawState) {
				jlog.DropReason = "cas_unknown_not_applied"
				jlog.Result = "dropped"
				return *jlog
			} else {
				w.onConflict(ctx, j, oidState, jlog, deleteKeyErr)
				return *jlog
			}
		} else {
			jlog.DropReason = w.dropReason("state_write", err)
			jlog.Result = "dropped"
			return *jlog
		}
	}

	if w.pendingCache != nil {
		w.pendingCache.Delete(j.InflightKey())
	}

	jlog.StateDeleted = true
	if w.metrics != nil {
		w.metrics.IncGCStateDeleted()
		w.metrics.AddGCCounterDeleted(uint64(jlog.CountersDeleted))
	}
	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) deleted(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	oidState string,
	raw []byte,
	st state.State,
	snap countersum.Snapshot,
	today int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
	start time.Time,
	emit func(observability.JobLog),
	allowLane bool,
) observability.JobLog {
	tot := snap.Total
	if tot > st.LastCnt {
		return w.evaluate(ctx, j, ctl, oidState, raw, true, st, tot, today, jlog, deleteKeyErr, start, emit, allowLane)
	}
	// Invariant: I7: a manual eval (Day < 0) never deletes counters or state.
	if j.Day < 0 || today < st.NextEvalDay {
		return w.finish(j, w.gcWait(ctx, j, st.NextEvalDay, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}
	if tot == st.LastCnt {
		return w.finish(j, w.gcCollect(ctx, j, oidState, raw, snap, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}
	// tot < st.LastCnt (prior GC crashed, counter reset, or ingress ID removed from config)
	resp, ok := w.discover(ctx, j, ctl, jlog)
	if !ok {
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}
	if resp.IsBucketNotFound() {
		return w.finish(j, w.markBucketDeleted(ctx, j, today, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}
	if resp.Outcome == tp.OutcomeNotFound {
		return w.finish(j, w.gcCollect(ctx, j, oidState, raw, snap, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}
	if resp.Outcome == tp.OutcomeDiscovered {
		if (resp.SnapshotFlags & tp.SnapshotPresent) == 0 {
			jlog.DropReason = "discover_no_snapshot"
			jlog.Result = "dropped"
			return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
		}
		return w.evaluateDiscovered(ctx, j, ctl, oidState, raw, true, st, tot, today, resp, jlog, deleteKeyErr, start, emit, allowLane)
	}
	jlog.DropReason = "discover_" + resp.Outcome.String()
	jlog.Result = "dropped"
	return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
}

// Invariant: I8: the worker never reads or writes state/counters of a DELETED or PURGED bucket.
func (w *Worker) markBucketDeleted(
	ctx context.Context,
	j job.Job,
	today int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "bucket_deleted"

	err := w.ctlCache.MarkDeleted(ctx, j.Tenant, j.BucketInstance, today)
	if err == nil {
		if w.metrics != nil {
			w.metrics.IncBucketMarkedDeleted()
		}
	} else if errors.Is(err, store.ErrObjectNotFound) {
		jlog.DropReason = "control_missing"
		jlog.Result = "dropped"
		return *jlog
	} else if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrUnknownOutcome) {
		ctl2, gerr := w.ctlCache.Get(ctx, j.Tenant, j.BucketInstance)
		if gerr != nil {
			jlog.DropReason = w.dropReason("control_error", gerr)
			jlog.Result = "dropped"
			return *jlog
		}
		if ctl2.ReshardStatus == protocol.ControlStatusDeleted || ctl2.ReshardStatus == protocol.ControlStatusPurged {
			// ok
		} else if errors.Is(err, store.ErrCASConflict) {
			jlog.DropReason = "bucket_mark_conflict"
			jlog.Result = "dropped"
			return *jlog
		} else {
			jlog.DropReason = "bucket_mark_unknown"
			jlog.Result = "dropped"
			return *jlog
		}
	} else {
		jlog.DropReason = w.dropReason("control_write", err)
		jlog.Result = "dropped"
		return *jlog
	}

	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

// acceptResponse reports whether resp answers req (WI7).
// Invariant: WI7: An empty JobID in a response is accepted only for OVERLOADED or SHUTTING_DOWN outcomes.
func acceptResponse(req tp.Request, resp tp.Response) bool {
	if resp.JobID == req.JobID {
		return true
	}
	return resp.JobID == "" && (resp.Outcome == tp.OutcomeOverloaded || resp.Outcome == tp.OutcomeShuttingDown)
}

func (w *Worker) discover(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	jlog *observability.JobLog,
) (tp.Response, bool) {
	// Invariant: ABI1: Job rejected by breaker does not read/write RADOS, call transitiond, or record breaker/holdoff.
	if w.breaker.IsOpen() {
		jlog.DropReason = "discover_breaker_open"
		jlog.Result = "dropped"
		if w.metrics != nil {
			w.metrics.IncBreakerRejected()
		}
		return tp.Response{}, false
	}

	req := tp.Request{
		JobID:            job.NewJobID(),
		Tenant:           j.Tenant,
		BucketInstanceID: j.BucketInstance,
		BucketName:       ctl.BucketName,
		Key:              []byte(j.Key),
	}

	if w.metrics != nil {
		w.metrics.IncDiscoverRpcCalls()
	}

	// Invariant: ABI2: Breaker records exactly one result for each transitiond RPC actually sent; records nothing for unsent RPCs.
	discCtx, cancel := context.WithTimeout(ctx, time.Duration(w.cfg.DiscoverRpcTimeoutMs)*time.Millisecond)
	resp, err := w.transitioner.Discover(discCtx, req)
	cancel()

	if err != nil {
		if w.breaker != nil {
			w.breaker.RecordFailure()
		}
		jlog.DropReason = "discover_rpc"
		jlog.Result = "dropped"
		jlog.DropDetail = truncateUTF8(err.Error(), 200)
		return resp, false
	}

	if !acceptResponse(req, resp) {
		if w.breaker != nil {
			w.breaker.RecordFailure()
		}
		jlog.DropReason = "discover_rpc"
		jlog.Result = "dropped"
		jlog.DropDetail = fmt.Sprintf("response_mismatch outcome=%s job_id_empty=%t", resp.Outcome, resp.JobID == "")
		return resp, false
	}

	if resp.Outcome == tp.OutcomeOverloaded || resp.Outcome == tp.OutcomeShuttingDown {
		if w.breaker != nil {
			w.breaker.RecordFailure()
		}
	} else {
		if w.breaker != nil {
			w.breaker.RecordSuccess()
		}
	}

	jlog.DiscoverOutcome = resp.Outcome.String()
	return resp, true
}

func (w *Worker) evaluate(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	oidState string,
	raw []byte,
	stPresent bool,
	st state.State,
	tot int64,
	today int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
	start time.Time,
	emit func(observability.JobLog),
	allowLane bool,
) observability.JobLog {
	resp, ok := w.discover(ctx, j, ctl, jlog)
	if !ok {
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}

	if resp.IsBucketNotFound() {
		return w.finish(j, w.markBucketDeleted(ctx, j, today, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}

	if resp.Outcome == tp.OutcomeNotFound {
		return w.finish(j, w.tombstone(ctx, j, oidState, raw, stPresent, st, tot, today, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}
	if resp.Outcome != tp.OutcomeDiscovered {
		jlog.DropReason = "discover_" + resp.Outcome.String()
		jlog.Result = "dropped"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}
	if (resp.SnapshotFlags & tp.SnapshotPresent) == 0 {
		jlog.DropReason = "discover_no_snapshot"
		jlog.Result = "dropped"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}

	return w.evaluateDiscovered(ctx, j, ctl, oidState, raw, stPresent, st, tot, today, resp, jlog, deleteKeyErr, start, emit, allowLane)
}

func (w *Worker) evaluateDiscovered(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	oidState string,
	raw []byte,
	stPresent bool,
	st state.State,
	tot int64,
	today int64,
	resp tp.Response,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
	start time.Time,
	emit func(observability.JobLog),
	allowLane bool,
) observability.JobLog {
	revived := stPresent && st.Deleted
	jlog.Revived = revived

	baseScore := 0.0
	baseLastEvalDay := int64(-1)
	baseLastCnt := int64(0)
	if stPresent {
		baseLastCnt = st.LastCnt
		if !st.Deleted {
			baseScore = st.Score
			baseLastEvalDay = st.LastEvalDay
		}
	}

	delta := tot - baseLastCnt
	if delta < 0 {
		delta = 0
	}
	jlog.Delta = &delta

	k := int64(1)
	if baseLastEvalDay >= 0 {
		k = today - baseLastEvalDay
		if k < 1 {
			k = 1
		}
	}
	jlog.K = &k

	S, err := ewma.Update(baseScore, delta, k, w.cfg.Policy.EWMAAlpha)
	if err != nil {
		jlog.DropReason = "score_invalid"
		jlog.Result = "dropped"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}
	// First evaluation without live state: decay from the schedule day, not from today.
	if baseLastEvalDay < 0 && j.Day >= 0 {
		if lag := today - 1 - j.Day; lag > 0 {
			S *= math.Pow(1.0-w.cfg.Policy.EWMAAlpha, float64(lag))
		}
	}
	jlog.ScoreAfter = &S

	dec, err := w.cfg.Policy.Decide(S, resp, j.Key, today)
	if err != nil {
		if errors.Is(err, policy.ErrScoreInvalid) {
			jlog.DropReason = "score_invalid"
		} else {
			jlog.DropReason = "overflow"
		}
		jlog.Result = "dropped"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}

	path := "recalc"
	if dec.Action == policy.ActionTransition {
		path = "transition"
	}
	jlog.Path = path
	jlog.BlockedReason = dec.BlockedReason
	nextEvalDay := dec.NextEvalDay
	want := dec.WantTier

	gen0 := uint64(0)
	if stPresent {
		gen0 = st.Generation
	}

	if path == "recalc" {
		jlog.NextEvalDay = &nextEvalDay
		newSt := state.State{
			Generation:  gen0 + 1,
			Score:       S,
			LastEvalDay: today,
			NextEvalDay: nextEvalDay,
			LastCnt:     tot,
			Deleted:     false,
			Pending:     nil,
		}
		newRaw, err := state.Encode(newSt)
		if err != nil {
			jlog.DropReason = "state_corrupt"
			jlog.Result = "dropped"
			return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
		}

		err = w.stateStore.CAS(ctx, oidState, j.Key, raw, newRaw)
		if err != nil {
			if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrObjectNotFound) {
				w.onConflict(ctx, j, oidState, jlog, deleteKeyErr)
				return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
			}
			if errors.Is(err, store.ErrUnknownOutcome) {
				applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, raw, newRaw)
				if outcomeErr != nil {
					jlog.DropReason = outcomeErr.Error()
					jlog.Result = "dropped"
					return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
				}
				if !applied {
					w.onConflict(ctx, j, oidState, jlog, deleteKeyErr)
					return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
				}
			} else {
				jlog.DropReason = w.dropReason("state_write", err)
				jlog.Result = "dropped"
				return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
			}
		}

		testhooks.Trigger(testhooks.PointAfterCasCommit)

		if w.pendingCache != nil {
			w.pendingCache.Delete(j.InflightKey())
		}

		jlog.GenAfter = &newSt.Generation
		if nextEvalDay >= 0 {
			schedOID := scheduleOID(nextEvalDay, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
				jlog.DropReason = w.dropReason("schedule_insert", err)
				jlog.Result = "dropped"
				return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
			}
		}

		w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
		jlog.Result = "committed"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}

	// path == "transition"
	targetClass := w.cfg.Policy.Tiers[want].StorageClass
	jlog.Target = targetClass

	claimBase := state.State{
		Generation:  gen0 + 1,
		Score:       S,
		LastEvalDay: today,
		NextEvalDay: -1,
		LastCnt:     tot,
		Deleted:     false,
		Pending: &state.Pending{
			Target: targetClass,
		},
	}
	task := &transitionTask{
		w:            w,
		j:            j,
		ctl:          ctl,
		oidState:     oidState,
		prevRaw:      raw,
		claimBase:    claimBase,
		mtimeNs:      resp.MtimeNs,
		score:        S,
		want:         want,
		tot:          tot,
		today:        today,
		hintToday:    false,
		jlog:         *jlog,
		deleteKeyErr: *deleteKeyErr,
		start:        start,
		submitted:    time.Now(),
		emit:         emit,
	}

	if allowLane && w.lane != nil {
		err := w.lane.Submit(ctx, task)
		if err != nil {
			task.jlog.DropReason = "transition_lane_canceled"
			task.jlog.Result = "dropped"
			return w.finish(task.j, task.jlog, task.start, task.deleteKeyErr, nil, emit)
		}
		return *jlog
	}
	return w.execTask(ctx, task, w.rng, nil)
}

func (w *Worker) transitionWithRetry(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	p *state.Pending,
	mtimeNs uint64,
	rng *rand.Rand,
) tp.Outcome {
	// Invariant: a retry starts only if backoff plus one full RPC timeout still ends before lease_until (PLAN_v1 §11.8).
	deadlineMs := uint64(0)
	if p.LeaseUntilUnixMs > uint64(w.cfg.TransitionRpcTimeoutMs) {
		deadlineMs = p.LeaseUntilUnixMs - uint64(w.cfg.TransitionRpcTimeoutMs)
	}
	req := tp.Request{
		JobID:              p.JobID,
		Tenant:             j.Tenant,
		BucketInstanceID:   j.BucketInstance,
		BucketName:         ctl.BucketName,
		Key:                []byte(j.Key),
		TargetStorageClass: p.Target,
		ExpectedMtimeNs:    &mtimeNs,
	}

	for attempt := 1; attempt <= w.cfg.TransitionMaxAttempts; attempt++ {
		tCtx, cancel := context.WithTimeout(ctx, time.Duration(w.cfg.TransitionRpcTimeoutMs)*time.Millisecond)
		resp, err := w.transitioner.Transition(tCtx, req)
		cancel()

		// Invariant: ABI2: Breaker records exactly one result for each transitiond RPC actually sent; records nothing for unsent RPCs.
		if err != nil || !acceptResponse(req, resp) || resp.Outcome == tp.OutcomeOverloaded || resp.Outcome == tp.OutcomeShuttingDown {
			if w.breaker != nil {
				w.breaker.RecordFailure()
			}
		} else {
			if w.breaker != nil {
				w.breaker.RecordSuccess()
			}
		}

		var out tp.Outcome
		if err != nil || !acceptResponse(req, resp) {
			out = tp.OutcomeUnknown
		} else {
			out = resp.Outcome
		}

		if w.metrics != nil {
			w.metrics.IncOutcome(out.String())
		}

		if (out == tp.OutcomeBusy || out == tp.OutcomeOverloaded || out == tp.OutcomeRetryable || out == tp.OutcomeShuttingDown) &&
			attempt < w.cfg.TransitionMaxAttempts {
			nowMs := uint64(w.clk.Now().UnixMilli())
			backoffMs := w.backoff(attempt, rng)
			if nowMs+uint64(backoffMs) < deadlineMs {
				timer := time.NewTimer(time.Duration(backoffMs) * time.Millisecond)
				select {
				case <-timer.C:
					continue
				case <-ctx.Done():
					timer.Stop()
					return out
				}
			}
		}
		return out
	}
	return tp.OutcomeUnknown
}

func (w *Worker) backoff(attempt int, rng *rand.Rand) int64 {
	base := int64(w.cfg.RetryBaseMs)
	shift := attempt - 1
	if shift > 30 {
		shift = 30
	}
	mult := int64(1) << shift
	val := base * mult
	if val > int64(w.cfg.RetryMaxMs) || val < 0 {
		val = int64(w.cfg.RetryMaxMs)
	}
	// Jitter: (0.5 + rand[0, 0.5))
	jitter := 0.5 + rng.Float64()*0.5
	res := int64(float64(val) * jitter)
	if res < 1 {
		res = 1
	}
	return res
}

func (w *Worker) commit(
	ctx context.Context,
	j job.Job,
	oidState string,
	out tp.Outcome,
	prevRaw []byte,
	prev state.State,
	S float64,
	want int,
	tot int64,
	today int64,
	hintToday bool,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.TransitionOutcome = out.String()

	var next int64
	var err error
	switch out {
	case tp.OutcomeCompleted, tp.OutcomeAlreadyInTarget:
		n, err := w.cfg.Policy.NextEvalDay(S, want, today)
		if err != nil {
			jlog.DropReason = "overflow"
			jlog.Result = "dropped"
			return *jlog
		}
		next = n
	case tp.OutcomeStale:
		next, err = policy.AddDays(today, w.cfg.Policy.DeferDays)
		if err != nil {
			jlog.DropReason = "overflow"
			jlog.Result = "dropped"
			return *jlog
		}
	case tp.OutcomeUnsupported, tp.OutcomeInvalidRequest, tp.OutcomeInternalError:
		next, err = policy.AddDays(today, w.cfg.Policy.DeferDays)
		if err != nil {
			jlog.DropReason = "overflow"
			jlog.Result = "dropped"
			return *jlog
		}
	case tp.OutcomeNotFound:
		return w.tombstone(ctx, j, oidState, prevRaw, true, prev, tot, today, jlog, deleteKeyErr)
	case tp.OutcomeOverloaded, tp.OutcomeShuttingDown, tp.OutcomeRetryable:
		// Invariant: WI6: When the final attempt returns a definite reply (OVERLOADED, SHUTTING_DOWN, or RETRYABLE),
		// the daemon has finished that request and no other attempt of the claim is running, so the lease can safely
		// be shortened to transition_requeue_delay_ms. A lease is never extended. UNKNOWN ends the retry loop immediately
		// without shortening because the request may still be running; BUSY is a transition for another claim, so PENDING
		// and its lease remain unchanged.
		nowMs := uint64(w.clk.Now().UnixMilli())
		newLease := nowMs + uint64(w.cfg.TransitionRequeueDelayMs)
		if prev.Pending == nil || newLease >= prev.Pending.LeaseUntilUnixMs {
			if w.pendingCache != nil && prev.Pending != nil {
				w.pendingCache.Put(j.InflightKey(), prev.Pending.LeaseUntilUnixMs, nowMs)
			}
			jlog.Result = "deferred"
			return *jlog
		}
		nextState := prev
		nextState.Generation = prev.Generation + 1
		nextState.Pending = &state.Pending{
			LeaseUntilUnixMs: newLease,
			Target:           prev.Pending.Target,
			JobID:            prev.Pending.JobID,
		}
		nextRaw, err := state.Encode(nextState)
		if err != nil {
			jlog.DropReason = "state_corrupt"
			jlog.Result = "dropped"
			return *jlog
		}
		err = w.stateStore.CAS(ctx, oidState, j.Key, prevRaw, nextRaw)
		if err != nil {
			if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrObjectNotFound) {
				if w.pendingCache != nil {
					w.pendingCache.Delete(j.InflightKey())
				}
				jlog.Result = "conflict"
				return *jlog
			}
			if errors.Is(err, store.ErrUnknownOutcome) {
				applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, prevRaw, nextRaw)
				if outcomeErr != nil {
					jlog.DropReason = outcomeErr.Error()
					jlog.Result = "dropped"
					return *jlog
				}
				if !applied {
					if w.pendingCache != nil {
						w.pendingCache.Delete(j.InflightKey())
					}
					jlog.Result = "conflict"
					return *jlog
				}
			} else {
				jlog.DropReason = w.dropReason("state_write", err)
				jlog.Result = "dropped"
				return *jlog
			}
		}
		jlog.Result = "deferred"
		jlog.LeaseRequeued = true
		jlog.GenAfter = &nextState.Generation
		if w.metrics != nil {
			w.metrics.IncTransitionRequeued()
		}
		if w.pendingCache != nil {
			w.pendingCache.Put(j.InflightKey(), newLease, nowMs)
		}
		return *jlog
	case tp.OutcomeBusy, tp.OutcomeUnknown:
		// Do not execute CAS2; retain PENDING and entry
		if w.pendingCache != nil && prev.Pending != nil {
			nowMs := uint64(w.clk.Now().UnixMilli())
			w.pendingCache.Put(j.InflightKey(), prev.Pending.LeaseUntilUnixMs, nowMs)
		}
		jlog.Result = "deferred"
		return *jlog
	default:
		if w.pendingCache != nil && prev.Pending != nil {
			nowMs := uint64(w.clk.Now().UnixMilli())
			w.pendingCache.Put(j.InflightKey(), prev.Pending.LeaseUntilUnixMs, nowMs)
		}
		jlog.Result = "deferred"
		return *jlog
	}

	new2 := prev
	new2.Generation = prev.Generation + 1
	new2.Pending = nil
	new2.NextEvalDay = next
	new2Raw, err := state.Encode(new2)
	if err != nil {
		jlog.DropReason = "state_corrupt"
		jlog.Result = "dropped"
		return *jlog
	}

	err = w.stateStore.CAS(ctx, oidState, j.Key, prevRaw, new2Raw)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrObjectNotFound) {
			jlog.Result = "conflict"
			return *jlog
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, prevRaw, new2Raw)
			if outcomeErr != nil {
				jlog.DropReason = outcomeErr.Error()
				jlog.Result = "dropped"
				return *jlog
			}
			if !applied {
				jlog.Result = "conflict"
				return *jlog
			}
		} else {
			jlog.DropReason = w.dropReason("state_write", err)
			jlog.Result = "dropped"
			return *jlog
		}
	}

	if w.pendingCache != nil {
		w.pendingCache.Delete(j.InflightKey())
	}

	jlog.GenAfter = &new2.Generation
	jlog.NextEvalDay = &next
	if next >= 0 {
		schedOID := scheduleOID(next, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
			jlog.DropReason = w.dropReason("schedule_insert", err)
			jlog.Result = "dropped"
			return *jlog
		}
	}

	if hintToday {
		todayOID := scheduleOID(today, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, todayOID, j.Key); err != nil {
			jlog.DropReason = w.dropReason("schedule_insert", err)
			jlog.Result = "dropped"
			return *jlog
		}
		jlog.HintMoved = true
	}

	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) resume(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	oidState string,
	raw []byte,
	st state.State,
	tot int64,
	today int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
	start time.Time,
	emit func(observability.JobLog),
	allowLane bool,
) observability.JobLog {
	jlog.Path = "resume"
	p := st.Pending
	jlog.Target = p.Target

	resp, ok := w.discover(ctx, j, ctl, jlog)
	if !ok {
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}

	if resp.IsBucketNotFound() {
		return w.finish(j, w.markBucketDeleted(ctx, j, today, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}

	if resp.Outcome == tp.OutcomeNotFound {
		return w.finish(j, w.tombstone(ctx, j, oidState, raw, true, st, tot, today, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}
	if resp.Outcome != tp.OutcomeDiscovered {
		jlog.DropReason = "discover_" + resp.Outcome.String()
		jlog.Result = "dropped"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}
	if (resp.SnapshotFlags & tp.SnapshotPresent) == 0 {
		jlog.DropReason = "discover_no_snapshot"
		jlog.Result = "dropped"
		return w.finish(j, *jlog, start, *deleteKeyErr, nil, emit)
	}

	cur := w.cfg.Policy.TierOf(resp.StorageClass)
	want := w.cfg.Policy.TierOf(p.Target)
	hintToday := tot > st.LastCnt

	if want == -1 {
		// Target class no longer exists in policy
		out := tp.OutcomeInvalidRequest
		return w.finish(j, w.commit(ctx, j, oidState, out, raw, st, st.Score, want, tot, today, hintToday, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}

	if cur == want {
		out := tp.OutcomeAlreadyInTarget
		return w.finish(j, w.commit(ctx, j, oidState, out, raw, st, st.Score, want, tot, today, hintToday, jlog, deleteKeyErr), start, *deleteKeyErr, nil, emit)
	}

	// Class still differs: re-lease and retry transition
	claimBase := st
	claimBase.Generation = st.Generation + 1
	claimBase.Pending = &state.Pending{
		Target: p.Target,
	}
	task := &transitionTask{
		w:            w,
		j:            j,
		ctl:          ctl,
		oidState:     oidState,
		prevRaw:      raw,
		claimBase:    claimBase,
		mtimeNs:      resp.MtimeNs,
		score:        st.Score,
		want:         want,
		tot:          tot,
		today:        today,
		hintToday:    hintToday,
		jlog:         *jlog,
		deleteKeyErr: *deleteKeyErr,
		start:        start,
		submitted:    time.Now(),
		emit:         emit,
	}

	if allowLane && w.lane != nil {
		err := w.lane.Submit(ctx, task)
		if err != nil {
			task.jlog.DropReason = "transition_lane_canceled"
			task.jlog.Result = "dropped"
			return w.finish(task.j, task.jlog, task.start, task.deleteKeyErr, nil, emit)
		}
		return *jlog
	}
	return w.execTask(ctx, task, w.rng, nil)
}

func (w *Worker) tombstone(
	ctx context.Context,
	j job.Job,
	oidState string,
	curRaw []byte,
	stPresent bool,
	st state.State,
	tot int64,
	today int64,
	jlog *observability.JobLog,
	deleteKeyErr *bool,
) observability.JobLog {
	jlog.Path = "tombstone"

	gcDay, err := gc.Day(today, j.InflightKey(), int64(w.cfg.GCAfterDays), int64(w.cfg.GCSpreadDays))
	if err != nil {
		jlog.DropReason = "overflow"
		jlog.Result = "dropped"
		return *jlog
	}

	if stPresent && st.Deleted && st.LastCnt == tot {
		return w.gcWait(ctx, j, st.NextEvalDay, jlog, deleteKeyErr)
	}

	gen0 := uint64(0)
	if stPresent {
		gen0 = st.Generation
	}

	scoreZero := 0.0
	jlog.ScoreAfter = &scoreZero

	newSt := state.State{
		Generation:  gen0 + 1,
		Deleted:     true,
		Score:       0,
		LastEvalDay: today,
		NextEvalDay: gcDay,
		LastCnt:     tot,
		Pending:     nil,
	}
	newRaw, err := state.Encode(newSt)
	if err != nil {
		jlog.DropReason = "state_corrupt"
		jlog.Result = "dropped"
		return *jlog
	}

	// Invariant: I10: a tombstone always has next_eval_day > last_eval_day (its GC due day).
	err = w.stateStore.CAS(ctx, oidState, j.Key, curRaw, newRaw)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) || errors.Is(err, store.ErrObjectNotFound) {
			w.onConflict(ctx, j, oidState, jlog, deleteKeyErr)
			return *jlog
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, curRaw, newRaw)
			if outcomeErr != nil {
				jlog.DropReason = outcomeErr.Error()
				jlog.Result = "dropped"
				return *jlog
			}
			if !applied {
				w.onConflict(ctx, j, oidState, jlog, deleteKeyErr)
				return *jlog
			}
		} else {
			jlog.DropReason = w.dropReason("state_write", err)
			jlog.Result = "dropped"
			return *jlog
		}
	}

	if w.pendingCache != nil {
		w.pendingCache.Delete(j.InflightKey())
	}

	jlog.GenAfter = &newSt.Generation
	jlog.NextEvalDay = &gcDay
	schedOID := scheduleOID(gcDay, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
		jlog.DropReason = w.dropReason("schedule_insert", err)
		jlog.Result = "dropped"
		return *jlog
	}

	// Invariant: I6: the current entry is deleted only after the next entry was inserted successfully.
	w.deleteEntryIfClosed(ctx, j, jlog, deleteKeyErr)
	jlog.Result = "committed"
	return *jlog
}

func (w *Worker) resolveUnknownCAS(
	ctx context.Context,
	oidState, key string,
	oldBytes, newBytes []byte,
) (applied bool, dropErr error) {
	readback, err := w.stateStore.Read(ctx, oidState, key)
	if err != nil {
		reason := w.dropReason("cas_unknown", err)
		return false, errors.New(reason)
	}
	if bytes.Equal(readback, newBytes) {
		return true, nil
	}
	if bytes.Equal(readback, oldBytes) || (len(oldBytes) == 0 && readback == nil) {
		return false, errors.New("cas_unknown_not_applied")
	}
	// State changed to something else -> conflict
	return false, nil
}
