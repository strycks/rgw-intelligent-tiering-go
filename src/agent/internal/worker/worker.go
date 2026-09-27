// Purpose: Tiering agent Worker execution engine (evaluation, transitions, CAS, and retry).
// Spec reference: PLAN_v1.md §11, §8.4, §15.1.
// Key Invariant: All state mutations execute via CAS; transitions are fenced with leased PENDING state.
// Boundary: Consumes jobs from JobQueue or direct eval; interacts with stores and Transitioner.

package worker

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/ewma"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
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
	rng          *rand.Rand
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
		rng:          rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)*1000)),
	}
}

func scheduleOID(day int64, tenant, bucketInstance string, shardVersion, shard uint64) string {
	oid, _ := protocol.ScheduleOID(day, tenant, bucketInstance, shardVersion, shard)
	return oid
}

func (w *Worker) Process(ctx context.Context, j job.Job) observability.JobLog {
	start := time.Now()
	if w.inflight != nil {
		defer w.inflight.Remove(j.InflightKey())
	}

	keyHex := observability.KeyToHex(j.Key)
	now := w.clk.Now()
	nowSec := now.Unix()
	nowMs := uint64(now.UnixMilli())

	today, err := protocol.DayIndex(nowSec, w.ds)
	if err != nil {
		today = 0
	}

	jlog := observability.JobLog{
		Ts:                now.UTC().Format(time.RFC3339Nano),
		Event:             "job",
		Tenant:            j.Tenant,
		BucketInstance:    j.BucketInstance,
		ShardVersion:      j.ShardVersion,
		Shard:             j.Shard,
		KeyHex:            keyHex,
		Day:               j.Day,
		Today:             today,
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

	defer func() {
		jlog.DurationMs = time.Since(start).Milliseconds()
		if w.metrics != nil {
			w.metrics.IncJobsDone()
			w.metrics.IncPath(jlog.Path)
			w.metrics.IncResult(jlog.Result)
		}
	}()

	// 1. Bucket Control & shard validation
	ctl, err := w.ctlCache.Get(ctx, j.Tenant, j.BucketInstance)
	if err != nil {
		if errors.Is(err, store.ErrObjectNotFound) {
			jlog.DropReason = "control_missing"
		} else {
			jlog.DropReason = "control_error"
		}
		return jlog
	}

	if ctl.ReshardStatus != "ACTIVE" {
		jlog.DropReason = "control_resharding"
		return jlog
	}
	if j.ShardVersion != ctl.ShardVersion {
		jlog.DropReason = "stale_shard_version"
		return jlog
	}
	if j.Shard >= ctl.NumShards {
		jlog.DropReason = "bad_shard"
		return jlog
	}
	expectedShard := uint64(protocol.ObjectShardID(protocol.DJB32([]byte(j.Key)), ctl.NumShards))
	if expectedShard != j.Shard {
		jlog.DropReason = "shard_mismatch"
		return jlog
	}

	// 2. Read state
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	raw, err := w.stateStore.Read(ctx, oidState, j.Key)
	if err != nil {
		jlog.DropReason = "state_read"
		return jlog
	}

	var st state.State
	stPresent := false
	if raw != nil {
		st, err = state.Decode(raw)
		if err != nil {
			jlog.DropReason = "state_corrupt"
			return jlog
		}
		stPresent = true
		jlog.GenBefore = &st.Generation
		jlog.ScoreBefore = &st.Score
	}

	// 3. Counter aggregation
	tot, err := w.aggregateCounter(ctx, j)
	if err != nil {
		jlog.DropReason = "counter"
		return jlog
	}

	// 4. Time checks
	if err != nil || (stPresent && today < st.LastEvalDay) {
		jlog.DropReason = "clock_regression"
		return jlog
	}

	// 5. Branch selection
	if stPresent && st.Pending != nil && nowMs < st.Pending.LeaseUntilUnixMs {
		jlog.Path = "defer_pending"
		jlog.Result = "deferred"
		return jlog
	}

	if stPresent && st.Pending != nil && nowMs >= st.Pending.LeaseUntilUnixMs {
		return w.resume(ctx, j, ctl, oidState, raw, st, tot, today, nowMs, &jlog)
	}

	if stPresent && !st.Deleted && today == st.LastEvalDay {
		return w.k0(ctx, j, oidState, raw, st, tot, today, nowSec, &jlog)
	}

	return w.evaluate(ctx, j, ctl, oidState, raw, stPresent, st, tot, today, nowMs, nowSec, &jlog)
}

func (w *Worker) aggregateCounter(ctx context.Context, j job.Job) (int64, error) {
	var tot int64
	for _, ingressID := range w.ingressIDs {
		oidCnt := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, ingressID, j.Shard)
		v, present, err := w.counterStore.Read(ctx, oidCnt, j.Key)
		if err != nil {
			return 0, err
		}
		if !present {
			v = 0
		}
		newTot := tot + v
		if (v > 0 && newTot < tot) || (v < 0 && newTot > tot) {
			return 0, store.ErrCounterOverflow
		}
		tot = newTot
	}
	return tot, nil
}

func (w *Worker) deleteEntryIfClosed(ctx context.Context, j job.Job, nowSec int64, jlog *observability.JobLog) {
	if j.Day < 0 {
		return // Subcommand eval: do not delete
	}
	graceSec := int64(w.cfg.CloseGraceMs / 1000)
	if nowSec-graceSec < 0 {
		return
	}
	closedDay, err := protocol.DayIndex(nowSec-graceSec, w.ds)
	if err != nil {
		return
	}
	closedDay -= 1

	if j.Day > closedDay {
		return // Open day: do not delete
	}

	schedOID := scheduleOID(j.Day, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	err = w.schedStore.DeleteKey(ctx, schedOID, j.Key)
	if err != nil {
		if w.metrics != nil {
			w.metrics.IncEntryDeleteError()
		}
	} else {
		jlog.EntryDeleted = true
	}
}

func (w *Worker) onConflict(ctx context.Context, j job.Job, oidState string, nowSec int64, jlog *observability.JobLog) {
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
			_ = w.schedStore.Insert(ctx, schedOID, j.Key)
		}
		w.deleteEntryIfClosed(ctx, j, nowSec, jlog)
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
	nowSec int64,
	jlog *observability.JobLog,
) observability.JobLog {
	jlog.Path = "k0"

	if st.NextEvalDay >= 0 {
		schedOID := scheduleOID(st.NextEvalDay, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
			jlog.DropReason = "schedule_insert"
			jlog.Result = "dropped"
			return *jlog
		}
	}

	if tot > st.LastCnt {
		todayOID := scheduleOID(today, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, todayOID, j.Key); err != nil {
			jlog.DropReason = "schedule_insert"
			jlog.Result = "dropped"
			return *jlog
		}
		jlog.HintMoved = true
	}

	w.deleteEntryIfClosed(ctx, j, nowSec, jlog)
	jlog.Result = "committed"
	return *jlog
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
	nowMs uint64,
	nowSec int64,
	jlog *observability.JobLog,
) observability.JobLog {
	// DISCOVER call
	req := tp.Request{
		JobID:            job.NewJobID(),
		Tenant:           j.Tenant,
		BucketInstanceID: j.BucketInstance,
		BucketName:       ctl.BucketName,
		Key:              []byte(j.Key),
	}

	discCtx, cancel := context.WithTimeout(ctx, time.Duration(w.cfg.DiscoverRpcTimeoutMs)*time.Millisecond)
	resp, err := w.transitioner.Discover(discCtx, req)
	cancel()

	if err != nil || resp.JobID != req.JobID {
		jlog.DropReason = "discover_rpc"
		jlog.Result = "dropped"
		return *jlog
	}

	jlog.DiscoverOutcome = resp.Outcome.String()

	if resp.Outcome == tp.OutcomeNotFound {
		return w.tombstone(ctx, j, oidState, raw, stPresent, st, tot, today, nowSec, jlog)
	}
	if resp.Outcome != tp.OutcomeDiscovered {
		jlog.DropReason = "discover_" + resp.Outcome.String()
		jlog.Result = "dropped"
		return *jlog
	}
	if (resp.SnapshotFlags & tp.SnapshotPresent) == 0 {
		jlog.DropReason = "discover_no_snapshot"
		jlog.Result = "dropped"
		return *jlog
	}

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
		return *jlog
	}
	jlog.ScoreAfter = &S

	dec, err := w.cfg.Policy.Decide(S, resp, j.Key, today)
	if err != nil {
		jlog.DropReason = "overflow"
		jlog.Result = "dropped"
		return *jlog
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
			return *jlog
		}

		err = w.stateStore.CAS(ctx, oidState, j.Key, raw, newRaw)
		if err != nil {
			if errors.Is(err, store.ErrCASConflict) {
				w.onConflict(ctx, j, oidState, nowSec, jlog)
				return *jlog
			}
			if errors.Is(err, store.ErrUnknownOutcome) {
				applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, raw, newRaw)
				if outcomeErr != nil {
					jlog.DropReason = outcomeErr.Error()
					jlog.Result = "dropped"
					return *jlog
				}
				if !applied {
					w.onConflict(ctx, j, oidState, nowSec, jlog)
					return *jlog
				}
			} else {
				jlog.DropReason = "state_write"
				jlog.Result = "dropped"
				return *jlog
			}
		}

		testhooks.Trigger(testhooks.PointAfterCasCommit)

		jlog.GenAfter = &newSt.Generation
		if nextEvalDay >= 0 {
			schedOID := scheduleOID(nextEvalDay, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
				jlog.DropReason = "schedule_insert"
				jlog.Result = "dropped"
				return *jlog
			}
		}

		w.deleteEntryIfClosed(ctx, j, nowSec, jlog)
		jlog.Result = "committed"
		return *jlog
	}

	// path == "transition"
	targetClass := w.cfg.Policy.Tiers[want].StorageClass
	jlog.Target = targetClass
	jid := job.NewJobID()

	new1 := state.State{
		Generation:  gen0 + 1,
		Score:       S,
		LastEvalDay: today,
		NextEvalDay: -1,
		LastCnt:     tot,
		Deleted:     false,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs + uint64(w.cfg.LeaseMs),
			Target:           targetClass,
			JobID:            jid,
		},
	}
	new1Raw, err := state.Encode(new1)
	if err != nil {
		jlog.DropReason = "state_corrupt"
		jlog.Result = "dropped"
		return *jlog
	}

	err = w.stateStore.CAS(ctx, oidState, j.Key, raw, new1Raw)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) {
			w.onConflict(ctx, j, oidState, nowSec, jlog)
			return *jlog
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, raw, new1Raw)
			if outcomeErr != nil {
				jlog.DropReason = outcomeErr.Error()
				jlog.Result = "dropped"
				return *jlog
			}
			if !applied {
				w.onConflict(ctx, j, oidState, nowSec, jlog)
				return *jlog
			}
		} else {
			jlog.DropReason = "state_write"
			jlog.Result = "dropped"
			return *jlog
		}
	}

	testhooks.Trigger(testhooks.PointAfterCas1)

	out := w.transitionWithRetry(ctx, j, ctl, new1.Pending, resp.MtimeNs)
	return w.commit(ctx, j, oidState, out, new1Raw, new1, S, want, tot, today, nowSec, jlog)
}

func (w *Worker) transitionWithRetry(
	ctx context.Context,
	j job.Job,
	ctl *protocol.BucketControl,
	p *state.Pending,
	mtimeNs uint64,
) tp.Outcome {
	deadlineMs := p.LeaseUntilUnixMs - uint64(w.cfg.TransitionRpcTimeoutMs)

	for attempt := 1; attempt <= w.cfg.TransitionMaxAttempts; attempt++ {
		req := tp.Request{
			JobID:              p.JobID,
			Tenant:             j.Tenant,
			BucketInstanceID:   j.BucketInstance,
			BucketName:         ctl.BucketName,
			Key:                []byte(j.Key),
			TargetStorageClass: p.Target,
			ExpectedMtimeNs:    &mtimeNs,
		}

		rpcCtx, cancel := context.WithTimeout(ctx, time.Duration(w.cfg.TransitionRpcTimeoutMs)*time.Millisecond)
		resp, err := w.transitioner.Transition(rpcCtx, req)
		cancel()

		var out tp.Outcome
		if err != nil || resp.JobID != req.JobID {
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
			backoffMs := w.backoff(attempt)
			if nowMs+uint64(backoffMs) < deadlineMs {
				time.Sleep(time.Duration(backoffMs) * time.Millisecond)
				continue
			}
		}
		return out
	}
	return tp.OutcomeUnknown
}

func (w *Worker) backoff(attempt int) int64 {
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
	jitter := 0.5 + w.rng.Float64()*0.5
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
	nowSec int64,
	jlog *observability.JobLog,
) observability.JobLog {
	jlog.TransitionOutcome = out.String()

	var next int64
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
		next = today + w.cfg.Policy.DeferDays
	case tp.OutcomeUnsupported, tp.OutcomeInvalidRequest, tp.OutcomeInternalError:
		next = today + w.cfg.Policy.DeferDays
	case tp.OutcomeNotFound:
		return w.tombstone(ctx, j, oidState, prevRaw, true, prev, tot, today, nowSec, jlog)
	case tp.OutcomeBusy, tp.OutcomeOverloaded, tp.OutcomeRetryable, tp.OutcomeShuttingDown, tp.OutcomeUnknown:
		// Do not execute CAS2; retain PENDING and entry
		jlog.Result = "deferred"
		return *jlog
	default:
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
		if errors.Is(err, store.ErrCASConflict) {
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
			jlog.DropReason = "state_write"
			jlog.Result = "dropped"
			return *jlog
		}
	}

	jlog.GenAfter = &new2.Generation
	jlog.NextEvalDay = &next
	if next >= 0 {
		schedOID := scheduleOID(next, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := w.schedStore.Insert(ctx, schedOID, j.Key); err != nil {
			jlog.DropReason = "schedule_insert"
			jlog.Result = "dropped"
			return *jlog
		}
	}

	w.deleteEntryIfClosed(ctx, j, nowSec, jlog)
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
	nowMs uint64,
	jlog *observability.JobLog,
) observability.JobLog {
	jlog.Path = "resume"
	p := st.Pending
	jlog.Target = p.Target

	req := tp.Request{
		JobID:            job.NewJobID(),
		Tenant:           j.Tenant,
		BucketInstanceID: j.BucketInstance,
		BucketName:       ctl.BucketName,
		Key:              []byte(j.Key),
	}

	discCtx, cancel := context.WithTimeout(ctx, time.Duration(w.cfg.DiscoverRpcTimeoutMs)*time.Millisecond)
	resp, err := w.transitioner.Discover(discCtx, req)
	cancel()

	nowSec := int64(nowMs / 1000)

	if err != nil || resp.JobID != req.JobID {
		jlog.DropReason = "discover_rpc"
		jlog.Result = "dropped"
		return *jlog
	}

	jlog.DiscoverOutcome = resp.Outcome.String()

	if resp.Outcome == tp.OutcomeNotFound {
		return w.tombstone(ctx, j, oidState, raw, true, st, tot, today, nowSec, jlog)
	}
	if resp.Outcome != tp.OutcomeDiscovered {
		jlog.DropReason = "discover_" + resp.Outcome.String()
		jlog.Result = "dropped"
		return *jlog
	}
	if (resp.SnapshotFlags & tp.SnapshotPresent) == 0 {
		jlog.DropReason = "discover_no_snapshot"
		jlog.Result = "dropped"
		return *jlog
	}

	cur := w.cfg.Policy.TierOf(resp.StorageClass)
	want := w.cfg.Policy.TierOf(p.Target)

	if want == -1 {
		// Target class no longer exists in policy
		out := tp.OutcomeInvalidRequest
		return w.commit(ctx, j, oidState, out, raw, st, st.Score, want, tot, today, nowSec, jlog)
	}

	if cur == want {
		out := tp.OutcomeAlreadyInTarget
		res := w.commit(ctx, j, oidState, out, raw, st, st.Score, want, tot, today, nowSec, jlog)
		if res.Result == "committed" && tot > st.LastCnt {
			todayOID := scheduleOID(today, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			_ = w.schedStore.Insert(ctx, todayOID, j.Key)
			res.HintMoved = true
		}
		return res
	}

	// Class still differs: re-lease and retry transition
	st1 := st
	st1.Generation = st.Generation + 1
	st1.Pending = &state.Pending{
		LeaseUntilUnixMs: nowMs + uint64(w.cfg.LeaseMs),
		Target:           p.Target,
		JobID:            job.NewJobID(),
	}
	st1Raw, err := state.Encode(st1)
	if err != nil {
		jlog.DropReason = "state_corrupt"
		jlog.Result = "dropped"
		return *jlog
	}

	err = w.stateStore.CAS(ctx, oidState, j.Key, raw, st1Raw)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) {
			w.onConflict(ctx, j, oidState, nowSec, jlog)
			return *jlog
		}
		if errors.Is(err, store.ErrUnknownOutcome) {
			applied, outcomeErr := w.resolveUnknownCAS(ctx, oidState, j.Key, raw, st1Raw)
			if outcomeErr != nil {
				jlog.DropReason = outcomeErr.Error()
				jlog.Result = "dropped"
				return *jlog
			}
			if !applied {
				w.onConflict(ctx, j, oidState, nowSec, jlog)
				return *jlog
			}
		} else {
			jlog.DropReason = "state_write"
			jlog.Result = "dropped"
			return *jlog
		}
	}

	testhooks.Trigger(testhooks.PointAfterCas1)

	out := w.transitionWithRetry(ctx, j, ctl, st1.Pending, resp.MtimeNs)
	res := w.commit(ctx, j, oidState, out, st1Raw, st1, st.Score, want, tot, today, nowSec, jlog)
	if res.Result == "committed" && tot > st.LastCnt {
		todayOID := scheduleOID(today, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = w.schedStore.Insert(ctx, todayOID, j.Key)
		res.HintMoved = true
	}
	return res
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
	nowSec int64,
	jlog *observability.JobLog,
) observability.JobLog {
	jlog.Path = "tombstone"

	if stPresent && st.Deleted && st.LastCnt == tot {
		w.deleteEntryIfClosed(ctx, j, nowSec, jlog)
		jlog.Result = "committed"
		return *jlog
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
		NextEvalDay: -1,
		LastCnt:     tot,
		Pending:     nil,
	}
	newRaw, err := state.Encode(newSt)
	if err != nil {
		jlog.DropReason = "state_corrupt"
		jlog.Result = "dropped"
		return *jlog
	}

	err = w.stateStore.CAS(ctx, oidState, j.Key, curRaw, newRaw)
	if err != nil {
		if errors.Is(err, store.ErrCASConflict) {
			w.onConflict(ctx, j, oidState, nowSec, jlog)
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
				w.onConflict(ctx, j, oidState, nowSec, jlog)
				return *jlog
			}
		} else {
			jlog.DropReason = "state_write"
			jlog.Result = "dropped"
			return *jlog
		}
	}

	jlog.GenAfter = &newSt.Generation
	w.deleteEntryIfClosed(ctx, j, nowSec, jlog)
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
		return false, errors.New("cas_unknown")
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
