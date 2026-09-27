// Purpose: Comprehensive unit tests for Worker execution logic covering U-WK-01 through U-WK-30.
// Spec reference: PLAN_v1.md §21.2.
// Key Invariant: Verifies path, result, state mutation, schedule entries, and metrics across all scenarios.
// Boundary: Unit tests using fake store, fake transitioner, and fake clock.

package worker

import (
	"context"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

type testEnv struct {
	cfg          *config.ResolvedConfig
	ds           int64
	clk          *clock.FakeClock
	stateStore   *store.FakeStateStore
	counterStore *store.FakeCounterStore
	schedStore   *store.FakeScheduleStore
	ctlStore     *store.FakeControlStore
	ctlCache     *controlcache.Cache
	trans        *transition.FakeTransitioner
	metrics      *observability.Metrics
	worker       *Worker
}

func newTestEnv(nowSec int64) *testEnv {
	ds := int64(60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:           10000,
		LeaseMs:                3600000,
		DiscoverRpcTimeoutMs:   10000,
		TransitionRpcTimeoutMs: 1800000,
		TransitionMaxAttempts:  3,
		RetryBaseMs:            1,
		RetryMaxMs:             5,
		Policy: policy.Policy{
			EWMAAlpha: 0.5,
			Tiers: []policy.Tier{
				{StorageClass: "STANDARD", AlsoMatches: []string{}, MinScore: 1.0},
				{StorageClass: "COLD", AlsoMatches: []string{}, MinScore: 0.25},
				{StorageClass: "GLACIER", AlsoMatches: []string{}, MinScore: 0.0},
			},
			MinObjectSizeBytes: 0,
			DeferDays:          1,
			MaxEvalHorizonDays: 3650,
		},
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()
	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "mybucket",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	})
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()

	w := NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, nil, nil)

	return &testEnv{
		cfg:          cfg,
		ds:           ds,
		clk:          clk,
		stateStore:   stateStore,
		counterStore: counterStore,
		schedStore:   schedStore,
		ctlStore:     ctlStore,
		ctlCache:     ctlCache,
		trans:        trans,
		metrics:      metrics,
		worker:       w,
	}
}

func defaultJob(day int64) job.Job {
	return job.Job{
		Day:            day,
		Tenant:         "",
		BucketInstance: "b1",
		ShardVersion:   0,
		Shard:          0,
		Key:            "k1",
	}
}

// U-WK-01: state absent, tot=4, DISCOVER STANDARD -> recalc; gen 1; score 2; last_cnt 4; next=today+2; entry D deleted; OID today+2 has K
func TestU_WK_01(t *testing.T) {
	// now = 100 * 60 + 20 -> today = 100, closedDay = 99
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)
	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "recalc" || log.Result != "committed" {
		t.Fatalf("expected recalc/committed, got path=%s result=%s", log.Path, log.Result)
	}

	raw, _ := env.stateStore.Read(context.Background(), protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("decode state failed: %v", err)
	}
	if st.Generation != 1 || st.Score != 2.0 || st.LastCnt != 4 || st.NextEvalDay != 102 {
		t.Fatalf("unexpected state: %+v", st)
	}

	// Entry 99 deleted
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("entry 99 should be deleted")
	}
	// OID 102 has key
	schedOID102 := scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has102, _ := env.schedStore.HasKey(context.Background(), schedOID102, j.Key)
	if !has102 {
		t.Fatal("entry 102 should exist")
	}
}

// U-WK-02: state {score 2, last_eval today-2, last_cnt 4}, tot=4, DISCOVER STANDARD, TRANSITION COMPLETED
// -> S=0.5; want COLD; 2 CAS; gen+2; Pending nil; next = NextEvalDay(0.5, COLD)=today+2
func TestU_WK_02(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initialSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 100,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initialSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "transition" || log.Result != "committed" {
		t.Fatalf("expected transition/committed, got path=%s result=%s", log.Path, log.Result)
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	// 2 CAS: 5 -> 6 -> 7
	if st.Generation != 7 || st.Score != 0.5 || st.Pending != nil || st.NextEvalDay != 102 {
		t.Fatalf("unexpected state: %+v", st)
	}
	if env.trans.TransitionCalls != 1 {
		t.Fatalf("expected 1 transition call, got %d", env.trans.TransitionCalls)
	}
}

// U-WK-03: like 02, ALREADY_IN_TARGET -> like 02
func TestU_WK_03(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 100,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeAlreadyInTarget
	log := env.worker.Process(context.Background(), j)
	if log.Path != "transition" || log.Result != "committed" {
		t.Fatalf("expected transition/committed, got path=%s result=%s", log.Path, log.Result)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 7 || st.Score != 0.5 || st.NextEvalDay != 102 {
		t.Fatalf("unexpected state: %+v", st)
	}
}

// U-WK-04: like 02, STALE -> CAS2; next=today+1
func TestU_WK_04(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeStale
	log := env.worker.Process(context.Background(), j)
	if log.Path != "transition" || log.Result != "committed" {
		t.Fatalf("expected transition/committed, got path=%s result=%s", log.Path, log.Result)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 7 || st.NextEvalDay != 101 {
		t.Fatalf("expected gen 7 and nextEvalDay 101, got gen %d next %d", st.Generation, st.NextEvalDay)
	}
}

// U-WK-05: like 02, NOT_FOUND -> tombstone from bytes PENDING; last_cnt=tot
func TestU_WK_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeNotFound
	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" || log.Result != "committed" {
		t.Fatalf("expected tombstone/committed, got path=%s result=%s", log.Path, log.Result)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if !st.Deleted || st.Score != 0.0 || st.LastCnt != 4 || st.Generation != 7 {
		t.Fatalf("unexpected tombstone state: %+v", st)
	}
}

// U-WK-06: like 02, BUSYx3, max_attempts 3 -> 3 TRANSITION; no CAS2; PENDING kept; entry kept; deferred
func TestU_WK_06(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeBusy
	log := env.worker.Process(context.Background(), j)
	if log.Result != "deferred" {
		t.Fatalf("expected deferred, got %s", log.Result)
	}
	if env.trans.TransitionCalls != 3 {
		t.Fatalf("expected 3 transition calls, got %d", env.trans.TransitionCalls)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 6 || st.Pending == nil {
		t.Fatalf("expected PENDING state at gen 6, got %+v", st)
	}
	hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !hasEntry {
		t.Fatal("entry should be kept")
	}
}

// U-WK-07: like 02, UNKNOWN -> 1 TRANSITION; no CAS2; deferred
func TestU_WK_07(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeUnknown
	log := env.worker.Process(context.Background(), j)
	if log.Result != "deferred" {
		t.Fatalf("expected deferred, got %s", log.Result)
	}
	if env.trans.TransitionCalls != 1 {
		t.Fatalf("expected 1 transition call, got %d", env.trans.TransitionCalls)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 6 || st.Pending == nil {
		t.Fatalf("expected PENDING kept at gen 6, got %+v", st)
	}
}

// U-WK-08: like 02, UNSUPPORTED -> CAS2; next=today+1; metric outcome
func TestU_WK_08(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeUnsupported
	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 7 || st.NextEvalDay != 101 {
		t.Fatalf("expected gen 7 nextEvalDay 101, got gen %d next %d", st.Generation, st.NextEvalDay)
	}
}

// U-WK-09: PENDING, lease still valid -> defer_pending; 0 DISCOVER; entry kept
func TestU_WK_09(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100 * 60)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs + 100000,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "defer_pending" || log.Result != "deferred" {
		t.Fatalf("expected defer_pending/deferred, got path=%s result=%s", log.Path, log.Result)
	}
	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 discover calls, got %d", env.trans.DiscoverCalls)
	}
}

// U-WK-10: PENDING with expired lease, DISCOVER class = target -> resume; 0 TRANSITION; 1 CAS; score unchanged
func TestU_WK_10(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100 * 60)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000, // expired
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	// Object is already in target class COLD
	env.trans.DefaultDiscoverResp.StorageClass = "COLD"
	log := env.worker.Process(context.Background(), j)
	if log.Path != "resume" || log.Result != "committed" {
		t.Fatalf("expected resume/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 transition calls, got %d", env.trans.TransitionCalls)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 6 || st.Score != 2.0 || st.Pending != nil {
		t.Fatalf("unexpected state after resume: %+v", st)
	}
}

// U-WK-11: PENDING with expired lease, not at target yet, COMPLETED -> CAS1' with a new job_id; 1 TRANSITION; CAS2; score/last_cnt unchanged
func TestU_WK_11(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100 * 60)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	oldJobID := "0123456789abcdef"
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000,
			Target:           "COLD",
			JobID:            oldJobID,
		},
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
	log := env.worker.Process(context.Background(), j)
	if log.Path != "resume" || log.Result != "committed" {
		t.Fatalf("expected resume/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if env.trans.TransitionCalls != 1 {
		t.Fatalf("expected 1 transition call, got %d", env.trans.TransitionCalls)
	}
	req := env.trans.TransitionRequests[0]
	if req.JobID == oldJobID {
		t.Fatalf("expected new job_id in transition request, got %s", req.JobID)
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	// CAS1' + CAS2 -> gen 7
	if st.Generation != 7 || st.Score != 2.0 || st.LastCnt != 4 || st.Pending != nil {
		t.Fatalf("unexpected state: %+v", st)
	}
}

// U-WK-12: like 11, tot > last_cnt -> after commit there is a hint in OID today
func TestU_WK_12(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100 * 60)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 8) // tot > last_cnt

	log := env.worker.Process(context.Background(), j)
	if !log.HintMoved {
		t.Fatal("expected hint_moved to be true")
	}
	todayOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	hasHint, _ := env.schedStore.HasKey(context.Background(), todayOID, j.Key)
	if !hasHint {
		t.Fatal("expected hint in today schedule OID")
	}
}

// U-WK-13: last_eval_day = today, tot == last_cnt, next=today+3 -> k0; Insert today+3; entry deleted; no hint today
func TestU_WK_13(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 100, // same day
		NextEvalDay: 103,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "k0" || log.Result != "committed" {
		t.Fatalf("expected k0/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if log.HintMoved {
		t.Fatal("expected no hint today when tot == last_cnt")
	}
	has103, _ := env.schedStore.HasKey(context.Background(), scheduleOID(103, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	if !has103 {
		t.Fatal("expected entry in 103")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
}

// U-WK-14: like 13, tot > last_cnt -> k0; hint today; entry deleted
func TestU_WK_14(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 100,
		NextEvalDay: 103,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 6)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "k0" || !log.HintMoved {
		t.Fatalf("expected k0 with hintMoved=true, got path=%s hintMoved=%v", log.Path, log.HintMoved)
	}
	hasToday, _ := env.schedStore.HasKey(context.Background(), scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	if !hasToday {
		t.Fatal("expected hint in today schedule")
	}
}

// U-WK-15: state absent, DISCOVER NOT_FOUND -> tombstone gen 1, last_cnt=tot
func TestU_WK_15(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 7)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" || log.Result != "committed" {
		t.Fatalf("expected tombstone/committed, got path=%s result=%s", log.Path, log.Result)
	}
	raw, _ := env.stateStore.Read(context.Background(), protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	st, _ := state.Decode(raw)
	if !st.Deleted || st.Generation != 1 || st.LastCnt != 7 {
		t.Fatalf("unexpected state: %+v", st)
	}
}

// U-WK-16: tombstone last_cnt=10, tot=12, DISCOVER STANDARD -> revived; Δ=2; S=1; Deleted false; recalc
func TestU_WK_16(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 95,
		NextEvalDay: -1,
		LastCnt:     10,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 12)

	log := env.worker.Process(context.Background(), j)
	if !log.Revived || log.Path != "recalc" {
		t.Fatalf("expected revived recalc, got revived=%v path=%s", log.Revived, log.Path)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	// delta = 12 - 10 = 2, k = 1, S = 0.5 * 2 + 0 = 1.0
	if st.Deleted || st.Score != 1.0 || st.Generation != 4 || st.LastCnt != 12 {
		t.Fatalf("unexpected state after revival: %+v", st)
	}
}

// U-WK-17: tombstone last_cnt=10, tot=10, DISCOVER NOT_FOUND -> 0 CAS; entry deleted
func TestU_WK_17(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 95,
		NextEvalDay: -1,
		LastCnt:     10,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

	casCalled := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		casCalled = true
		return nil
	}

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" || log.Result != "committed" {
		t.Fatalf("expected tombstone/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if casCalled {
		t.Fatal("expected 0 CAS when tombstone last_cnt == tot")
	}
	hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if hasEntry {
		t.Fatal("expected entry to be deleted")
	}
}

// U-WK-18: recalc CAS conflict; re-read: last_eval_day >= D, next=X, not PENDING -> Insert X; entry deleted; conflict
func TestU_WK_18(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	// Concurrent state: LastEvalDay = 100 >= 99, NextEvalDay = 105, Pending = nil
	otherSt := state.State{
		Generation:  2,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 105,
		LastCnt:     4,
	}
	otherRaw, err := state.Encode(otherSt)
	if err != nil {
		t.Fatalf("Encode otherSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, otherRaw)
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "recalc" {
		t.Fatalf("expected path recalc, got %s", log.Path)
	}
	if log.Result != "conflict" {
		t.Fatalf("expected conflict, got %s", log.Result)
	}
	has105, _ := env.schedStore.HasKey(context.Background(), scheduleOID(105, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	if !has105 {
		t.Fatal("expected schedule entry 105 inserted by onConflict")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if has99 {
		t.Fatal("expected entry 99 deleted")
	}
	if env.trans.DiscoverCalls != 1 {
		t.Fatalf("expected 1 discover call, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 transition calls, got %d", env.trans.TransitionCalls)
	}
}

// U-WK-19: CAS1 conflict; re-read: PENDING -> entry kept; conflict
func TestU_WK_19(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	// Decision will be transition to COLD because tot=0 and score decays
	// At CAS1 hook, write concurrent PENDING with valid lease
	pendingSt := state.State{
		Generation:  6,
		Score:       0.5,
		LastEvalDay: 100,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(time.Now().UnixMilli() + 100000),
			Target:           "COLD",
			JobID:            "abcdef0123456789",
		},
	}
	pendingRaw, err := state.Encode(pendingSt)
	if err != nil {
		t.Fatalf("Encode pendingSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, pendingRaw)
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "transition" {
		t.Fatalf("expected path transition, got %s", log.Path)
	}
	if log.Result != "conflict" {
		t.Fatalf("expected conflict, got %s", log.Result)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept when readback has PENDING")
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 transition calls, got %d", env.trans.TransitionCalls)
	}

	curRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("Read state failed: %v", err)
	}
	curSt, err := state.Decode(curRaw)
	if err != nil {
		t.Fatalf("Decode state failed: %v", err)
	}
	if curSt.Pending == nil || curSt.Pending.JobID != "abcdef0123456789" {
		t.Fatalf("expected final state to be concurrent pending, got %+v", curSt)
	}
}

// U-WK-20: CAS Unknown, readback == new -> committed
func TestU_WK_20(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			// CAS internally wrote new, but returned ErrUnknownOutcome
			_ = env.stateStore.CAS(context.Background(), oid, key, old, new)
			return store.ErrUnknownOutcome
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed on unknown CAS readback == new, got %s", log.Result)
	}
}

// U-WK-21: CAS Unknown, readback == old -> dropped cas_unknown_not_applied
func TestU_WK_21(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	env.stateStore.NextCASError = store.ErrUnknownOutcome

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" || log.DropReason != "cas_unknown_not_applied" {
		t.Fatalf("expected dropped/cas_unknown_not_applied, got result=%s drop_reason=%s", log.Result, log.DropReason)
	}
}

// U-WK-22: job.Day > closed_day -> commits but the entry is not deleted
func TestU_WK_22(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100, closed_day = 99
	j := defaultJob(100)          // day 100 is open!
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID100 := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID100, j.Key)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	if log.EntryDeleted {
		t.Fatal("entry must not be deleted for open day")
	}
	has100, _ := env.schedStore.HasKey(context.Background(), schedOID100, j.Key)
	if !has100 {
		t.Fatal("entry 100 should remain")
	}
}

// U-WK-23: job.Day = -1 -> deletes no entry
func TestU_WK_23(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1) // subcommand eval
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	if log.EntryDeleted {
		t.Fatal("no entry should be deleted when Day = -1")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !has99 {
		t.Fatal("entry 99 should remain")
	}
}

// U-WK-24: tot < last_cnt -> Δ=0; last_cnt = tot
func TestU_WK_24(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 100,
		LastCnt:     10,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4) // tot < last_cnt (e.g. counter reset/rebaseline)

	log := env.worker.Process(context.Background(), j)
	if *log.Delta != 0 {
		t.Fatalf("expected delta=0, got %d", *log.Delta)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.LastCnt != 4 {
		t.Fatalf("expected last_cnt rebaselined to 4, got %d", st.LastCnt)
	}
}

// U-WK-25: job.ShardVersion differs from control -> dropped stale_shard_version; no write
func TestU_WK_25(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	j.ShardVersion = 1 // control has 0

	log := env.worker.Process(context.Background(), j)
	if log.DropReason != "stale_shard_version" || log.Result != "dropped" {
		t.Fatalf("expected dropped stale_shard_version, got drop_reason=%s result=%s", log.DropReason, log.Result)
	}
}

// U-WK-26: DISCOVER class WEIRD -> recalc; next=today+1; blocked_reason=unknown_storage_class
func TestU_WK_26(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	env.trans.DefaultDiscoverResp.StorageClass = "WEIRD"
	log := env.worker.Process(context.Background(), j)
	if log.Path != "recalc" || log.BlockedReason != "unknown_storage_class" || *log.NextEvalDay != 101 {
		t.Fatalf("expected recalc/unknown_storage_class/next=101, got path=%s blocked=%s next=%v", log.Path, log.BlockedReason, log.NextEvalDay)
	}
}

// U-WK-27: today < last_eval_day -> dropped clock_regression
func TestU_WK_27(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 105, // future day
		NextEvalDay: 110,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	log := env.worker.Process(context.Background(), j)
	if log.DropReason != "clock_regression" || log.Result != "dropped" {
		t.Fatalf("expected dropped clock_regression, got %s / %s", log.DropReason, log.Result)
	}
}

// U-WK-28: resume, p.Target is no longer in the policy -> commits as INVALID_REQUEST; next=today+1
func TestU_WK_28(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100 * 60)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000,
			Target:           "OBSOLETE_CLASS", // not in policy
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "resume" || log.Result != "committed" {
		t.Fatalf("expected resume/committed, got path=%s result=%s", log.Path, log.Result)
	}
	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.NextEvalDay != 101 {
		t.Fatalf("expected nextEvalDay 101, got %d", st.NextEvalDay)
	}
}

// U-WK-29: DISCOVER outcome RETRYABLE -> dropped discover_RETRYABLE; entry kept
func TestU_WK_29(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeRetryable
	log := env.worker.Process(context.Background(), j)
	if log.DropReason != "discover_RETRYABLE" || log.Result != "dropped" {
		t.Fatalf("expected dropped discover_RETRYABLE, got %s / %s", log.DropReason, log.Result)
	}
	hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !hasEntry {
		t.Fatal("entry must be kept")
	}
}

// U-WK-30: control RESHARDING -> dropped control_resharding
func TestU_WK_30(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	env.ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "mybucket",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "RESHARDING",
	})

	log := env.worker.Process(context.Background(), j)
	if log.DropReason != "control_resharding" || log.Result != "dropped" {
		t.Fatalf("expected dropped control_resharding, got %s / %s", log.DropReason, log.Result)
	}
}

// U-LC-05: backoff is waiting (BUSY, large retry_base_ms); cancel ctx -> transitionWithRetry returns immediately (< 1 s), outcome BUSY -> deferred
func TestU_LC_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("Insert failed: %v", err)
	}

	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	env.cfg.RetryBaseMs = 60000 // 60s backoff
	env.cfg.TransitionMaxAttempts = 3
	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeBusy

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)

	start := time.Now()
	log := env.worker.Process(ctx, j)
	elapsed := time.Since(start)

	if elapsed >= 1*time.Second {
		t.Fatalf("expected return in < 1s, took %v", elapsed)
	}
	if log.Result != "deferred" {
		t.Fatalf("expected result=deferred, got %s", log.Result)
	}
	if log.TransitionOutcome != "BUSY" {
		t.Fatalf("expected outcome BUSY, got %s", log.TransitionOutcome)
	}
	hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !hasEntry {
		t.Fatal("expected entry to be kept on deferred")
	}
}

// U-WK-31: CAS conflict; re-read LastEvalDay >= D, next=X; Insert(X) transient error -> entry D kept; 0 DeleteKey; dropped, schedule_insert
func TestU_WK_31(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	otherSt := state.State{
		Generation:  2,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 105,
		LastCnt:     4,
	}
	otherRaw, err := state.Encode(otherSt)
	if err != nil {
		t.Fatalf("Encode otherSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, otherRaw)
		}
		return nil
	}

	// Insert(105) returns transient error
	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == scheduleOID(105, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard) {
			return store.ErrTransient
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" {
		t.Fatalf("expected result dropped, got %s", log.Result)
	}
	if log.DropReason != "schedule_insert" {
		t.Fatalf("expected drop_reason schedule_insert, got %s", log.DropReason)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
	if env.schedStore.DeleteKeyCalls() != 0 {
		t.Fatalf("expected 0 DeleteKey calls, got %d", env.schedStore.DeleteKeyCalls())
	}
}

// U-WK-32: as 31, Insert returns ErrUnknownOutcome -> entry D kept; 0 DeleteKey; dropped, schedule_insert
func TestU_WK_32(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	otherSt := state.State{
		Generation:  2,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 105,
		LastCnt:     4,
	}
	otherRaw, err := state.Encode(otherSt)
	if err != nil {
		t.Fatalf("Encode otherSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, otherRaw)
		}
		return nil
	}

	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == scheduleOID(105, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard) {
			return store.ErrUnknownOutcome
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" {
		t.Fatalf("expected result dropped, got %s", log.Result)
	}
	if log.DropReason != "schedule_insert" {
		t.Fatalf("expected drop_reason schedule_insert, got %s", log.DropReason)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
	if env.schedStore.DeleteKeyCalls() != 0 {
		t.Fatalf("expected 0 DeleteKey calls, got %d", env.schedStore.DeleteKeyCalls())
	}
}

// U-WK-33: resume, p.Target is no longer in the policy, tot > last_cnt -> commits as INVALID_REQUEST; hint today; hint_moved=true; next=today+1; level error
func TestU_WK_33(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000), // expired
			Target:           "NONEXISTENT_TIER",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 5) // tot=5 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "resume" {
		t.Fatalf("expected path resume, got %s", log.Path)
	}
	if log.Result != "committed" {
		t.Fatalf("expected result committed, got %s", log.Result)
	}
	if log.TransitionOutcome != "INVALID_REQUEST" {
		t.Fatalf("expected outcome INVALID_REQUEST, got %s", log.TransitionOutcome)
	}
	if !log.HintMoved {
		t.Fatal("expected hint_moved=true")
	}
	if log.NextEvalDay == nil || *log.NextEvalDay != 101 {
		t.Fatalf("expected next_eval_day 101, got %v", log.NextEvalDay)
	}
	if log.Level != "error" {
		t.Fatalf("expected level error, got %s", log.Level)
	}

	hasHint, _ := env.schedStore.HasKey(context.Background(), scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	if !hasHint {
		t.Fatal("expected hint entry in schedule 100")
	}
}

// U-WK-34: resume ALREADY_IN_TARGET, tot > last_cnt, Insert(today) fails -> dropped, schedule_insert; entry D kept; hint_moved=false
func TestU_WK_34(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000),
			Target:           "COLD",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 5) // tot=5 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "COLD"

	todayOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == todayOID {
			return store.ErrTransient
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" {
		t.Fatalf("expected result dropped, got %s", log.Result)
	}
	if log.DropReason != "schedule_insert" {
		t.Fatalf("expected drop_reason schedule_insert, got %s", log.DropReason)
	}
	if log.HintMoved {
		t.Fatal("expected hint_moved=false")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
}

// U-WK-35: resume TRANSITION COMPLETED, tot > last_cnt, Insert(today) fails -> as 34
func TestU_WK_35(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000),
			Target:           "COLD",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 5) // tot=5 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeCompleted

	todayOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == todayOID {
			return store.ErrTransient
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" {
		t.Fatalf("expected result dropped, got %s", log.Result)
	}
	if log.DropReason != "schedule_insert" {
		t.Fatalf("expected drop_reason schedule_insert, got %s", log.DropReason)
	}
	if log.HintMoved {
		t.Fatal("expected hint_moved=false")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
}

// U-WK-36: resume, TRANSITION NOT_FOUND, tot > last_cnt -> tombstone, last_cnt=tot; no hint today
func TestU_WK_36(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000),
			Target:           "COLD",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10) // tot=10 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeNotFound

	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" {
		t.Fatalf("expected path tombstone, got %s", log.Path)
	}
	if log.Result != "committed" {
		t.Fatalf("expected result committed, got %s", log.Result)
	}

	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("Read state failed: %v", err)
	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("Decode state failed: %v", err)
	}
	if !st.Deleted {
		t.Fatal("expected Deleted=true")
	}
	if st.LastCnt != 10 {
		t.Fatalf("expected last_cnt 10, got %d", st.LastCnt)
	}

	hasHint, _ := env.schedStore.HasKey(context.Background(), scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard), j.Key)
	if hasHint {
		t.Fatal("expected NO hint in today schedule")
	}
}

// U-WK-37: ds=60; state last_eval_day = T0; fake clock jumps to day T0+1 in CounterStore.Read -> uses today = T0+1 -> evaluates with k=1 (not k0)
func TestU_WK_37(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(100)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 100,
		NextEvalDay: 102,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	env.counterStore.ReadHook = func(n int, oid, key string) error {
		env.clk.Advance(60 * time.Second)
		return nil
	}

	schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path == "k0" {
		t.Fatal("expected path recalc (k=1), got k0")
	}
	if log.K == nil || *log.K != 1 {
		t.Fatalf("expected k=1, got %v", log.K)
	}
	if log.Today != 101 {
		t.Fatalf("expected today=101, got %d", log.Today)
	}
}

// U-WK-38: clock returns a negative time -> dropped, clock_regression; 0 DISCOVER; 0 CAS
func TestU_WK_38(t *testing.T) {
	env := newTestEnv(-10)
	j := defaultJob(99)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" {
		t.Fatalf("expected result dropped, got %s", log.Result)
	}
	if log.DropReason != "clock_regression" {
		t.Fatalf("expected drop_reason clock_regression, got %s", log.DropReason)
	}
	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 discover calls, got %d", env.trans.DiscoverCalls)
	}
	if env.stateStore.CASCalls() != 0 {
		t.Fatalf("expected 0 CAS calls, got %d", env.stateStore.CASCalls())
	}
}

// U-WK-39: clock advance 7 s during DISCOVER, transition -> lease_until = time after DISCOVER + lease_ms
func TestU_WK_39(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	var timeAfterDiscover uint64
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		env.clk.Advance(7 * time.Second)
		timeAfterDiscover = uint64(env.clk.Now().UnixMilli())
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	var capturedLeaseUntil uint64
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		st, err := state.Decode(new)
		if err == nil && st.Pending != nil {
			capturedLeaseUntil = st.Pending.LeaseUntilUnixMs
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "transition" {
		t.Fatalf("expected path transition, got %s", log.Path)
	}
	expectedLeaseUntil := timeAfterDiscover + uint64(env.cfg.LeaseMs)
	if capturedLeaseUntil != expectedLeaseUntil {
		t.Fatalf("expected lease_until %d, got %d", expectedLeaseUntil, capturedLeaseUntil)
	}
}

// U-WK-40: job.Day = closed_day(t_start)+1; clock advances during processing so that the day is closed at delete time -> entry deleted (uses the clock at delete time)
func TestU_WK_40(t *testing.T) {
	env := newTestEnv(100*60 + 10)
	j := defaultJob(99)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		env.clk.Advance(30 * time.Second)
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	if !log.EntryDeleted {
		t.Fatal("expected entry_deleted=true")
	}
	hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if hasEntry {
		t.Fatal("expected entry 99 to be deleted because it closed before deletion")
	}
}

// U-WK-41: StateStore.Read returns an error wrapping ErrPermanent + EACCES -> dropped, rados_permanent, level error, metric rados_permanent=1
func TestU_WK_41(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	env.stateStore.NextReadError = fmt.Errorf("%w: %w", store.ErrPermanent, syscall.EACCES)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" {
		t.Fatalf("expected result dropped, got %s", log.Result)
	}
	if log.DropReason != "rados_permanent" {
		t.Fatalf("expected drop_reason rados_permanent, got %s", log.DropReason)
	}
	if log.Level != "error" {
		t.Fatalf("expected level error, got %s", log.Level)
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.RadosPermanent != 1 {
		t.Fatalf("expected metric rados_permanent=1, got %d", snap.RadosPermanent)
	}
}

// U-WK-42: transitioner blocks for 50 ms -> duration_ms >= 50 on the value returned by Process; jobs_done increases by exactly 1
func TestU_WK_42(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		time.Sleep(55 * time.Millisecond)
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.DurationMs < 50 {
		t.Fatalf("expected duration_ms >= 50, got %d", log.DurationMs)
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.JobsDone != 1 {
		t.Fatalf("expected jobs_done=1, got %d", snap.JobsDone)
	}
}
