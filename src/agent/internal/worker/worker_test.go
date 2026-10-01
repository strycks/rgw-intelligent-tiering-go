// Purpose: Comprehensive unit tests for Worker execution logic covering U-WK-01 through U-WK-30.
// Spec reference: PLAN_v1.md section 21.2.
// Key Invariant: Verifies path, result, state mutation, schedule entries, and metrics across all scenarios.
// Boundary: Unit tests using fake store, fake transitioner, and fake clock.

package worker

import (
	"bytes"
	"context"
	"errors"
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
		GCAfterDays:            1,
		GCSpreadDays:           1,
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

// U-WK-09: PENDING, lease active -> defer_pending; 0 DISCOVER; entry kept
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

// U-WK-10: PENDING expired lease, DISCOVER class = target -> resume; 0 TRANSITION; 1 CAS; score unchanged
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

// U-WK-11: PENDING expired lease, not at target, COMPLETED -> CAS1' new job_id; 1 TRANSITION; CAS2; score/last_cnt unchanged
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

// U-WK-12: like 11, tot > last_cnt -> after commit has hint OID today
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

// U-WK-16: tombstone last_cnt=10, tot=12, DISCOVER STANDARD -> revived; delta=2; S=1; Deleted false; recalc
func TestU_WK_16(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 95,
		NextEvalDay: 96,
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

// U-WK-17: state tombstone last_cnt == tot, next_eval_day = 102, job day 99, today 100 -> path gc_wait, result committed, 0 CAS, 0 CmpDelete, 0 Discover, schedule 102 has K, entry 99 deleted
func TestU_WK_17(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 95,
		NextEvalDay: 102,
		LastCnt:     10,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	casCalled := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		casCalled = true
		return nil
	}
	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc_wait" || log.Result != "committed" {
		t.Fatalf("expected gc_wait/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if casCalled {
		t.Fatal("expected 0 CAS when tombstone last_cnt == tot and today < next_eval_day")
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete")
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover")
	}
	schedOID102 := scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has102, _ := env.schedStore.HasKey(context.Background(), schedOID102, j.Key)
	if !has102 {
		t.Fatal("expected schedule 102 to have key")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
}

// U-WK-18: recalc CAS conflict; readback: last_eval_day >= D, next=X, not PENDING -> Insert X; entry deleted; conflict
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

// U-WK-19: CAS1 conflict; readback: PENDING -> entry kept; conflict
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

// U-WK-22: job.Day > closed_day -> commit but entry not deleted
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

// U-WK-23: job.Day = -1 -> no entry deleted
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

// U-WK-24: tot < last_cnt -> delta=0; last_cnt = tot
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

// U-WK-25: job.ShardVersion mismatches control -> dropped stale_shard_version; no write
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

// U-WK-28: resume, p.Target no longer in policy -> commit as INVALID_REQUEST; next=today+1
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
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)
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

// U-LC-05: backoff waiting (BUSY, large retry_base_ms); cancel ctx -> transitionWithRetry returns immediately (< 1 s), outcome BUSY -> deferred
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

// U-WK-31: CAS conflict; readback LastEvalDay >= D, next=X; Insert(X) transient error -> entry D kept; 0 DeleteKey; dropped, schedule_insert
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

// U-WK-32: like 31, Insert returns ErrUnknownOutcome -> entry D kept; 0 DeleteKey; dropped, schedule_insert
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

// U-WK-33: resume, p.Target no longer in policy, tot > last_cnt -> commit as INVALID_REQUEST; hint today; hint_moved=true; next=today+1; level error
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

// U-WK-34: resume ALREADY_IN_TARGET, tot > last_cnt, Insert(today) error -> dropped, schedule_insert; entry D kept; hint_moved=false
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

// U-WK-35: resume TRANSITION COMPLETED, tot > last_cnt, Insert(today) error -> like 34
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

// U-WK-37: ds=60; state last_eval_day = T0; fake clock advances to day T0+1 in CounterStore.Read -> uses today = T0+1 -> evaluate with k=1 (not k0)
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

// U-WK-38: clock returns negative time -> dropped, clock_regression; 0 DISCOVER; 0 CAS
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

// U-WK-39: clock advance 7 s in DISCOVER, transition -> lease_until = timestamp after DISCOVER + lease_ms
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

// U-WK-40: job.Day = closed_day(t_start)+1; clock advance during processing so day is closed at deletion -> entry deleted (uses clock at deletion)
func TestU_WK_40(t *testing.T) {
	env := newTestEnv(100*60 + 10)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)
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

// U-WK-41: StateStore.Read returns error wrapping ErrPermanent + EACCES -> dropped, rados_permanent, level error, metric rados_permanent=1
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

// U-WK-42: transitioner blocks 50 ms -> duration_ms >= 50 on returned Process value; jobs_done incremented by 1
func TestU_WK_42(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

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

// U-WK-43: retry TRANSITION only if backoff plus one RPC timeout ends before lease_until
func TestU_WK_43(t *testing.T) {
	subtests := []struct {
		name                string
		delta               int64
		wantTransitionCalls int
		wantResult          string
		wantOutcome         string
		wantCAS2            bool
	}{
		{"fits", 1000, 2, "committed", "COMPLETED", true},
		{"boundary", 21, 2, "committed", "COMPLETED", true},
		{"insufficient", 10, 1, "deferred", "RETRYABLE", false},
	}

	for _, tc := range subtests {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(100*60 + 20) // today = 100
			env.cfg.LeaseMs = 20000
			env.cfg.TransitionRpcTimeoutMs = 15000
			env.cfg.RetryBaseMs = 20
			env.cfg.RetryMaxMs = 20
			env.cfg.TransitionMaxAttempts = 3

			j := defaultJob(99)
			oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
				t.Fatalf("failed to insert schedule: %v", err)
			}

			initialSt := state.State{
				Generation:  5,
				Score:       2.0,
				LastEvalDay: 98,
				NextEvalDay: 100,
				LastCnt:     4,
			}
			initRaw, err := state.Encode(initialSt)
			if err != nil {
				t.Fatalf("failed to encode initial state: %v", err)
			}
			if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
				t.Fatalf("failed to CAS initial state: %v", err)
			}

			cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
			env.counterStore.Set(cntOID, j.Key, 4)

			callCount := 0
			var stateAfterCAS1 []byte
			env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
				callCount++
				if callCount == 1 {
					raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
					if err != nil {
						t.Fatalf("failed to read state in TransitionFunc: %v", err)
					}
					stateAfterCAS1 = raw
					st, err := state.Decode(raw)
					if err != nil {
						t.Fatalf("failed to decode state in TransitionFunc: %v", err)
					}
					if st.Pending == nil {
						t.Fatalf("expected pending state in TransitionFunc, got nil")
					}
					L := st.Pending.LeaseUntilUnixMs
					D := L - 15000
					env.clk.Set(time.UnixMilli(int64(D - uint64(tc.delta))))

					resp := env.trans.DefaultTransitionResp
					resp.JobID = req.JobID
					resp.Outcome = tp.OutcomeRetryable
					return resp, nil
				}
				resp := env.trans.DefaultTransitionResp
				resp.JobID = req.JobID
				resp.Outcome = tp.OutcomeCompleted
				return resp, nil
			}

			log := env.worker.Process(context.Background(), j)

			if env.trans.TransitionCalls != tc.wantTransitionCalls {
				t.Fatalf("transition calls = %d, want %d", env.trans.TransitionCalls, tc.wantTransitionCalls)
			}
			if log.Result != tc.wantResult {
				t.Fatalf("result = %s, want %s", log.Result, tc.wantResult)
			}
			if log.TransitionOutcome != tc.wantOutcome {
				t.Fatalf("transition outcome = %s, want %s", log.TransitionOutcome, tc.wantOutcome)
			}

			if !tc.wantCAS2 {
				rawFinal, err := env.stateStore.Read(context.Background(), oidState, j.Key)
				if err != nil {
					t.Fatalf("failed to read final state: %v", err)
				}
				if !bytes.Equal(rawFinal, stateAfterCAS1) {
					t.Fatalf("expected state bytes unchanged after CAS1, got %x, want %x", rawFinal, stateAfterCAS1)
				}
				hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
				if err != nil || !hasEntry {
					t.Fatalf("expected entry 99 to remain, err=%v, has=%v", err, hasEntry)
				}
				if env.stateStore.CASCalls() != 2 {
					t.Fatalf("expected 2 CAS calls total (init + CAS1, no CAS2), got %d", env.stateStore.CASCalls())
				}
			}
		})
	}
}

// U-GC-01: State absent, no counter, entry 99 -> path no_data, result committed, entry 99 deleted, 0 Discover, 0 CAS
func TestU_GC_01(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}
	casCalled := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		casCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "no_data" || log.Result != "committed" {
		t.Fatalf("expected no_data/committed, got path=%s result=%s", log.Path, log.Result)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover")
	}
	if casCalled {
		t.Fatal("expected 0 CAS")
	}
}

// U-GC-02: Like U-GC-01 with j.Day = -1 -> path no_data; 0 DeleteKey; 0 Discover
func TestU_GC_02(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1)

	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}
	deleteKeyCalled := false
	env.schedStore.DeleteKeyHook = func(n int, oid, key string) error {
		deleteKeyCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "no_data" {
		t.Fatalf("expected path no_data, got %s", log.Path)
	}
	if deleteKeyCalled {
		t.Fatal("expected 0 DeleteKey")
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover")
	}
}

// U-GC-03: State active (gen 1, score 1.0, last_eval 98, next 99, last_cnt 4), counter 4, Discover NOT_FOUND ErrorCode=-2
// Assert: path tombstone, committed; state: Deleted, gen 2, score 0, last_eval 100, next_eval 101, last_cnt 4; schedule 101 has K; entry 99 deleted; log next_eval_day=101
func TestU_GC_03(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" || log.Result != "committed" {
		t.Fatalf("expected tombstone/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if log.NextEvalDay == nil || *log.NextEvalDay != 101 {
		t.Fatalf("expected log next_eval_day=101, got %v", log.NextEvalDay)
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if !st.Deleted || st.Generation != 2 || st.Score != 0 || st.LastEvalDay != 100 || st.NextEvalDay != 101 || st.LastCnt != 4 {
		t.Fatalf("unexpected tombstone state: %+v", st)
	}

	schedOID101 := scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has101, _ := env.schedStore.HasKey(context.Background(), schedOID101, j.Key)
	if !has101 {
		t.Fatal("expected schedule 101 to have key K")
	}

	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
}

// U-GC-04: Like U-GC-03 but first Insert transient error; run 2nd time (Insert ok)
// Assert: Run 1: dropped, schedule_insert, state already tombstone, entry 99 kept. Run 2: path gc_wait, 0 CAS, schedule 101 has K, entry 99 deleted
func TestU_GC_04(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	// Run 1: transient insert error
	env.schedStore.NextInsertError = errors.New("transient insert failure")
	log1 := env.worker.Process(context.Background(), j)
	if log1.Result != "dropped" || log1.DropReason != "schedule_insert" {
		t.Fatalf("run 1: expected dropped schedule_insert, got %s / %s", log1.Result, log1.DropReason)
	}

	raw1, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st1, _ := state.Decode(raw1)
	if !st1.Deleted || st1.NextEvalDay != 101 {
		t.Fatalf("run 1: expected tombstone with next_eval_day 101, got %+v", st1)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !has99 {
		t.Fatal("run 1: entry 99 must be kept")
	}

	// Run 2: Insert succeeds, tombstone already exists with last_cnt == tot -> gc_wait
	casCalled := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		casCalled = true
		return nil
	}

	log2 := env.worker.Process(context.Background(), j)
	if log2.Path != "gc_wait" || log2.Result != "committed" {
		t.Fatalf("run 2: expected gc_wait/committed, got path=%s result=%s", log2.Path, log2.Result)
	}
	if casCalled {
		t.Fatal("run 2: expected 0 CAS")
	}
	schedOID101 := scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has101, _ := env.schedStore.HasKey(context.Background(), schedOID101, j.Key)
	if !has101 {
		t.Fatal("run 2: expected schedule 101 to have key K")
	}
	has99After, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99After {
		t.Fatal("run 2: expected entry 99 to be deleted")
	}
}

// U-GC-05: Tombstone (gen 3, last_eval 97, next 99, last_cnt 10), counter I1 = 10, entry 99
// Assert: path gc, committed; key K absent in counter OID I1 and state OID; entry 99 deleted; 0 Discover; state_deleted=true, counters_deleted=1; metric gc_state_deleted=1, gc_counter_deleted=1
func TestU_GC_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "committed" {
		t.Fatalf("expected gc/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if !log.StateDeleted || log.CountersDeleted != 1 {
		t.Fatalf("expected state_deleted=true, counters_deleted=1, got state_deleted=%v, counters_deleted=%d", log.StateDeleted, log.CountersDeleted)
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover calls")
	}

	_, present, _ := env.counterStore.ReadRaw(context.Background(), cntOID, j.Key)
	if present {
		t.Fatal("expected counter key to be absent")
	}
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if stRaw != nil {
		t.Fatal("expected state key to be absent")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCStateDeleted != 1 {
		t.Fatalf("expected gc_state_deleted=1, got %d", snap.GCStateDeleted)
	}
	if snap.GCCounterDeleted != 1 {
		t.Fatalf("expected gc_counter_deleted=1, got %d", snap.GCCounterDeleted)
	}
}

// U-GC-06: IDs [1,2], tombstone last_cnt 6, I1 = 6, I2 absent
// Assert: Exactly 1 CmpDelete call (I1); counters_deleted=1; state absent; committed
func TestU_GC_06(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	// re-init worker with ingress IDs [1, 2]
	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     6,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 6)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	cmpDeleteCount := 0
	var cmpDeleteOID string
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCount++
		cmpDeleteOID = oid
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	if cmpDeleteCount != 1 {
		t.Fatalf("expected exactly 1 CmpDelete call, got %d", cmpDeleteCount)
	}
	if cmpDeleteOID != cntOID1 {
		t.Fatalf("expected CmpDelete on I1 %s, got %s", cntOID1, cmpDeleteOID)
	}
	if log.CountersDeleted != 1 {
		t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
	}
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if stRaw != nil {
		t.Fatal("expected state to be absent")
	}
}

// U-GC-07: Like U-GC-05; CmpDelete hook sets I1 = 11 before compare
// Assert: result conflict; counter I1 = 11; state bytes unchanged; 0 CASDelete; entry 99 kept; gc_counter_conflict=1
func TestU_GC_07(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		env.counterStore.Set(oid, key, 11)
		return nil
	}

	casDeleteCalled := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		casDeleteCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "conflict" {
		t.Fatalf("expected conflict, got %s", log.Result)
	}
	v, present, _ := env.counterStore.Read(context.Background(), cntOID, j.Key)
	if !present || v != 11 {
		t.Fatalf("expected counter I1=11, got present=%v val=%d", present, v)
	}
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}
	if casDeleteCalled {
		t.Fatal("expected 0 CASDelete calls")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterConflict != 1 {
		t.Fatalf("expected gc_counter_conflict=1, got %d", snap.GCCounterConflict)
	}
}

// U-GC-08: Like U-GC-05; CmpDelete hook deletes key I1 before compare (concurrent GC)
// Assert: committed, state absent, counters_deleted=0, entry 99 deleted
func TestU_GC_08(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		env.counterStore.Delete(oid, key)
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if stRaw != nil {
		t.Fatal("expected state to be absent")
	}
	if log.CountersDeleted != 0 {
		t.Fatalf("expected counters_deleted=0, got %d", log.CountersDeleted)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
}

// U-GC-09: Like U-GC-05; CASDelete run 1 returns transient. Retry (Discover NOT_FOUND -2)
// Assert: Run 1: dropped, state_write, counter absent, state remains, entry kept. Run 2: path gc, discover_outcome=NOT_FOUND, 1 Discover, 0 CmpDelete, state absent, entry deleted
func TestU_GC_09(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	// Run 1: CASDelete transient error
	env.stateStore.NextCASDeleteError = errors.New("transient rados error")
	log1 := env.worker.Process(context.Background(), j)
	if log1.Result != "dropped" || log1.DropReason != "state_write" {
		t.Fatalf("run 1: expected dropped state_write, got %s / %s", log1.Result, log1.DropReason)
	}
	_, present, _ := env.counterStore.ReadRaw(context.Background(), cntOID, j.Key)
	if present {
		t.Fatal("run 1: expected counter to be deleted")
	}
	stRaw1, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if stRaw1 == nil {
		t.Fatal("run 1: expected state to be still present")
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !has99 {
		t.Fatal("run 1: entry 99 must be kept")
	}

	// Run 2: counter is 0, st.LastCnt = 10 -> tot < st.LastCnt -> triggers discover
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	discoverCalls := 0
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalls++
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	log2 := env.worker.Process(context.Background(), j)
	if log2.Path != "gc" || log2.DiscoverOutcome != "NOT_FOUND" {
		t.Fatalf("run 2: expected gc / NOT_FOUND, got path=%s outcome=%s", log2.Path, log2.DiscoverOutcome)
	}
	if discoverCalls != 1 {
		t.Fatalf("run 2: expected 1 Discover call, got %d", discoverCalls)
	}
	if cmpDeleteCalled {
		t.Fatal("run 2: expected 0 CmpDelete calls")
	}
	stRaw2, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if stRaw2 != nil {
		t.Fatal("run 2: expected state to be absent")
	}
	has99After, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99After {
		t.Fatal("run 2: expected entry 99 to be deleted")
	}
}

// U-GC-10: Tombstone last_cnt 10, next 99; I1 = 3; Discover DISCOVERED with snapshot
// Assert: Revive: revived=true, state Deleted=false, last_cnt 3, delta=0; 0 CmpDelete; 0 CASDelete
func TestU_GC_10(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 3)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	casDeleteCalled := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		casDeleteCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if !log.Revived {
		t.Fatal("expected revived=true")
	}
	if log.Delta == nil || *log.Delta != 0 {
		t.Fatalf("expected delta=0, got %v", log.Delta)
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete")
	}
	if casDeleteCalled {
		t.Fatal("expected 0 CASDelete")
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Deleted || st.LastCnt != 3 {
		t.Fatalf("expected Deleted=false and LastCnt=3, got %+v", st)
	}
}

// U-GC-11: Tombstone gen 3 last_cnt 10 next 105 (not due); I1 = 12; Discover NOT_FOUND -2
// Assert: path tombstone; gen 4; last_cnt 12; next_eval 101; schedule 101 has K
func TestU_GC_11(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 105,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 12)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" {
		t.Fatalf("expected path tombstone, got %s", log.Path)
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 4 || st.LastCnt != 12 || st.NextEvalDay != 101 {
		t.Fatalf("expected gen 4, last_cnt 12, next_eval 101, got %+v", st)
	}

	schedOID101 := scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has101, _ := env.schedStore.HasKey(context.Background(), schedOID101, j.Key)
	if !has101 {
		t.Fatal("expected schedule 101 to have key K")
	}
}

// U-GC-12: Like U-GC-11 but Discover DISCOVERED
// Assert: revived=true; delta=2; state Deleted=false
func TestU_GC_12(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 105,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 12)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	log := env.worker.Process(context.Background(), j)
	if !log.Revived {
		t.Fatal("expected revived=true")
	}
	if log.Delta == nil || *log.Delta != 2 {
		t.Fatalf("expected delta=2, got %v", log.Delta)
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Deleted {
		t.Fatal("expected Deleted=false")
	}
}

// U-GC-13: Tombstone due (next 99), tot == last_cnt, j.Day=-1
// Assert: path gc_wait; 0 CmpDelete; 0 CASDelete; 0 DeleteKey; Insert(99) called
func TestU_GC_13(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	casDeleteCalled := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		casDeleteCalled = true
		return nil
	}
	deleteKeyCalled := false
	env.schedStore.DeleteKeyHook = func(n int, oid, key string) error {
		deleteKeyCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc_wait" {
		t.Fatalf("expected path gc_wait, got %s", log.Path)
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete")
	}
	if casDeleteCalled {
		t.Fatal("expected 0 CASDelete")
	}
	if deleteKeyCalled {
		t.Fatal("expected 0 DeleteKey")
	}

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !has99 {
		t.Fatal("expected schedule 99 to have key K")
	}
}

// U-GC-14: Like U-GC-05; CASDelete hook replaces state with revived version (gen 4, Deleted=false, last_eval 100, next 103) before compare
// Assert: result conflict; state = revived version; schedule 103 has K; entry 99 deleted (onConflict)
func TestU_GC_14(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	reviveSt := state.State{
		Generation:  4,
		Deleted:     false,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 103,
		LastCnt:     10,
	}
	reviveRaw, _ := state.Encode(reviveSt)

	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		_ = env.stateStore.CAS(context.Background(), oid, key, old, reviveRaw)
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "conflict" {
		t.Fatalf("expected conflict, got %s", log.Result)
	}

	raw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	st, _ := state.Decode(raw)
	if st.Generation != 4 || st.Deleted || st.NextEvalDay != 103 {
		t.Fatalf("expected state to be reviveSt, got %+v", st)
	}

	schedOID103 := scheduleOID(103, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has103, _ := env.schedStore.HasKey(context.Background(), schedOID103, j.Key)
	if !has103 {
		t.Fatal("expected schedule 103 to have key K")
	}

	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted by onConflict")
	}
}

// U-GC-15: Like U-GC-05; CASDelete returns unknown: (a) hook deleted key; (b) key kept
// Assert: (a) committed, entry deleted; (b) dropped, cas_unknown_not_applied, entry kept
func TestU_GC_15(t *testing.T) {
	// Subtest (a): key was deleted
	t.Run("applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, _ := state.Encode(tombSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.stateStore.NextCASDeleteError = store.ErrUnknownOutcome
		env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
			env.stateStore.Delete(oid, key)
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Result != "committed" {
			t.Fatalf("expected committed, got %s", log.Result)
		}
		has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if has99 {
			t.Fatal("expected entry 99 to be deleted")
		}
	})

	// Subtest (b): key kept unchanged
	t.Run("not_applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, _ := state.Encode(tombSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.stateStore.NextCASDeleteError = store.ErrUnknownOutcome
		// hook does nothing, key remains

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "cas_unknown_not_applied" {
			t.Fatalf("expected dropped cas_unknown_not_applied, got %s / %s", log.Result, log.DropReason)
		}
		has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if !has99 {
			t.Fatal("expected entry 99 to be kept")
		}
	})
}

// U-GC-16: Like U-GC-05; CmpDelete returns unknown: (a) hook deleted key; (b) key kept
// Assert: (a) committed, counters_deleted=1; (b) dropped, gc_counter_unknown, state remains, entry kept
func TestU_GC_16(t *testing.T) {
	// Subtest (a): key deleted
	t.Run("applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, _ := state.Encode(tombSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.counterStore.NextCmpDeleteError = store.ErrUnknownOutcome
		env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
			env.counterStore.Delete(oid, key)
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Result != "committed" {
			t.Fatalf("expected committed, got %s", log.Result)
		}
		if log.CountersDeleted != 1 {
			t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
		}
	})

	// Subtest (b): key remains
	t.Run("not_applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, _ := state.Encode(tombSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.counterStore.NextCmpDeleteError = store.ErrUnknownOutcome

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "gc_counter_unknown" {
			t.Fatalf("expected dropped gc_counter_unknown, got %s / %s", log.Result, log.DropReason)
		}
		stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
		if stRaw == nil {
			t.Fatal("expected state to be kept")
		}
		has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if !has99 {
			t.Fatal("expected entry 99 to be kept")
		}
	})
}

// U-GC-17: Like U-GC-05; CmpDelete returns error wrapping ErrPermanent+EACCES
// Assert: dropped, rados_permanent, level=error, entry kept
func TestU_GC_17(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.counterStore.NextCmpDeleteError = fmt.Errorf("%w: %w", store.ErrPermanent, syscall.EACCES)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" || log.DropReason != "rados_permanent" {
		t.Fatalf("expected dropped rados_permanent, got %s / %s", log.Result, log.DropReason)
	}
	if log.Level != "error" {
		t.Fatalf("expected level=error, got %s", log.Level)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
}

// U-GC-18: State active; Discover NOT_FOUND ErrorCode=-2002
// Assert: path bucket_deleted, committed; control DELETED, deleted_day=100; state bytes unchanged; counter unchanged; entry 99 deleted; bucket_marked_deleted=1
func TestU_GC_18(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

	log := env.worker.Process(context.Background(), j)
	if log.Path != "bucket_deleted" || log.Result != "committed" {
		t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
	}

	ctl, err := env.ctlStore.Read(context.Background(), j.Tenant, j.BucketInstance)
	if err != nil {
		t.Fatalf("Read control failed: %v", err)
	}
	if ctl.ReshardStatus != protocol.ControlStatusDeleted || ctl.DeletedDay != 100 {
		t.Fatalf("expected control DELETED, deleted_day=100, got status=%s day=%d", ctl.ReshardStatus, ctl.DeletedDay)
	}

	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if !bytes.Equal(stRaw, initRaw) {
		t.Fatal("expected state bytes unchanged")
	}
	cntVal, _, _ := env.counterStore.Read(context.Background(), cntOID, j.Key)
	if cntVal != 4 {
		t.Fatalf("expected counter unchanged (4), got %d", cntVal)
	}
	has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.BucketMarkedDeleted != 1 {
		t.Fatalf("expected bucket_marked_deleted=1, got %d", snap.BucketMarkedDeleted)
	}
}

// U-GC-19: Control DELETED pre-existing; then PURGED; each case run with Day=99 and Day=-1
// Assert: path bucket_deleted; 0 state Read; 0 counter Read; 0 Discover; entry 99 deleted when Day=99; 0 DeleteKey when Day=-1
func TestU_GC_19(t *testing.T) {
	statuses := []string{protocol.ControlStatusDeleted, protocol.ControlStatusPurged}
	days := []int64{99, -1}

	for _, status := range statuses {
		for _, day := range days {
			t.Run(fmt.Sprintf("%s_day_%d", status, day), func(t *testing.T) {
				env := newTestEnv(100*60 + 20)
				j := defaultJob(day)

				env.ctlStore.Set(j.Tenant, j.BucketInstance, &protocol.BucketControl{
					BucketName:    "mybucket",
					ReshardStatus: status,
					DeletedDay:    95,
					NumShards:     1,
				})
				env.ctlCache.Invalidate(j.Tenant, j.BucketInstance)

				schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
				if day == 99 {
					_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)
				}

				stateReadCalls := 0
				env.stateStore.ReadHook = func(n int, oid, key string) error {
					stateReadCalls++
					return nil
				}
				counterReadCalls := 0
				env.counterStore.ReadHook = func(n int, oid, key string) error {
					counterReadCalls++
					return nil
				}
				env.counterStore.ReadRawHook = func(n int, oid, key string) error {
					counterReadCalls++
					return nil
				}
				discoverCalled := false
				env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
					discoverCalled = true
					return env.trans.DefaultDiscoverResp, nil
				}
				deleteKeyCalls := 0
				env.schedStore.DeleteKeyHook = func(n int, oid, key string) error {
					deleteKeyCalls++
					return nil
				}

				log := env.worker.Process(context.Background(), j)
				if log.Path != "bucket_deleted" {
					t.Fatalf("expected path bucket_deleted, got %s", log.Path)
				}
				if stateReadCalls != 0 {
					t.Fatalf("expected 0 state Read, got %d", stateReadCalls)
				}
				if counterReadCalls != 0 {
					t.Fatalf("expected 0 counter Read, got %d", counterReadCalls)
				}
				if discoverCalled {
					t.Fatal("expected 0 Discover")
				}
				if day == 99 {
					has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
					if has99 {
						t.Fatal("expected entry 99 to be deleted when Day=99")
					}
				}
				if day == -1 {
					if deleteKeyCalls != 0 {
						t.Fatalf("expected 0 DeleteKey when Day=-1, got %d", deleteKeyCalls)
					}
				}
			})
		}
	}
}

// U-GC-20: MarkDeleted conflict: (a) store already DELETED; (b) store RESHARDING
// Assert: (a) committed bucket_deleted; (b) dropped, bucket_mark_conflict, entry kept
func TestU_GC_20(t *testing.T) {
	// (a) store already DELETED
	t.Run("already_deleted", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
		initRaw, _ := state.Encode(initSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
		env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

		env.ctlStore.NextMarkDeletedError = store.ErrCASConflict
		env.ctlStore.MarkDeletedHook = func(n int, tenant, bucketInstance string, day int64) error {
			env.ctlStore.Set(tenant, bucketInstance, &protocol.BucketControl{
				BucketName:    "mybucket",
				ReshardStatus: protocol.ControlStatusDeleted,
				DeletedDay:    100,
				NumShards:     1,
			})
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Path != "bucket_deleted" || log.Result != "committed" {
			t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
		}
	})

	// (b) store RESHARDING
	t.Run("resharding", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
		initRaw, _ := state.Encode(initSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
		env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

		env.ctlStore.NextMarkDeletedError = store.ErrCASConflict
		env.ctlStore.MarkDeletedHook = func(n int, tenant, bucketInstance string, day int64) error {
			env.ctlStore.Set(tenant, bucketInstance, &protocol.BucketControl{
				BucketName:    "mybucket",
				ReshardStatus: protocol.ControlStatusResharding,
				NumShards:     1,
			})
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "bucket_mark_conflict" {
			t.Fatalf("expected dropped bucket_mark_conflict, got %s / %s", log.Result, log.DropReason)
		}
		has99, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if !has99 {
			t.Fatal("expected entry 99 to be kept")
		}
	})
}

// U-GC-21: (a) control deleted from store before MarkDeleted; (b) MarkDeleted unknown + store DELETED; (c) unknown + store ACTIVE
// Assert: (a) dropped control_missing; (b) committed; (c) dropped bucket_mark_unknown
func TestU_GC_21(t *testing.T) {
	setup := func() (*testEnv, job.Job) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
		initRaw, _ := state.Encode(initSt)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
		env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket
		return env, j
	}

	// (a) control missing from store
	t.Run("control_missing", func(t *testing.T) {
		env, j := setup()
		env.ctlStore.NextMarkDeletedError = store.ErrObjectNotFound

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "control_missing" {
			t.Fatalf("expected dropped control_missing, got %s / %s", log.Result, log.DropReason)
		}
	})

	// (b) unknown + store DELETED
	t.Run("unknown_deleted", func(t *testing.T) {
		env, j := setup()
		env.ctlStore.NextMarkDeletedError = store.ErrUnknownOutcome
		env.ctlStore.MarkDeletedHook = func(n int, tenant, bucketInstance string, day int64) error {
			env.ctlStore.Set(tenant, bucketInstance, &protocol.BucketControl{
				BucketName:    "mybucket",
				ReshardStatus: protocol.ControlStatusDeleted,
				DeletedDay:    100,
				NumShards:     1,
			})
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Path != "bucket_deleted" || log.Result != "committed" {
			t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
		}
	})

	// (c) unknown + store ACTIVE
	t.Run("unknown_active", func(t *testing.T) {
		env, j := setup()
		env.ctlStore.NextMarkDeletedError = store.ErrUnknownOutcome

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "bucket_mark_unknown" {
			t.Fatalf("expected dropped bucket_mark_unknown, got %s / %s", log.Result, log.DropReason)
		}
	})
}

// U-GC-22: State PENDING expired lease (resume), Discover -2002
// Assert: path bucket_deleted; state PENDING retains exact bytes
func TestU_GC_22(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: 1, // expired
			Target:           "COLD",
			JobID:            job.NewJobID(),
		},
	}
	initRaw, _ := state.Encode(initSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

	log := env.worker.Process(context.Background(), j)
	if log.Path != "bucket_deleted" || log.Result != "committed" {
		t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
	}

	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if !bytes.Equal(stRaw, initRaw) {
		t.Fatal("expected state PENDING to retain exact original bytes")
	}
}

// U-GC-23: Tombstone next 99, last_cnt 10, I1 = 3, Discover -2002
// Assert: path bucket_deleted; 0 CmpDelete; state kept
func TestU_GC_23(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 3)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "bucket_deleted" || log.Result != "committed" {
		t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete calls")
	}
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected tombstone state to be kept")
	}
}

// U-GC-24: IDs [1,2]; GC deletes I1 then I2 conflict on ingress write; counters_deleted=1, GC metric unchanged per FIX_v1 section 5.3, section 6.2.
func TestU_GC_24(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     6,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 4)
	env.counterStore.Set(cntOID2, j.Key, 2)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		if n == 2 {
			env.counterStore.Set(cntOID2, j.Key, 3)
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "conflict" {
		t.Fatalf("expected path=gc, result=conflict, got path=%s result=%s", log.Path, log.Result)
	}
	if log.CountersDeleted != 1 {
		t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
	}
	if log.StateDeleted {
		t.Fatal("expected state_deleted=false")
	}
	if log.EntryDeleted {
		t.Fatal("expected entry_deleted=false")
	}

	// I1 absent
	_, hasI1, _ := env.counterStore.ReadRaw(context.Background(), cntOID1, j.Key)
	if hasI1 {
		t.Fatal("expected I1 to be deleted")
	}
	// I2 = 3
	v2, hasI2, _ := env.counterStore.Read(context.Background(), cntOID2, j.Key)
	if !hasI2 || v2 != 3 {
		t.Fatalf("expected I2=3, got has=%v val=%d", hasI2, v2)
	}

	// state bytes equal to initial tombstone
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}

	// entry 99 still present
	hasSched, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !hasSched {
		t.Fatal("expected entry 99 to remain")
	}

	if env.counterStore.CmpDeleteCalls() != 2 {
		t.Fatalf("expected CmpDeleteCalls==2, got %d", env.counterStore.CmpDeleteCalls())
	}
	if env.stateStore.CASDeleteCalls() != 0 {
		t.Fatalf("expected CASDeleteCalls==0, got %d", env.stateStore.CASDeleteCalls())
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterConflict != 1 {
		t.Fatalf("expected gc_counter_conflict=1, got %d", snap.GCCounterConflict)
	}
	if snap.GCCounterDeleted != 0 {
		t.Fatalf("expected gc_counter_deleted=0, got %d", snap.GCCounterDeleted)
	}
	if snap.GCStateDeleted != 0 {
		t.Fatalf("expected gc_state_deleted=0, got %d", snap.GCStateDeleted)
	}
}

// U-GC-25: IDs [1,2]; GC deletes both counters then state CASDelete fails transient; counters_deleted=2 per FIX_v1 section 5.3, section 6.2.
func TestU_GC_25(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     6,
	}
	tombRaw, _ := state.Encode(tombSt)
	_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw)

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 4)
	env.counterStore.Set(cntOID2, j.Key, 2)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID99, j.Key)

	env.stateStore.NextCASDeleteError = fmt.Errorf("%w: injected transient", store.ErrTransient)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" || log.DropReason != "state_write" {
		t.Fatalf("expected result=dropped, drop_reason=state_write, got result=%s drop_reason=%s", log.Result, log.DropReason)
	}
	if log.CountersDeleted != 2 {
		t.Fatalf("expected counters_deleted=2, got %d", log.CountersDeleted)
	}
	if log.StateDeleted {
		t.Fatal("expected state_deleted=false")
	}
	if log.EntryDeleted {
		t.Fatal("expected entry_deleted=false")
	}

	// I1, I2 absent
	_, hasI1, _ := env.counterStore.ReadRaw(context.Background(), cntOID1, j.Key)
	if hasI1 {
		t.Fatal("expected I1 to be deleted")
	}
	_, hasI2, _ := env.counterStore.ReadRaw(context.Background(), cntOID2, j.Key)
	if hasI2 {
		t.Fatal("expected I2 to be deleted")
	}

	// state bytes unchanged
	stRaw, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}

	// entry 99 still present
	hasSched, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !hasSched {
		t.Fatal("expected entry 99 to remain")
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterDeleted != 0 {
		t.Fatalf("expected gc_counter_deleted=0, got %d", snap.GCCounterDeleted)
	}
	if snap.GCStateDeleted != 0 {
		t.Fatalf("expected gc_state_deleted=0, got %d", snap.GCStateDeleted)
	}
}
