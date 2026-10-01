// Purpose: Unit tests for lifecycle coordination (U-LC-01..U-LC-04).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.1, section 5.2, section 6.4.
// Key Invariant: Verifies graceful shutdown, queue draining under grace, and Once single-pass execution.
// Boundary: In-memory tests using fake stores, transitioner, and clock.

package lifecycle

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-agent/internal/worker"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

// U-LC-01: Run; fake ListOIDs blocks until released; cancel sigCtx
// Run returns only after ListOIDs fake returns; running store ops = 0 when Run returns.
func TestU_LC_01(t *testing.T) {
	sigCtx, cancelSig := context.WithCancel(context.Background())
	defer cancelSig()

	var runningOps atomic.Int32
	listStarted := make(chan struct{})
	unblock := make(chan struct{})

	schedStore := store.NewFakeScheduleStore()
	schedStore.ListHook = func(n int) error {
		runningOps.Add(1)
		defer runningOps.Add(-1)
		select {
		case listStarted <- struct{}{}:
		default:
		}
		<-unblock
		return nil
	}

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:  100,
		SchedulerTickMs:  10000,
		CloseGraceMs:     0,
		SchedulePageSize: 10,
	}
	clk := clock.NewFakeClock(time.Unix(200, 0))
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()
	sched := scheduler.NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   nil,
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
	}

	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(sigCtx, d)
	}()

	<-listStarted

	cancelSig()

	// Ensure Run does not return while ListOIDs is blocked
	select {
	case <-runDone:
		t.Fatal("Run returned before ListOIDs was unblocked")
	case <-time.After(30 * time.Millisecond):
	}

	// Unblock ListOIDs
	close(unblock)

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("Run timed out after unblocking")
	}

	if ops := runningOps.Load(); ops != 0 {
		t.Fatalf("expected 0 running store ops, got %d", ops)
	}
}

// U-LC-02: Run; queue has job, transitioner slower than grace; cancel sigCtx
// job in grace is processed; grace expires -> TRANSITION gets canceled context -> deferred, PENDING kept; Run returns.
func TestU_LC_02(t *testing.T) {
	sigCtx, cancelSig := context.WithCancel(context.Background())
	defer cancelSig()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:        50,
		SchedulerTickMs:        60000,
		CloseGraceMs:           10000,
		LeaseMs:                60000,
		TransitionRpcTimeoutMs: 1000,
		TransitionMaxAttempts:  1,
		RetryBaseMs:            1,
		GCAfterDays:            1,
		GCSpreadDays:           1,
		Policy: policy.Policy{
			EWMAAlpha: 0.5,
			Tiers: []policy.Tier{
				{StorageClass: "STANDARD", MinScore: 1.0},
				{StorageClass: "COLD", MinScore: 0.25},
				{StorageClass: "GLACIER", MinScore: 0.0},
			},
			MaxEvalHorizonDays: 365,
		},
	}

	schedStore := store.NewFakeScheduleStore()
	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	ctlStore := store.NewFakeControlStore()
	ctlStore.Set("", "b1", &protocol.BucketControl{BucketName: "b1", ShardVersion: 0, NumShards: 1, ReshardStatus: "ACTIVE"})
	ctlCache := controlcache.New(ctlStore)

	trans := transition.NewFakeTransitioner()
	transStarted := make(chan struct{})
	trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		close(transStarted)
		<-ctx.Done() // Block until workerCtx is canceled when grace expires
		return tp.Response{Outcome: tp.OutcomeUnknown}, ctx.Err()
	}

	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	w := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w},
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
	}

	oidState := protocol.StateOID("", "b1", 0, 0)
	initSt := state.State{
		Generation:  1,
		Score:       0.0,
		LastEvalDay: 1,
		NextEvalDay: 2,
		LastCnt:     0,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	stateStore.Set(oidState, "k1", initRaw)

	// Insert job into queue
	j := job.Job{
		Day:            1,
		Tenant:         "",
		BucketInstance: "b1",
		ShardVersion:   0,
		Shard:          0,
		Key:            "k1",
	}
	if err := q.Push(context.Background(), j); err != nil {
		t.Fatalf("Push failed: %v", err)
	}

	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(sigCtx, d)
	}()

	// Wait for worker to start transition
	<-transStarted

	// Cancel signal
	cancelSig()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run timed out")
	}

	// Verify state has PENDING preserved
	raw, err := stateStore.Read(context.Background(), oidState, "k1")
	if err != nil || raw == nil {
		t.Fatalf("expected state with PENDING, got err=%v, raw=%v", err, raw)
	}
	st, err := state.Decode(raw)
	if err != nil || st.Pending == nil {
		t.Fatalf("expected PENDING to be kept, got %+v (err: %v)", st, err)
	}
	snap := metrics.Snapshot(0, 0)
	if snap.ResultDeferred != 1 {
		t.Fatalf("expected ResultDeferred=1, got %d", snap.ResultDeferred)
	}
}

// U-LC-03: Once with 3 entries: control missing (drop), PENDING with lease (defer_pending), entry in open day + IncludeOpenDay
// Once terminates; exactly 1 pass (passes=1); summary correct; all 3 entries kept.
func TestU_LC_03(t *testing.T) {
	nowSec := int64(150) // ds=60 -> day 2 (120..179)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:        50,
		CloseGraceMs:           0, // closed_day = DayIndex(150, 60) - 1 = 2 - 1 = 1. Day 1 closed, Day 2 open.
		LeaseMs:                3600000,
		DiscoverRpcTimeoutMs:   10000,
		TransitionRpcTimeoutMs: 10000,
		TransitionMaxAttempts:  3,
		RetryBaseMs:            1,
		RetryMaxMs:             5,
		Policy: policy.Policy{
			EWMAAlpha: 0.5,
			Tiers: []policy.Tier{
				{StorageClass: "STANDARD", MinScore: 1.0},
				{StorageClass: "COLD", MinScore: 0.25},
				{StorageClass: "GLACIER", MinScore: 0.0},
			},
			MaxEvalHorizonDays: 365,
		},
	}

	schedStore := store.NewFakeScheduleStore()
	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	ctlStore := store.NewFakeControlStore()
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()

	// 1. Entry 1: bucket "b_missing" -> control missing
	oid1, err := protocol.ScheduleOID(1, "", "b_missing", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID 1 failed: %v", err)
	}
	if err := schedStore.Insert(context.Background(), oid1, "k_ctl_missing"); err != nil {
		t.Fatalf("Insert oid1 failed: %v", err)
	}

	// 2. Entry 2: bucket "b_pending" -> PENDING with active lease
	ctlStore.Set("", "b_pending", &protocol.BucketControl{BucketName: "bp", ShardVersion: 0, NumShards: 1, ReshardStatus: "ACTIVE"})
	oid2, err := protocol.ScheduleOID(1, "", "b_pending", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID 2 failed: %v", err)
	}
	if err := schedStore.Insert(context.Background(), oid2, "k_pending"); err != nil {
		t.Fatalf("Insert oid2 failed: %v", err)
	}
	oidState2 := protocol.StateOID("", "b_pending", 0, 0)
	stPending := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 1,
		NextEvalDay: -1,
		Pending: &state.Pending{
			JobID:            "0123456789abcdef",
			Target:           "COLD",
			LeaseUntilUnixMs: uint64(nowSec*1000 + 3600000), // active lease
		},
	}
	raw2, err := state.Encode(stPending)
	if err != nil {
		t.Fatalf("Encode stPending failed: %v", err)
	}
	stateStore.Set(oidState2, "k_pending", raw2)

	// 3. Entry 3: day 2 (open day), bucket "b_open"
	ctlStore.Set("", "b_open", &protocol.BucketControl{BucketName: "bo", ShardVersion: 0, NumShards: 1, ReshardStatus: "ACTIVE"})
	oid3, err := protocol.ScheduleOID(2, "", "b_open", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID 3 failed: %v", err)
	}
	if err := schedStore.Insert(context.Background(), oid3, "k_open"); err != nil {
		t.Fatalf("Insert oid3 failed: %v", err)
	}

	w := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w},
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
	}

	sigCtx := context.Background()
	sel := scheduler.Selection{
		ClosedDay:      1,
		IncludeOpenDay: true,
	}

	var buf bytes.Buffer
	logger := observability.NewLogger(&buf)
	d.Log = logger

	summary, err := Once(sigCtx, d, sel)
	if err != nil {
		t.Fatalf("Once failed: %v", err)
	}

	if metrics.Snapshot(0, 0).Passes != 1 {
		t.Fatalf("expected passes=1, got %d", metrics.Snapshot(0, 0).Passes)
	}

	has1, err := schedStore.HasKey(context.Background(), oid1, "k_ctl_missing")
	if err != nil {
		t.Fatalf("HasKey oid1 failed: %v", err)
	}
	has2, err := schedStore.HasKey(context.Background(), oid2, "k_pending")
	if err != nil {
		t.Fatalf("HasKey oid2 failed: %v", err)
	}
	has3, err := schedStore.HasKey(context.Background(), oid3, "k_open")
	if err != nil {
		t.Fatalf("HasKey oid3 failed: %v", err)
	}

	if !has1 || !has2 || !has3 {
		t.Fatalf("expected all 3 entries to remain, got has1=%v, has2=%v, has3=%v", has1, has2, has3)
	}
	if summary.Dropped != 1 || summary.Deferred != 1 || summary.Committed != 1 {
		t.Fatalf("unexpected summary: %+v\nlogs:\n%s", summary, buf.String())
	}
}

// U-LC-04: Once with same K in 3 closed days (D=1, 2, 3; ClosedDay=3)
// Terminates after 1 pass; at least the entry with smallest day (D=1) processed; no jobs of K run in parallel.
func TestU_LC_04(t *testing.T) {
	nowSec := int64(300)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:        100,
		CloseGraceMs:           0,
		DiscoverRpcTimeoutMs:   10000,
		TransitionRpcTimeoutMs: 10000,
		TransitionMaxAttempts:  3,
		RetryBaseMs:            1,
		RetryMaxMs:             5,
		Policy: policy.Policy{
			EWMAAlpha: 0.5,
			Tiers: []policy.Tier{
				{StorageClass: "STANDARD", MinScore: 1.0},
				{StorageClass: "COLD", MinScore: 0.25},
				{StorageClass: "GLACIER", MinScore: 0.0},
			},
			MaxEvalHorizonDays: 365,
		},
	}

	schedStore := store.NewFakeScheduleStore()
	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	ctlStore := store.NewFakeControlStore()
	ctlStore.Set("", "b1", &protocol.BucketControl{BucketName: "b1", ShardVersion: 0, NumShards: 1, ReshardStatus: "ACTIVE"})
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()

	var mu sync.Mutex
	currentConcurrent := 0
	maxConcurrent := 0

	trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		mu.Lock()
		currentConcurrent++
		if currentConcurrent > maxConcurrent {
			maxConcurrent = currentConcurrent
		}
		mu.Unlock()

		time.Sleep(20 * time.Millisecond)

		mu.Lock()
		currentConcurrent--
		mu.Unlock()

		resp := trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	oid1, err := protocol.ScheduleOID(1, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID 1 failed: %v", err)
	}
	oid2, err := protocol.ScheduleOID(2, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID 2 failed: %v", err)
	}
	oid3, err := protocol.ScheduleOID(3, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID 3 failed: %v", err)
	}

	if err := schedStore.Insert(context.Background(), oid1, "k_same"); err != nil {
		t.Fatalf("Insert oid1 failed: %v", err)
	}
	if err := schedStore.Insert(context.Background(), oid2, "k_same"); err != nil {
		t.Fatalf("Insert oid2 failed: %v", err)
	}
	if err := schedStore.Insert(context.Background(), oid3, "k_same"); err != nil {
		t.Fatalf("Insert oid3 failed: %v", err)
	}

	cntOID := protocol.CounterOID("", "b1", 0, 1, 0)
	counterStore.Set(cntOID, "k_same", 5)

	// 2 workers
	w0 := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
	w1 := worker.NewWorker(1, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w0, w1},
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
	}

	sigCtx := context.Background()
	sel := scheduler.Selection{ClosedDay: 3}

	summary, err := Once(sigCtx, d, sel)
	if err != nil {
		t.Fatalf("Once failed: %v", err)
	}

	if maxConcurrent != 1 {
		t.Fatalf("expected maxConcurrent == 1, got %d", maxConcurrent)
	}
	if metrics.Snapshot(0, 0).Passes != 1 {
		t.Fatalf("expected 1 pass, got %d", metrics.Snapshot(0, 0).Passes)
	}

	// At least entry D=1 was processed and removed
	has1, err := schedStore.HasKey(context.Background(), oid1, "k_same")
	if err != nil {
		t.Fatalf("HasKey oid1 failed: %v", err)
	}
	if has1 {
		t.Fatal("expected entry D=1 to be processed and removed")
	}

	if summary.Jobs < 1 {
		t.Fatalf("expected at least 1 job processed, got %d", summary.Jobs)
	}
}
