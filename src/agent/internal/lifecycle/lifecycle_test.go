// Purpose: Unit tests for lifecycle coordination (U-LC-01..U-LC-04).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.1, section 5.2, section 6.4; docs/PLANS/agent/FIX_v3.md §7.1.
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

// overlapProbe measures job windows of one key: enter at the job's counter snapshot read, exit at its schedule
// DeleteKey. Hooks of the fakes run outside the fakes' mutexes.
type overlapProbe struct {
	mu            sync.Mutex
	cur, max      int
	enters, exits int
	negative      bool
	overlap       chan struct{}
	overlapOnce   sync.Once
}

func newOverlapProbe() *overlapProbe { return &overlapProbe{overlap: make(chan struct{})} }

func (p *overlapProbe) enter() {
	p.mu.Lock()
	p.cur++
	p.enters++
	if p.cur > p.max {
		p.max = p.cur
	}
	if p.cur >= 2 {
		p.overlapOnce.Do(func() { close(p.overlap) })
	}
	p.mu.Unlock()
	select { // give a concurrent job of the same key a deterministic chance to overlap
	case <-p.overlap:
	case <-time.After(300 * time.Millisecond):
	}
}

func (p *overlapProbe) exit() {
	p.mu.Lock()
	p.cur--
	p.exits++
	if p.cur < 0 {
		p.negative = true
	}
	p.mu.Unlock()
}

// U-LC-04: Once with same K in 3 closed days (D=1, 2, 3; ClosedDay=3).
// Subtest 1 (scheduler_serializes_key): No concurrent jobs of same key run in parallel.
// Subtest 2 (probe_detects_overlap): Sensitivity test verifying that the probe detects overlap
// when two jobs run directly in parallel; fails if hooks are serialized under a shared mutex.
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

	t.Run("scheduler_serializes_key", func(t *testing.T) {
		probe := newOverlapProbe()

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

		counterStore.ReadRawHook = func(n int, oid, key string) error {
			if key == "k_same" {
				probe.enter()
			}
			return nil
		}
		schedStore.DeleteKeyHook = func(n int, oid, key string) error {
			if key == "k_same" {
				probe.exit()
			}
			return nil
		}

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

		if probe.max != 1 {
			t.Fatalf("expected probe.max == 1, got %d", probe.max)
		}
		if probe.enters < 1 {
			t.Fatalf("expected probe.enters >= 1, got %d", probe.enters)
		}
		if probe.enters != probe.exits {
			t.Fatalf("expected probe.enters == probe.exits (%d vs %d)", probe.enters, probe.exits)
		}
		if probe.negative {
			t.Fatal("expected !probe.negative")
		}
		if probe.cur != 0 {
			t.Fatalf("expected probe.cur == 0, got %d", probe.cur)
		}
		if metrics.Snapshot(0, 0).Passes != 1 {
			t.Fatalf("expected 1 pass, got %d", metrics.Snapshot(0, 0).Passes)
		}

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
	})

	t.Run("probe_detects_overlap", func(t *testing.T) {
		probe := newOverlapProbe()

		schedStore := store.NewFakeScheduleStore()
		stateStore := store.NewFakeStateStore()
		counterStore := store.NewFakeCounterStore()
		ctlStore := store.NewFakeControlStore()
		ctlStore.Set("", "b1", &protocol.BucketControl{BucketName: "b1", ShardVersion: 0, NumShards: 1, ReshardStatus: "ACTIVE"})
		ctlCache := controlcache.New(ctlStore)
		trans := transition.NewFakeTransitioner()
		metrics := observability.NewMetrics()
		inf := inflight.NewSet()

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

		counterStore.ReadRawHook = func(n int, oid, key string) error {
			if key == "k_same" {
				probe.enter()
			}
			return nil
		}
		schedStore.DeleteKeyHook = func(n int, oid, key string) error {
			if key == "k_same" {
				probe.exit()
			}
			return nil
		}

		w0 := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
		w1 := worker.NewWorker(1, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)

		j1 := job.Job{Day: 1, Tenant: "", BucketInstance: "b1", ShardVersion: 0, Shard: 0, Key: "k_same"}
		j2 := job.Job{Day: 2, Tenant: "", BucketInstance: "b1", ShardVersion: 0, Shard: 0, Key: "k_same"}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			w0.Process(context.Background(), j1)
		}()
		go func() {
			defer wg.Done()
			w1.Process(context.Background(), j2)
		}()
		wg.Wait()

		if probe.max != 2 {
			t.Fatalf("expected probe.max == 2, got %d", probe.max)
		}
	})
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeBuffer) Count(sep []byte) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Count(s.buf.Bytes(), sep)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

// U-WO-23: Once with lane size 1, capacity 1: 3 transition jobs and 2 recalc jobs -> summary Jobs=5, Committed=5; max concurrent TRANSITION = 1; 5 logs
func TestU_WO_23(t *testing.T) {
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
		TransitionLaneSize:     1,
		TransitionLaneCapacity: 1,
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

	safeBuf := &safeBuffer{}
	logger := observability.NewLogger(safeBuf)

	var curTransitions atomic.Int64
	var maxTransitions atomic.Int64
	trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		c := curTransitions.Add(1)
		defer curTransitions.Add(-1)
		for {
			m := maxTransitions.Load()
			if c > m {
				if maxTransitions.CompareAndSwap(m, c) {
					break
				}
			} else {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		resp := trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	schedOID, _ := protocol.ScheduleOID(3, "", "b1", 0, 0)
	oidState := protocol.StateOID("", "b1", 0, 0)

	// 3 transition jobs: t1, t2, t3
	for _, key := range []string{"t1", "t2", "t3"} {
		st := state.State{Generation: 1, Score: 2.0, LastEvalDay: 1, NextEvalDay: 3, LastCnt: 4}
		raw, _ := state.Encode(st)
		_ = stateStore.CAS(context.Background(), oidState, key, nil, raw)
		_ = schedStore.Insert(context.Background(), schedOID, key)
	}

	// 2 recalc jobs: r1, r2
	for _, key := range []string{"r1", "r2"} {
		st := state.State{Generation: 1, Score: 2.0, LastEvalDay: 2, NextEvalDay: 3, LastCnt: 2}
		raw, _ := state.Encode(st)
		_ = stateStore.CAS(context.Background(), oidState, key, nil, raw)
		_ = schedStore.Insert(context.Background(), schedOID, key)
		cntOID := protocol.CounterOID("", "b1", 0, 1, 0)
		counterStore.Set(cntOID, key, 4)
	}

	lane := worker.NewTransitionLane(1, 1, metrics)
	w0 := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, logger)
	w1 := worker.NewWorker(1, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, logger)
	w0.SetTransitionLane(lane)
	w1.SetTransitionLane(lane)

	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, logger)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w0, w1},
		Lane:      lane,
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
		Log:       logger,
	}

	sigCtx := context.Background()
	sel := scheduler.Selection{ClosedDay: 3}

	summary, err := Once(sigCtx, d, sel)
	if err != nil {
		t.Fatalf("Once failed: %v", err)
	}

	if summary.Jobs != 5 {
		t.Fatalf("expected 5 jobs, got %d", summary.Jobs)
	}
	if summary.Committed != 5 {
		t.Fatalf("expected 5 committed, got %d", summary.Committed)
	}
	if maxTransitions.Load() != 1 {
		t.Fatalf("expected maxTransitions == 1, got %d", maxTransitions.Load())
	}

	numLogs := safeBuf.Count([]byte("\n"))
	if numLogs != 5 {
		t.Fatalf("expected 5 logs, got %d", numLogs)
	}
}

// U-WO-24: Run: TRANSITION running is blocked and 1 task waiting; stop signal; grace expires ->
// TRANSITION receives ctx cancel -> deferred, PENDING kept; waiting task drops transition_lane_canceled without CAS1;
// all goroutines exit; exactly 1 log per job
func TestU_WO_24(t *testing.T) {
	nowSec := int64(300)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:        50,
		CloseGraceMs:           0,
		SchedulerTickMs:        100000,
		DiscoverRpcTimeoutMs:   10000,
		TransitionRpcTimeoutMs: 10000,
		TransitionMaxAttempts:  1,
		RetryBaseMs:            1,
		RetryMaxMs:             5,
		TransitionLaneSize:     1,
		TransitionLaneCapacity: 1,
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

	safeBuf := &safeBuffer{}
	logger := observability.NewLogger(safeBuf)

	oidState := protocol.StateOID("", "b1", 0, 0)
	st1 := state.State{Generation: 1, Score: 2.0, LastEvalDay: 1, NextEvalDay: 3, LastCnt: 4}
	raw1, _ := state.Encode(st1)
	_ = stateStore.CAS(context.Background(), oidState, "k_trans1", nil, raw1)

	st2 := state.State{Generation: 1, Score: 2.0, LastEvalDay: 1, NextEvalDay: 3, LastCnt: 4}
	raw2, _ := state.Encode(st2)
	_ = stateStore.CAS(context.Background(), oidState, "k_trans2", nil, raw2)

	var cas1CountJ2 atomic.Int32
	stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
		if key == "k_trans2" {
			st, err := state.Decode(next)
			if err == nil && st.Pending != nil {
				cas1CountJ2.Add(1)
			}
		}
		return nil
	}

	j1Running := make(chan struct{})
	trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == "k_trans1" {
			close(j1Running)
			<-ctx.Done()
			return tp.Response{}, ctx.Err()
		}
		resp := trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	_ = q.Push(context.Background(), job.Job{Day: 3, Tenant: "", BucketInstance: "b1", ShardVersion: 0, Shard: 0, Key: "k_trans1"})
	_ = q.Push(context.Background(), job.Job{Day: 3, Tenant: "", BucketInstance: "b1", ShardVersion: 0, Shard: 0, Key: "k_trans2"})

	lane := worker.NewTransitionLane(1, 1, metrics)
	w0 := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, logger)
	w0.SetTransitionLane(lane)

	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, logger)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w0},
		Lane:      lane,
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
		Log:       logger,
	}

	sigCtx, cancelSig := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- Run(sigCtx, d)
	}()

	select {
	case <-j1Running:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for j1 to enter TransitionFunc")
	}

	// Stop signal while j1 is in transition and j2 is in lane
	cancelSig()

	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run timed out on shutdown")
	}

	if cas1CountJ2.Load() != 0 {
		t.Fatalf("expected 0 CAS1 calls for j2, got %d", cas1CountJ2.Load())
	}

	// Verify j1's PENDING is kept
	rawJ1, err := stateStore.Read(context.Background(), oidState, "k_trans1")
	if err != nil {
		t.Fatalf("stateStore.Read j1 failed: %v", err)
	}
	stJ1, err := state.Decode(rawJ1)
	if err != nil {
		t.Fatalf("state.Decode j1 failed: %v", err)
	}
	if stJ1.Pending == nil {
		t.Fatal("expected j1 PENDING to be kept")
	}

	// Verify exactly 2 logs
	numLogs := safeBuf.Count([]byte("\n"))
	if numLogs != 2 {
		t.Fatalf("expected 2 logs, got %d. Logs:\n%s", numLogs, safeBuf.String())
	}
}
