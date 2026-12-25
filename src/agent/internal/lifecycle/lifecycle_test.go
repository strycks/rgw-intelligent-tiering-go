// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for lifecycle coordination (U-LC-01..U-LC-04), the dropped-log summary (U-AB-26..U-AB-28), and reaper shutdown (U-SS-17).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.1, section 5.2, section 6.4; docs/PLANS/agent/FIX_v3.md §7.1; docs/PLANS/worker-v1/FIX_v2.md §2.2; docs/PLANS/agent-backoff/PLAN_v1.md §7.3, §9.1; docs/PLANS/agent-backoff/FIX_v1.md §3.4; docs/PLANS/agent-backoff/FIX_v3.md §3.2; docs/PLANS/sched-scale/PLAN_v1.md §6.4; docs/PLANS/sched-scale/FIX_v1.md §3.5.
// Key Invariant: Verifies graceful shutdown, queue draining under grace, Once single-pass execution, and SSI6: Lifecycle integration and clean shutdown.
// Boundary: In-memory tests using fake stores, transitioner, and clock; full-stack lifecycle harness test with store, queue, scheduler, and worker.

package lifecycle

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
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

func (s *safeBuffer) Bytes() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.buf.Bytes()...)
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

	var rawCAS1_J1 []byte
	var claimJ1 *state.State
	var claimMu sync.Mutex
	var casCallsJ2 atomic.Int32
	var casDeleteCallsJ2 atomic.Int32
	stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
		if key == "k_trans1" {
			claimMu.Lock()
			if rawCAS1_J1 == nil {
				rawCAS1_J1 = append([]byte(nil), next...)
				if st, err := state.Decode(next); err == nil {
					claimJ1 = &st
				}
			}
			claimMu.Unlock()
		}
		if key == "k_trans2" {
			casCallsJ2.Add(1)
		}
		return nil
	}
	stateStore.CASDeleteHook = func(n int, oid, key string, cur []byte) error {
		if key == "k_trans2" {
			casDeleteCallsJ2.Add(1)
		}
		return nil
	}

	var insertCallsJ2 atomic.Int32
	var deleteKeyCallsJ2 atomic.Int32
	schedStore.InsertHook = func(n int, oid, key string) error {
		if key == "k_trans2" {
			insertCallsJ2.Add(1)
		}
		return nil
	}
	schedStore.DeleteKeyHook = func(n int, oid, key string) error {
		if key == "k_trans2" {
			deleteKeyCallsJ2.Add(1)
		}
		return nil
	}

	var transitionCallsJ2 atomic.Int32
	var capturedTransitionReqJ1 tp.Request
	var transReqMu sync.Mutex

	j1Running := make(chan struct{})
	trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == "k_trans1" {
			transReqMu.Lock()
			capturedTransitionReqJ1 = req
			transReqMu.Unlock()
			close(j1Running)
			<-ctx.Done()
			return tp.Response{}, ctx.Err()
		}
		if string(req.Key) == "k_trans2" {
			transitionCallsJ2.Add(1)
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

	// Barrier: wait until metrics has transition_lane_queued = 1 and transition_lane_active = 1
	barrierDeadline := time.Now().Add(2 * time.Second)
	for {
		snap := metrics.Snapshot(0, 0)
		if snap.TransitionLaneActive == 1 && snap.TransitionLaneQueued == 1 {
			break
		}
		if time.Now().After(barrierDeadline) {
			t.Fatalf("timed out waiting for lane active=1 and queued=1 (snap: active=%d queued=%d)",
				snap.TransitionLaneActive, snap.TransitionLaneQueued)
		}
		time.Sleep(5 * time.Millisecond)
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

	lane.Wait()

	// Parse logs: exactly 2 job logs, one per key_hex
	scanner := bufio.NewScanner(bytes.NewReader(safeBuf.Bytes()))
	jobLogs := make(map[string]map[string]any)
	totalJobLogs := 0
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil {
			t.Fatalf("failed to parse log line %q: %v", string(line), err)
		}
		if m["event"] == "job" {
			totalJobLogs++
			kHex, _ := m["key_hex"].(string)
			if _, exists := jobLogs[kHex]; exists {
				t.Fatalf("duplicate job log for key_hex %s", kHex)
			}
			jobLogs[kHex] = m
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner error: %v", err)
	}
	if totalJobLogs != 2 {
		t.Fatalf("expected total job logs == 2, got %d", totalJobLogs)
	}

	hex1 := hex.EncodeToString([]byte("k_trans1"))
	hex2 := hex.EncodeToString([]byte("k_trans2"))

	if len(jobLogs) != 2 {
		t.Fatalf("expected exactly 2 job logs, got %d. Logs:\n%s", len(jobLogs), safeBuf.String())
	}

	log1, ok1 := jobLogs[hex1]
	if !ok1 {
		t.Fatalf("expected job log for k_trans1 (hex %s)", hex1)
	}
	if log1["path"] != "transition" || log1["result"] != "deferred" || log1["transition_outcome"] != "UNKNOWN" || log1["lease_requeued"] != false {
		t.Fatalf("job 1 log mismatch: path=%v result=%v outcome=%v requeued=%v",
			log1["path"], log1["result"], log1["transition_outcome"], log1["lease_requeued"])
	}

	log2, ok2 := jobLogs[hex2]
	if !ok2 {
		t.Fatalf("expected job log for k_trans2 (hex %s)", hex2)
	}
	if log2["result"] != "dropped" || log2["drop_reason"] != "transition_lane_canceled" {
		t.Fatalf("job 2 log mismatch: result=%v drop_reason=%v", log2["result"], log2["drop_reason"])
	}
	if outcome2, ok := log2["transition_outcome"]; ok && outcome2 != "" {
		t.Fatalf("job 2 transition_outcome expected \"\", got %v", outcome2)
	}

	// Job 1 assertions
	rawJ1, err := stateStore.Read(context.Background(), oidState, "k_trans1")
	if err != nil {
		t.Fatalf("stateStore.Read j1 failed: %v", err)
	}
	claimMu.Lock()
	if !bytes.Equal(rawJ1, rawCAS1_J1) {
		t.Fatal("expected j1 raw state byte-identical to raw CAS1")
	}
	transReqMu.Lock()
	if capturedTransitionReqJ1.JobID != claimJ1.Pending.JobID {
		t.Fatalf("expected j1 TRANSITION req JobID %s, got %s", claimJ1.Pending.JobID, capturedTransitionReqJ1.JobID)
	}
	transReqMu.Unlock()
	claimMu.Unlock()

	// Job 2 assertions
	if casCallsJ2.Load() != 0 {
		t.Fatalf("expected 0 CAS calls for j2, got %d", casCallsJ2.Load())
	}
	if casDeleteCallsJ2.Load() != 0 {
		t.Fatalf("expected 0 CASDelete calls for j2, got %d", casDeleteCallsJ2.Load())
	}
	rawJ2, err := stateStore.Read(context.Background(), oidState, "k_trans2")
	if err != nil {
		t.Fatalf("stateStore.Read j2 failed: %v", err)
	}
	if !bytes.Equal(rawJ2, raw2) {
		t.Fatal("expected j2 raw state byte-identical to raw2")
	}
	if insertCallsJ2.Load() != 0 {
		t.Fatalf("expected 0 schedule Insert calls for j2, got %d", insertCallsJ2.Load())
	}
	if deleteKeyCallsJ2.Load() != 0 {
		t.Fatalf("expected 0 schedule DeleteKey calls for j2, got %d", deleteKeyCallsJ2.Load())
	}
	if transitionCallsJ2.Load() != 0 {
		t.Fatalf("expected 0 TRANSITION calls for j2, got %d", transitionCallsJ2.Load())
	}
}

// U-AB-26: Run with DropLog full 1, interval 1 hour, fake transitioner: 5 jobs dropped for same reason and 2 jobs committed -> stdout has exactly 1 job dropped line, 2 job committed lines, 1 drop_summary line {logged 1, suppressed 4} after all job lines; job_log_suppressed=4.
func TestU_AB_26(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(300, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:        1000,
		SchedulerTickMs:        3600000,
		CloseGraceMs:           0,
		SchedulePageSize:       100,
		DiscoverRpcTimeoutMs:   10000,
		TransitionRpcTimeoutMs: 10000,
		TransitionMaxAttempts:  3,
		RetryBaseMs:            1,
		RetryMaxMs:             5,
		TransitionLaneSize:     0,
		TransitionLaneCapacity: 0,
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
	q := queue.NewChannelQueue(50)
	inf := inflight.NewSet()

	schedOID, err := protocol.ScheduleOID(3, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID failed: %v", err)
	}
	oidState := protocol.StateOID("", "b1", 0, 0)

	// Two committed keys r1, r2: matches "recalc" fixture of TestU_WO_23
	for _, key := range []string{"r1", "r2"} {
		st := state.State{Generation: 1, Score: 2.0, LastEvalDay: 2, NextEvalDay: 3, LastCnt: 2}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := stateStore.CAS(context.Background(), oidState, key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		if err := schedStore.Insert(context.Background(), schedOID, key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		cntOID := protocol.CounterOID("", "b1", 0, 1, 0)
		counterStore.Set(cntOID, key, 4)
	}

	// Five dropped keys d1..d5: decode error -> state_corrupt
	for _, key := range []string{"d1", "d2", "d3", "d4", "d5"} {
		stateStore.Set(oidState, key, []byte("x"))
		if err := schedStore.Insert(context.Background(), schedOID, key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
	}

	w := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	var out safeBuffer
	logger := observability.NewLogger(&out)
	dropLog := observability.NewDropLogLimiter(3600000, 1, metrics)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w},
		Lane:      nil,
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
		Log:       logger,
		DropLog:   dropLog,
	}

	sigCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- Run(sigCtx, d)
	}()

	// Poll (real time, every 10 ms, up to 5 s) until metrics.Snapshot(0, 0) has ResultCommitted == 2 and ResultDropped == 5; timeout -> t.Fatalf.
	deadline := time.Now().Add(5 * time.Second)
	for {
		snap := metrics.Snapshot(0, 0)
		if snap.ResultCommitted == 2 && snap.ResultDropped == 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for committed=2, dropped=5 (snap: committed=%d, dropped=%d)", snap.ResultCommitted, snap.ResultDropped)
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()

	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run timed out after cancel")
	}

	// Assertion (every stdout line parses as JSON, preserving line index):
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	type indexedLog struct {
		lineIdx int
		data    map[string]any
	}
	var jobLogs []indexedLog
	var summaryLogs []indexedLog

	for i, l := range lines {
		trimmed := strings.TrimSpace(l)
		if trimmed == "" {
			continue
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			t.Fatalf("line %d unmarshal failed: %v, text: %s", i, err, trimmed)
		}
		ev, _ := parsed["event"].(string)
		if ev == "job" {
			jobLogs = append(jobLogs, indexedLog{lineIdx: i, data: parsed})
		} else if ev == "drop_summary" {
			summaryLogs = append(summaryLogs, indexedLog{lineIdx: i, data: parsed})
		}
	}

	// 1. Event = job lines: exactly 3.
	if len(jobLogs) != 3 {
		t.Fatalf("expected exactly 3 job log lines, got %d", len(jobLogs))
	}
	var droppedCount int
	var committedKeys []string
	maxJobLineIdx := -1
	for _, jl := range jobLogs {
		if jl.lineIdx > maxJobLineIdx {
			maxJobLineIdx = jl.lineIdx
		}
		res, _ := jl.data["result"].(string)
		if res == "dropped" {
			droppedCount++
			if dr, _ := jl.data["drop_reason"].(string); dr != "state_corrupt" {
				t.Fatalf("expected dropped job drop_reason=state_corrupt, got %s", dr)
			}
		} else if res == "committed" {
			kHex, _ := jl.data["key_hex"].(string)
			committedKeys = append(committedKeys, kHex)
		}
	}
	if droppedCount != 1 {
		t.Fatalf("expected exactly 1 dropped job log line, got %d", droppedCount)
	}
	expectedHexR1 := hex.EncodeToString([]byte("r1"))
	expectedHexR2 := hex.EncodeToString([]byte("r2"))
	if len(committedKeys) != 2 {
		t.Fatalf("expected 2 committed job log lines, got %d", len(committedKeys))
	}
	if !((committedKeys[0] == expectedHexR1 && committedKeys[1] == expectedHexR2) ||
		(committedKeys[0] == expectedHexR2 && committedKeys[1] == expectedHexR1)) {
		t.Fatalf("expected committed key_hex [%s, %s], got %v", expectedHexR1, expectedHexR2, committedKeys)
	}

	// 2. Event = drop_summary line: exactly 1, drop_reason = state_corrupt, interval_ms = 3600000, logged = 1, suppressed = 4;
	// its line index is greater than all job line indices.
	if len(summaryLogs) != 1 {
		t.Fatalf("expected exactly 1 drop_summary line, got %d", len(summaryLogs))
	}
	sumData := summaryLogs[0].data
	if dr, _ := sumData["drop_reason"].(string); dr != "state_corrupt" {
		t.Fatalf("expected summary drop_reason=state_corrupt, got %s", dr)
	}
	if intMs, _ := sumData["interval_ms"].(float64); int64(intMs) != 3600000 {
		t.Fatalf("expected summary interval_ms=3600000, got %v", sumData["interval_ms"])
	}
	if logged, _ := sumData["logged"].(float64); uint64(logged) != 1 {
		t.Fatalf("expected summary logged=1, got %v", sumData["logged"])
	}
	if suppressed, _ := sumData["suppressed"].(float64); uint64(suppressed) != 4 {
		t.Fatalf("expected summary suppressed=4, got %v", sumData["suppressed"])
	}
	if summaryLogs[0].lineIdx <= maxJobLineIdx {
		t.Fatalf("expected drop_summary line index (%d) > max job line index (%d)", summaryLogs[0].lineIdx, maxJobLineIdx)
	}

	// 3. metrics.Snapshot(0, 0).JobLogSuppressed == 4
	if snap := metrics.Snapshot(0, 0); snap.JobLogSuppressed != 4 {
		t.Fatalf("expected JobLogSuppressed=4, got %d", snap.JobLogSuppressed)
	}
}

// U-AB-27: Run with DropLog full 1, interval 100 ms (real time), 50 dropped jobs spread over ~500 ms:
// total logged+suppressed across all drop_summary = 50; total logged = number of job dropped lines on stdout;
// all drop_summary have logged <= 1; before stopping Run there are >= 2 drop_summary lines (periodic flush).
func TestU_AB_27(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(200, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs: 1000,
		SchedulerTickMs: 3600000,
		CloseGraceMs:    0,
		Policy: policy.Policy{
			EWMAAlpha:          0.5,
			MaxEvalHorizonDays: 365,
		},
	}

	schedStore := store.NewFakeScheduleStore()
	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	ctlStore := store.NewFakeControlStore() // empty -> drops control_missing
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()
	q := queue.NewChannelQueue(64)
	inf := inflight.NewSet()
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	w := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)

	var out safeBuffer
	logger := observability.NewLogger(&out)
	dropLog := observability.NewDropLogLimiter(100, 1, metrics)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w},
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
		Log:       logger,
		DropLog:   dropLog,
	}

	sigCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- Run(sigCtx, d)
	}()

	for i := 0; i < 50; i++ {
		j := job.Job{
			Day:            1,
			Tenant:         "",
			BucketInstance: "b_missing",
			ShardVersion:   0,
			Shard:          0,
			Key:            fmt.Sprintf("d%02d", i),
		}
		if err := q.Push(context.Background(), j); err != nil {
			t.Fatalf("push job %d failed: %v", i, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		snap := metrics.Snapshot(0, 0)
		if snap.ResultDropped == 50 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 50 dropped jobs (got %d)", snap.ResultDropped)
		}
		time.Sleep(10 * time.Millisecond)
	}

	time.Sleep(250 * time.Millisecond)
	pre := out.String()

	cancel()

	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run timed out after cancel")
	}

	// Assertion 4: In pre (before cancel): drop_summary line count >= 2
	preSummaryCount := 0
	for _, l := range strings.Split(strings.TrimSpace(pre), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["event"] == "drop_summary" {
			preSummaryCount++
		}
	}
	if preSummaryCount < 2 {
		t.Fatalf("expected at least 2 drop_summary lines in pre (periodic flush), got %d", preSummaryCount)
	}

	// Parse entire stdout
	allLines := strings.Split(strings.TrimSpace(out.String()), "\n")
	jobDropControlMissingCount := 0
	var sumLogged uint64
	var sumSuppressed uint64

	for _, l := range allLines {
		trimmed := strings.TrimSpace(l)
		if trimmed == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(trimmed), &m); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		ev, _ := m["event"].(string)
		if ev == "job" {
			dr, _ := m["drop_reason"].(string)
			if dr == "control_missing" {
				jobDropControlMissingCount++
			}
		} else if ev == "drop_summary" {
			dr, _ := m["drop_reason"].(string)
			if dr == "control_missing" {
				logged := uint64(m["logged"].(float64))
				suppressed := uint64(m["suppressed"].(float64))
				intMs := int64(m["interval_ms"].(float64))

				// Assertion 3: All those drop_summary lines have logged <= 1 and interval_ms = 100
				if logged > 1 {
					t.Fatalf("expected logged <= 1, got %d", logged)
				}
				if intMs != 100 {
					t.Fatalf("expected interval_ms == 100, got %d", intMs)
				}

				sumLogged += logged
				sumSuppressed += suppressed
			}
		}
	}

	// Assertion 1: Across entire stdout: sum(logged + suppressed) of all drop_summary lines with drop_reason = control_missing == 50.
	if sumLogged+sumSuppressed != 50 {
		t.Fatalf("expected sum(logged + suppressed) == 50, got %d", sumLogged+sumSuppressed)
	}

	// Assertion 2: sum(logged) of those lines == number of event = job lines with drop_reason = control_missing.
	if int(sumLogged) != jobDropControlMissingCount {
		t.Fatalf("expected sumLogged (%d) == jobDropControlMissingCount (%d)", sumLogged, jobDropControlMissingCount)
	}

	// Assertion 5: JobLogSuppressed = Σ suppressed.
	if snap := metrics.Snapshot(0, 0); snap.JobLogSuppressed != sumSuppressed {
		t.Fatalf("expected JobLogSuppressed == %d, got %d", sumSuppressed, snap.JobLogSuppressed)
	}
}

// U-AB-28: Once with non-nil Deps.DropLog: all dropped jobs have job log lines, no drop_summary line.
func TestU_AB_28(t *testing.T) {
	nowSec := int64(150)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs: 50,
		CloseGraceMs:    0,
		Policy: policy.Policy{
			EWMAAlpha:          0.5,
			MaxEvalHorizonDays: 365,
		},
	}

	schedStore := store.NewFakeScheduleStore()
	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	ctlStore := store.NewFakeControlStore() // empty -> drops control_missing
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()
	q := queue.NewChannelQueue(20)
	inf := inflight.NewSet()

	// Insert 10 schedule entries
	oid, err := protocol.ScheduleOID(1, "", "b_missing", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID failed: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := schedStore.Insert(context.Background(), oid, fmt.Sprintf("k%d", i)); err != nil {
			t.Fatalf("Insert failed: %v", err)
		}
	}

	w := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	dropLog := observability.NewDropLogLimiter(60000, 2, metrics)
	var out safeBuffer
	logger := observability.NewLogger(&out)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   []*worker.Worker{w},
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
		Log:       logger,
		DropLog:   dropLog,
	}

	sigCtx := context.Background()
	sel := scheduler.Selection{
		ClosedDay: 1,
	}

	summary, err := Once(sigCtx, d, sel)
	if err != nil {
		t.Fatalf("Once failed: %v", err)
	}

	if summary.Dropped != 10 {
		t.Fatalf("expected 10 dropped in summary, got %d", summary.Dropped)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	jobLogCount := 0
	summaryCount := 0

	for _, l := range lines {
		if strings.TrimSpace(l) == "" {
			continue
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(l), &parsed); err != nil {
			t.Fatalf("unmarshal line failed: %v", err)
		}
		if parsed["event"] == "job" {
			jobLogCount++
		} else if parsed["event"] == "drop_summary" {
			summaryCount++
		}
	}

	if jobLogCount != 10 {
		t.Fatalf("expected 10 job log lines, got %d", jobLogCount)
	}
	if summaryCount != 0 {
		t.Fatalf("expected 0 drop_summary lines in Once, got %d", summaryCount)
	}
	if snap := metrics.Snapshot(0, 0); snap.JobLogSuppressed != 0 {
		t.Fatalf("expected job_log_suppressed=0 in Once, got %d", snap.JobLogSuppressed)
	}
}

// U-SS-17: Run with Reaper (fake store, RemoveOIDHook blocks): shutdown -> scheduler stops first,
// reaper ctx is canceled afterwards; Run returns after hook is released; items remaining in channel are not processed;
// final metrics line reflects schedule_reap_pending accurately.
func TestU_SS_17(t *testing.T) {
	sigCtx, cancelSig := context.WithCancel(context.Background())

	schedStore := store.NewFakeScheduleStore()
	reapStore := store.NewFakeScheduleStore()

	var runningOps atomic.Int32
	hookEntered := make(chan struct{}, 1)
	releaseHook := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() {
		releaseOnce.Do(func() {
			close(releaseHook)
		})
	}

	reapStore.RemoveOIDHook = func(n int, oid string) error {
		runningOps.Add(1)
		defer runningOps.Add(-1)
		select {
		case hookEntered <- struct{}{}:
		default:
		}
		<-releaseHook
		return nil
	}

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs:  50,
		SchedulerTickMs:  10000,
		CloseGraceMs:     0,
		SchedulePageSize: 10,
	}
	clk := clock.NewFakeClock(time.Unix(200, 0))
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	m := observability.NewMetrics()
	var out safeBuffer
	logger := observability.NewLogger(&out)

	r := scheduler.NewReaper([]store.ScheduleStore{reapStore}, 10, nil, m, logger)
	// Enqueue 3 items before Run
	r.Enqueue("1..a.0.0", 1)
	r.Enqueue("1..b.0.0", 1)
	r.Enqueue("1..c.0.0", 1)

	sched := scheduler.NewScheduler(cfg, 60, clk, schedStore, q, inf, m, logger)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Reaper:    r,
		Workers:   nil,
		Queue:     q,
		Inflight:  inf,
		Metrics:   m,
		Log:       logger,
	}

	runDone := make(chan error, 1)
	goroutineExited := make(chan struct{})
	t.Cleanup(func() {
		cancelSig()
		closeRelease()
		select {
		case <-goroutineExited:
		case <-time.After(5 * time.Second):
			t.Errorf("goroutine leak: Run did not return within 5s")
		}
	})

	go func() {
		defer close(goroutineExited)
		runDone <- Run(sigCtx, d)
	}()

	// Wait until 1 item is running inside RemoveOIDHook
	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for hookEntered")
	}

	// Trigger shutdown: scheduler stops first, reaper context canceled after
	cancelSig()

	// Ensure Run does not return before hook is released
	select {
	case <-runDone:
		t.Fatal("Run returned before reaper hook was released")
	case <-time.After(30 * time.Millisecond):
	}

	// Release hook
	closeRelease()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run timed out after releasing hook")
	}

	// The 2 items remaining in channel were not processed
	if reapStore.RemoveOIDCalls() != 1 {
		t.Fatalf("expected RemoveOIDCalls=1 (remaining items discarded), got %d", reapStore.RemoveOIDCalls())
	}

	// Write final metrics line as daemon main.go does at shutdown
	_ = logger.Metrics(m, q.Len(), inf.Len())

	// Check final metrics output reflects schedule_reap_pending=2
	snap := m.Snapshot(q.Len(), inf.Len())
	if snap.ScheduleReapPending != 2 {
		t.Fatalf("expected schedule_reap_pending=2, got %d", snap.ScheduleReapPending)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	lastLine := lines[len(lines)-1]
	var parsedMetrics map[string]any
	if err := json.Unmarshal([]byte(lastLine), &parsedMetrics); err != nil {
		t.Fatalf("unmarshal last metrics line failed: %v", err)
	}
	if parsedMetrics["event"] != "metrics" {
		t.Fatalf("expected event=metrics in last line, got %v", parsedMetrics["event"])
	}
	if int(parsedMetrics["schedule_reap_pending"].(float64)) != 2 {
		t.Fatalf("expected schedule_reap_pending=2 in metrics log, got %v", parsedMetrics["schedule_reap_pending"])
	}
}
