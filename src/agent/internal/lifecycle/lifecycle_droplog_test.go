// Purpose: Unit tests for lifecycle integration with DropLogLimiter (U-AB-26, U-AB-27, U-AB-28).
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §7.3, §9.1.
// Key Invariant: ABI4 (each dropped job in run mode is logged once or counted once in suppressed),
// ABI5 (non-dropped jobs are always logged in full), Once does not use DropLog.
// Boundary: In-memory lifecycle tests.

package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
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
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-agent/internal/worker"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)


// U-AB-26: Lifecycle Run with DropLog: 3 workers process 30 jobs dropped for same reason in interval, full 5:
// log receives exactly 5 job log lines; after Flush receives 1 drop_summary line with logged=5, suppressed=25;
// total=30; metrics job_log_suppressed=25.
func TestU_AB_26(t *testing.T) {
	sigCtx, cancelSig := context.WithCancel(context.Background())
	defer cancelSig()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs: 500,
		SchedulerTickMs: 60000,
		CloseGraceMs:    0,
		Policy: policy.Policy{
			EWMAAlpha:          0.5,
			MaxEvalHorizonDays: 365,
		},
	}

	schedStore := store.NewFakeScheduleStore()
	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	ctlStore := store.NewFakeControlStore() // empty -> all jobs drop control_missing
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()
	q := queue.NewChannelQueue(50)
	inf := inflight.NewSet()
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	workers := make([]*worker.Worker, 3)
	for i := 0; i < 3; i++ {
		workers[i] = worker.NewWorker(i, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)
	}

	dropLog := observability.NewDropLogLimiter(60000, 5, metrics)
	var out safeBuffer
	logger := observability.NewLogger(&out)

	d := Deps{
		Cfg:       cfg,
		Scheduler: sched,
		Workers:   workers,
		Queue:     q,
		Inflight:  inf,
		Metrics:   metrics,
		Log:       logger,
		DropLog:   dropLog,
	}

	// Push 30 jobs to queue
	for i := 0; i < 30; i++ {
		j := job.Job{
			Day:            1,
			Tenant:         "",
			BucketInstance: "b_missing",
			ShardVersion:   0,
			Shard:          0,
			Key:            fmt.Sprintf("k%d", i),
		}
		if err := q.Push(context.Background(), j); err != nil {
			t.Fatalf("push job %d failed: %v", i, err)
		}
	}

	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(sigCtx, d)
	}()

	// Wait until all 30 jobs have been popped and finished (Inflight empty and Queue empty)
	for i := 0; i < 100; i++ {
		if q.Len() == 0 && inf.Len() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancelSig()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run timed out")
	}

	// Analyze log output lines
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	jobLogCount := 0
	var summaryLines []observability.DropSummary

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
			var ds observability.DropSummary
			if err := json.Unmarshal([]byte(l), &ds); err != nil {
				t.Fatalf("unmarshal drop_summary failed: %v", err)
			}
			summaryLines = append(summaryLines, ds)
		}
	}

	if jobLogCount != 5 {
		t.Fatalf("expected 5 job log lines, got %d", jobLogCount)
	}
	if len(summaryLines) != 1 {
		t.Fatalf("expected 1 drop_summary line, got %d", len(summaryLines))
	}
	if summaryLines[0].Logged != 5 || summaryLines[0].Suppressed != 25 {
		t.Fatalf("expected summary logged=5, suppressed=25, got %+v", summaryLines[0])
	}
	if summaryLines[0].DropReason != "control_missing" {
		t.Fatalf("expected summary drop_reason=control_missing, got %s", summaryLines[0].DropReason)
	}

	snap := metrics.Snapshot(0, 0)
	if snap.JobLogSuppressed != 25 {
		t.Fatalf("expected job_log_suppressed=25, got %d", snap.JobLogSuppressed)
	}
}

// U-AB-27: Shutdown while drops are suppressed: drop_summary lines appear after job log lines
// and before final metrics line of runDaemon.
func TestU_AB_27(t *testing.T) {
	sigCtx, cancelSig := context.WithCancel(context.Background())
	defer cancelSig()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))
	ds := int64(60)

	cfg := &config.ResolvedConfig{
		ShutdownGraceMs: 200,
		SchedulerTickMs: 60000,
		CloseGraceMs:    0,
		Policy: policy.Policy{
			EWMAAlpha:          0.5,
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
	q := queue.NewChannelQueue(20)
	inf := inflight.NewSet()
	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics, nil)

	w := worker.NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)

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

	// Push 5 jobs that drop control_missing
	for i := 0; i < 5; i++ {
		j := job.Job{
			Day:            1,
			Tenant:         "",
			BucketInstance: "b_missing",
			ShardVersion:   0,
			Shard:          0,
			Key:            fmt.Sprintf("k%d", i),
		}
		_ = q.Push(context.Background(), j)
	}

	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(sigCtx, d)
	}()

	// Wait for queue drain
	for i := 0; i < 100; i++ {
		if q.Len() == 0 && inf.Len() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Shutdown daemon
	cancelSig()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run timed out")
	}

	// Simulate final metrics line emitted by runDaemon after Run returns
	_ = logger.Metrics(metrics, q.Len(), inf.Len())

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var eventOrder []string
	for _, l := range lines {
		if strings.TrimSpace(l) == "" {
			continue
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(l), &parsed); err != nil {
			t.Fatalf("unmarshal line failed: %v", err)
		}
		eventOrder = append(eventOrder, parsed["event"].(string))
	}

	// Verify order: all "job" events appear, then "drop_summary", then final "metrics"
	lastJobIdx := -1
	summaryIdx := -1
	finalMetricsIdx := -1

	for idx, ev := range eventOrder {
		if ev == "job" {
			lastJobIdx = idx
		} else if ev == "drop_summary" {
			summaryIdx = idx
		} else if ev == "metrics" {
			finalMetricsIdx = idx
		}
	}

	if lastJobIdx == -1 {
		t.Fatal("no job events found")
	}
	if summaryIdx == -1 {
		t.Fatal("no drop_summary event found")
	}
	if finalMetricsIdx == -1 {
		t.Fatal("no metrics event found")
	}

	if summaryIdx <= lastJobIdx {
		t.Fatalf("drop_summary (%d) must appear after last job log (%d)", summaryIdx, lastJobIdx)
	}
	if finalMetricsIdx <= summaryIdx {
		t.Fatalf("final metrics (%d) must appear after drop_summary (%d)", finalMetricsIdx, summaryIdx)
	}
}

// U-AB-28: Lifecycle Once: receives DropLog in Deps (if caller passes it),
// but does not suppress (10 dropped jobs produce 10 job log lines); does not emit drop_summary.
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
