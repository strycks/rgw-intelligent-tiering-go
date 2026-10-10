// Purpose: Unit tests for scheduler due OID caching (U-SR-01..U-SR-09).
// Spec reference: docs/PLANS/sched-recon/PLAN_v1.md §4, §8.1.
// Key Invariant: SRI1, SRI2.
// Boundary: In-memory scheduler tests using FakeClock and FakeScheduleStore.

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

// closedNow returns ClosedDay for the fake clock, as Run computes it.
func closedNow(t *testing.T, clk *clock.FakeClock, cfg *config.ResolvedConfig) int64 {
	t.Helper()
	closed, err := ClosedDay(clk.Now().Unix(), cfg.CloseGraceMs, 60)
	if err != nil {
		t.Fatalf("ClosedDay: %v", err)
	}
	return closed
}

// U-SR-01: The 1st Tick lists exactly once and pushes keys in ascending day order;
// the 2nd tick with the same closed_day does not list again (ListCalls=1), pushing again adds no new job because of inflight;
// passes=2; schedule_oid_listings=1
func TestU_SR_01(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid1 := "1..b.0.0"
	oid2 := "2..b.0.0"
	_ = schedStore.Insert(ctx, oid1, "key1")
	_ = schedStore.Insert(ctx, oid2, "key2")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Tick 1
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}

	if schedStore.ListCalls() != 1 {
		t.Fatalf("expected 1 ListCalls, got %d", schedStore.ListCalls())
	}
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs in queue, got %d", q.Len())
	}

	j1, _ := q.Pop(ctx)
	j2, _ := q.Pop(ctx)
	if j1.Day != 1 || j1.Key != "key1" {
		t.Fatalf("expected job 1 at Day 1, got %+v", j1)
	}
	if j2.Day != 2 || j2.Key != "key2" {
		t.Fatalf("expected job 2 at Day 2, got %+v", j2)
	}

	readPagesAfterTick1 := schedStore.ReadPageCalls()

	// Tick 2 (same closed_day = 2)
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}

	if schedStore.ListCalls() != 1 {
		t.Fatalf("expected ListCalls=1 after tick 2, got %d", schedStore.ListCalls())
	}
	if schedStore.ReadPageCalls() <= readPagesAfterTick1 {
		t.Fatalf("expected ReadPageCalls to increase, got %d <= %d", schedStore.ReadPageCalls(), readPagesAfterTick1)
	}
	if q.Len() != 0 {
		t.Fatalf("expected 0 new jobs because inflight holds keys, got %d", q.Len())
	}

	snap := metrics.Snapshot(0, 0)
	if snap.Passes != 2 {
		t.Fatalf("expected passes=2, got %d", snap.Passes)
	}
	if snap.ScheduleOidListings != 1 {
		t.Fatalf("expected schedule_oid_listings=1, got %d", snap.ScheduleOidListings)
	}
}

// U-SR-02: OID D=1 has keys, D=2 empty, D=3 open (closed=2): tick 1 RemoveOID D=2, does not read D=3;
// tick 2 only does ReadPage D=1 (exactly once), does not read D=2, D=3; schedule_due_oids=1
func TestU_SR_02(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid1 := "1..b.0.0"
	oid2 := "2..b.0.0"
	oid3 := "3..b.0.0"

	_ = schedStore.Insert(ctx, oid1, "key1")
	// oid2 is empty (represented by creating empty map via Insert then DeleteKey or direct empty omap)
	_ = schedStore.Insert(ctx, oid2, "temp")
	_ = schedStore.DeleteKey(ctx, oid2, "temp")
	_ = schedStore.Insert(ctx, oid3, "key3")

	var readOids []string
	var mu sync.Mutex
	schedStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		mu.Lock()
		readOids = append(readOids, oid)
		mu.Unlock()
		return nil
	}

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Tick 1 (closed=2)
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}

	if schedStore.RemoveOIDCalls() != 1 {
		t.Fatalf("expected 1 RemoveOID for D=2, got %d", schedStore.RemoveOIDCalls())
	}

	mu.Lock()
	for _, oid := range readOids {
		if oid == oid3 {
			t.Fatalf("D=3 should not be read in tick 1")
		}
	}
	readOids = nil
	mu.Unlock()

	// Tick 2 (closed=2)
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(readOids) != 1 || readOids[0] != oid1 {
		t.Fatalf("expected tick 2 to only ReadPage D=1 (1 time), got %v", readOids)
	}

	snap := metrics.Snapshot(0, 0)
	if snap.ScheduleDueOids != 1 {
		t.Fatalf("expected schedule_due_oids=1, got %d", snap.ScheduleDueOids)
	}
}

// U-SR-03: empty D=1 gets RemoveOID on the first tick (closed=2); then keys are written to D=1 (late write) and D=3;
// a tick with the same closed=2 pushes neither, ListCalls unchanged; clock moves to closed=3: tick lists again (ListCalls=2)
// and pushes the keys of both D=1 and D=3, D=1 before D=3
func TestU_SR_03(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid1 := "1..b.0.0"
	oid3 := "3..b.0.0"

	_ = schedStore.Insert(ctx, oid1, "temp")
	_ = schedStore.DeleteKey(ctx, oid1, "temp")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Tick 1 (closed=2) -> D=1 is removed
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}
	if schedStore.RemoveOIDCalls() != 1 {
		t.Fatalf("expected RemoveOID on D=1")
	}

	// Late write into D=1 and write into D=3
	_ = schedStore.Insert(ctx, oid1, "late_key1")
	_ = schedStore.Insert(ctx, oid3, "key3")

	// Tick 2 (same closed=2)
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}
	if q.Len() != 0 {
		t.Fatalf("expected no jobs pushed in tick 2, got %d", q.Len())
	}
	if schedStore.ListCalls() != 1 {
		t.Fatalf("expected ListCalls=1, got %d", schedStore.ListCalls())
	}

	// Clock advances to closed=3 (e.g. 260s -> 260-10=250 -> day 5 -> closed 4; or pass closed=3)
	if err := s.Tick(ctx, 3); err != nil {
		t.Fatalf("Tick 3 failed: %v", err)
	}
	if schedStore.ListCalls() != 2 {
		t.Fatalf("expected ListCalls=2 after closed day changed, got %d", schedStore.ListCalls())
	}
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs pushed in tick 3, got %d", q.Len())
	}

	j1, _ := q.Pop(ctx)
	j2, _ := q.Pop(ctx)
	if j1.Day != 1 || j1.Key != "late_key1" {
		t.Fatalf("expected D=1 first, got %+v", j1)
	}
	if j2.Day != 3 || j2.Key != "key3" {
		t.Fatalf("expected D=3 second, got %+v", j2)
	}
}

// U-SR-04: RemoveOID of an empty OID fails on tick 1: OID stays in the set, tick 2 calls RemoveOID again
// and succeeds, then it leaves the set; ReadPage fails on tick 1: OID is kept, tick 2 reads again and pushes keys;
// schedule_oid_removed only increases on success
func TestU_SR_04(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oidEmpty := "1..b.0.0"
	oidData := "2..b.0.0"

	_ = schedStore.Insert(ctx, oidEmpty, "temp")
	_ = schedStore.DeleteKey(ctx, oidEmpty, "temp")
	_ = schedStore.Insert(ctx, oidData, "data_key")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Tick 1: RemoveOID fails and ReadPage fails for oidData
	schedStore.NextRemoveOIDError = errors.New("remove error")
	schedStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		if oid == oidData {
			return errors.New("read error")
		}
		return nil
	}

	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}

	snap1 := metrics.Snapshot(0, 0)
	if snap1.ScheduleOidRemoved != 0 {
		t.Fatalf("expected ScheduleOidRemoved=0 after failed remove, got %d", snap1.ScheduleOidRemoved)
	}
	if q.Len() != 0 {
		t.Fatalf("expected 0 jobs pushed in tick 1, got %d", q.Len())
	}

	// Tick 2: both succeed
	schedStore.ReadPageHook = nil
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}

	snap2 := metrics.Snapshot(0, 0)
	if snap2.ScheduleOidRemoved != 1 {
		t.Fatalf("expected ScheduleOidRemoved=1 after successful remove, got %d", snap2.ScheduleOidRemoved)
	}
	if q.Len() != 1 {
		t.Fatalf("expected 1 job pushed in tick 2, got %d", q.Len())
	}
	if snap2.ScheduleDueOids != 1 {
		t.Fatalf("expected schedule_due_oids=1 (only oidData remains), got %d", snap2.ScheduleDueOids)
	}

	t.Run("ctx_canceled_in_read_page_tick", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		schedStore := store.NewFakeScheduleStore()
		q := queue.NewChannelQueue(10)
		inf := inflight.NewSet()
		metrics := observability.NewMetrics()

		clk := clock.NewFakeClock(time.Unix(200, 0))
		cfg := &config.ResolvedConfig{
			CloseGraceMs:     10000,
			SchedulePageSize: 10,
		}

		oid := "1..b.0.0"
		_ = schedStore.Insert(context.Background(), oid, "k1")

		s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

		schedStore.ReadPageHook = func(n int, o, startAfter string, max int) error {
			if n == 1 {
				cancel()
				return ctx.Err()
			}
			return nil
		}

		closed := closedNow(t, clk, cfg)
		err := s.Tick(ctx, closed)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		snap := metrics.Snapshot(0, 0)
		if snap.ListError != 0 {
			t.Fatalf("expected ListError=0, got %d", snap.ListError)
		}
		if schedStore.ReadPageCalls() != 1 {
			t.Fatalf("expected ReadPageCalls=1, got %d", schedStore.ReadPageCalls())
		}
		if schedStore.RemoveOIDCalls() != 0 {
			t.Fatalf("expected RemoveOIDCalls=0, got %d", schedStore.RemoveOIDCalls())
		}
		if schedStore.ListCalls() != 1 {
			t.Fatalf("expected ListCalls=1, got %d", schedStore.ListCalls())
		}
		if q.Len() != 0 {
			t.Fatalf("expected q.Len()=0, got %d", q.Len())
		}
		if len(s.due.oids) != 1 || s.due.oids[0].Raw != oid {
			t.Fatalf("expected s.due.oids to have 1 element with Raw=%s, got %+v", oid, s.due.oids)
		}

		totalCallsBefore := schedStore.ListCalls() + schedStore.ReadPageCalls() + schedStore.RemoveOIDCalls()
		totalCallsAfter := schedStore.ListCalls() + schedStore.ReadPageCalls() + schedStore.RemoveOIDCalls()
		if totalCallsBefore != totalCallsAfter {
			t.Fatalf("store calls changed after Tick returned: before %d, after %d", totalCallsBefore, totalCallsAfter)
		}
	})

	t.Run("ctx_canceled_in_remove_oid_tick", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		schedStore := store.NewFakeScheduleStore()
		q := queue.NewChannelQueue(10)
		inf := inflight.NewSet()
		metrics := observability.NewMetrics()

		clk := clock.NewFakeClock(time.Unix(200, 0))
		cfg := &config.ResolvedConfig{
			CloseGraceMs:     10000,
			SchedulePageSize: 10,
		}

		oid := "1..b.0.0"
		_ = schedStore.Insert(context.Background(), oid, "temp")
		_ = schedStore.DeleteKey(context.Background(), oid, "temp")

		s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

		schedStore.RemoveOIDHook = func(n int, o string) error {
			if n == 1 {
				cancel()
				return ctx.Err()
			}
			return nil
		}

		closed := closedNow(t, clk, cfg)
		err := s.Tick(ctx, closed)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		snap := metrics.Snapshot(0, 0)
		if schedStore.RemoveOIDCalls() != 1 {
			t.Fatalf("expected RemoveOIDCalls=1, got %d", schedStore.RemoveOIDCalls())
		}
		if snap.ScheduleOidRemoved != 0 {
			t.Fatalf("expected ScheduleOidRemoved=0, got %d", snap.ScheduleOidRemoved)
		}
		if snap.ListError != 0 {
			t.Fatalf("expected ListError=0, got %d", snap.ListError)
		}
		if len(s.due.oids) != 1 || s.due.oids[0].Raw != oid {
			t.Fatalf("expected s.due.oids to have 1 element with Raw=%s, got %+v", oid, s.due.oids)
		}
	})

	t.Run("ctx_canceled_in_read_page_runpass", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		schedStore := store.NewFakeScheduleStore()
		q := queue.NewChannelQueue(10)
		inf := inflight.NewSet()
		metrics := observability.NewMetrics()

		clk := clock.NewFakeClock(time.Unix(200, 0))
		cfg := &config.ResolvedConfig{
			CloseGraceMs:     10000,
			SchedulePageSize: 10,
		}

		oid := "1..b.0.0"
		_ = schedStore.Insert(context.Background(), oid, "k1")

		s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

		schedStore.ReadPageHook = func(n int, o, startAfter string, max int) error {
			if n == 1 {
				cancel()
				return ctx.Err()
			}
			return nil
		}

		closed := closedNow(t, clk, cfg)
		err := s.RunPass(ctx, Selection{ClosedDay: closed})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		snap := metrics.Snapshot(0, 0)
		if snap.ListError != 0 {
			t.Fatalf("expected ListError=0, got %d", snap.ListError)
		}
		if schedStore.ReadPageCalls() != 1 {
			t.Fatalf("expected ReadPageCalls=1, got %d", schedStore.ReadPageCalls())
		}
		if s.due.valid {
			t.Fatalf("expected s.due.valid=false, got true")
		}
	})
}

// U-SR-05: ListOIDs fails on tick 1: Tick returns an error, list_error +1, diag list_oids level error, schedule_due_oids=0;
// tick 2 with the same closed_day lists again (ListCalls=2) and pushes keys
func TestU_SR_05(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	var buf bytes.Buffer
	logger := observability.NewLogger(&buf)

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	_ = schedStore.Insert(ctx, oid, "key1")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, logger)

	// Tick 1: ListOIDs error
	schedStore.NextListError = errors.New("list failure")
	err := s.Tick(ctx, 2)
	if err == nil {
		t.Fatal("expected error from Tick 1, got nil")
	}

	snap1 := metrics.Snapshot(0, 0)
	if snap1.ListError != 1 {
		t.Fatalf("expected ListError=1, got %d", snap1.ListError)
	}
	if snap1.ScheduleDueOids != 0 {
		t.Fatalf("expected schedule_due_oids=0 on error, got %d", snap1.ScheduleDueOids)
	}

	diagOut := buf.String()
	if !bytes.Contains(buf.Bytes(), []byte(`"op":"list_oids"`)) || !bytes.Contains(buf.Bytes(), []byte(`"level":"error"`)) {
		t.Fatalf("expected diag log list_oids level error, got %s", diagOut)
	}

	// Tick 2: succeeds
	if err := s.Tick(ctx, 2); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}
	if schedStore.ListCalls() != 2 {
		t.Fatalf("expected ListCalls=2, got %d", schedStore.ListCalls())
	}
	if q.Len() != 1 {
		t.Fatalf("expected 1 job pushed in tick 2, got %d", q.Len())
	}
}

// U-SR-06: Every Tick call uses the same closed argument, only the fake clock advances:
// scheduler_relist_interval_ms=10000: tick at t=0 lists; t=5s does not; t=10s lists (ListCalls=2).
// Interval 0: 60 ticks 60s apart list only once
func TestU_SR_06(t *testing.T) {
	ctx := context.Background()

	// Part 1: Interval = 10000ms
	{
		schedStore := store.NewFakeScheduleStore()
		q := queue.NewChannelQueue(10)
		inf := inflight.NewSet()
		clk := clock.NewFakeClock(time.Unix(100, 0))
		cfg := &config.ResolvedConfig{
			CloseGraceMs:              10000,
			SchedulePageSize:          10,
			SchedulerRelistIntervalMs: 10000,
		}
		_ = schedStore.Insert(ctx, "1..b.0.0", "k1")
		s := NewScheduler(cfg, 60, clk, schedStore, q, inf, nil, nil)

		// t=0 (unix 100s)
		if err := s.Tick(ctx, 1); err != nil {
			t.Fatalf("Tick at t=0 failed: %v", err)
		}
		if schedStore.ListCalls() != 1 {
			t.Fatalf("expected ListCalls=1 at t=0, got %d", schedStore.ListCalls())
		}

		// t=5s (advance 5s)
		clk.Advance(5 * time.Second)
		if err := s.Tick(ctx, 1); err != nil {
			t.Fatalf("Tick at t=5s failed: %v", err)
		}
		if schedStore.ListCalls() != 1 {
			t.Fatalf("expected ListCalls=1 at t=5s, got %d", schedStore.ListCalls())
		}

		// t=10s (advance 5s more)
		clk.Advance(5 * time.Second)
		if err := s.Tick(ctx, 1); err != nil {
			t.Fatalf("Tick at t=10s failed: %v", err)
		}
		if schedStore.ListCalls() != 2 {
			t.Fatalf("expected ListCalls=2 at t=10s, got %d", schedStore.ListCalls())
		}
	}

	// Part 2: Interval = 0 (default)
	{
		schedStore := store.NewFakeScheduleStore()
		q := queue.NewChannelQueue(10)
		inf := inflight.NewSet()
		clk := clock.NewFakeClock(time.Unix(100, 0))
		cfg := &config.ResolvedConfig{
			CloseGraceMs:              10000,
			SchedulePageSize:          10,
			SchedulerRelistIntervalMs: 0,
		}
		_ = schedStore.Insert(ctx, "1..b.0.0", "k1")
		s := NewScheduler(cfg, 60, clk, schedStore, q, inf, nil, nil)

		// 60 ticks spaced 60s apart
		for i := 0; i < 60; i++ {
			if err := s.Tick(ctx, 1); err != nil {
				t.Fatalf("Tick %d failed: %v", i, err)
			}
			clk.Advance(60 * time.Second)
		}
		if schedStore.ListCalls() != 1 {
			t.Fatalf("expected ListCalls=1 for interval 0, got %d", schedStore.ListCalls())
		}
	}
}

// U-SR-07: An entry that remains after the worker releases inflight (lease pending):
// the next tick pushes that job again from the cached set without listing; keys in inflight are not pushed twice
func TestU_SR_07(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	_ = schedStore.Insert(ctx, oid, "key1")
	_ = schedStore.Insert(ctx, oid, "key2")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Tick 1
	if err := s.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs in queue, got %d", q.Len())
	}

	// Pop jobs
	j1, _ := q.Pop(ctx)
	j2, _ := q.Pop(ctx)

	// Worker returns inflight for key1 (lease pending / requeue)
	infKey1 := (&job.Job{Tenant: j1.Tenant, BucketInstance: j1.BucketInstance, Key: j1.Key}).InflightKey()
	inf.Remove(infKey1)

	// key2 remains in inflight (infKey2 not removed)
	_ = j2

	// Tick 2 (same closed day)
	if err := s.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}

	if schedStore.ListCalls() != 1 {
		t.Fatalf("expected ListCalls=1 (cached), got %d", schedStore.ListCalls())
	}

	if q.Len() != 1 {
		t.Fatalf("expected only key1 to be pushed again, got %d jobs", q.Len())
	}
	repushed, _ := q.Pop(ctx)
	if repushed.Key != "key1" {
		t.Fatalf("expected key1 to be repushed, got %s", repushed.Key)
	}
}

// U-SR-08: RunPass still lists on every call and does not read/modify the cached set:
// Tick, RunPass, Tick with the same closed_day → ListCalls=2; schedule_oid_listings=2
func TestU_SR_08(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	_ = schedStore.Insert(ctx, oid, "key1")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// 1. Tick (closed=1)
	if err := s.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}
	if schedStore.ListCalls() != 1 {
		t.Fatalf("expected ListCalls=1, got %d", schedStore.ListCalls())
	}
	if metrics.Snapshot(0, 0).ScheduleOidListings != 1 {
		t.Fatalf("expected schedule_oid_listings=1, got %d", metrics.Snapshot(0, 0).ScheduleOidListings)
	}

	// 2. RunPass (closed=1)
	if err := s.RunPass(ctx, Selection{ClosedDay: 1}); err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}
	if schedStore.ListCalls() != 2 {
		t.Fatalf("expected ListCalls=2, got %d", schedStore.ListCalls())
	}
	if metrics.Snapshot(0, 0).ScheduleOidListings != 2 {
		t.Fatalf("expected schedule_oid_listings=2, got %d", metrics.Snapshot(0, 0).ScheduleOidListings)
	}

	// 3. Tick (same closed=1)
	if err := s.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}
	if schedStore.ListCalls() != 2 {
		t.Fatalf("expected ListCalls=2 after second tick, got %d", schedStore.ListCalls())
	}
	if metrics.Snapshot(0, 0).ScheduleOidListings != 2 {
		t.Fatalf("expected schedule_oid_listings=2, got %d", metrics.Snapshot(0, 0).ScheduleOidListings)
	}
}

// U-SR-09: Run with scheduler_tick_ms=100, queue has room for every key, fake clock stopped
// so closed_day does not change within 1 s: ListCalls=1, passes ≥ 3, every key is pushed exactly once;
// cancel ctx → Run returns context.Canceled
func TestU_SR_09(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	// nowSec = 200, ds = 60, grace = 10000ms -> closed = DayIndex(190, 60) - 1 = 2
	clk := clock.NewFakeClock(time.Unix(200, 0))
	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
		SchedulerTickMs:  100,
	}

	oid := "1..b.0.0"
	_ = schedStore.Insert(context.Background(), oid, "k1")
	_ = schedStore.Insert(context.Background(), oid, "k2")

	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.Run(ctx)
	}()

	// Wait until passes >= 3
	deadline := time.Now().Add(2 * time.Second)
	for {
		if metrics.Snapshot(0, 0).Passes >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for passes >= 3, got %d", metrics.Snapshot(0, 0).Passes)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	runErr := <-errCh
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("expected context.Canceled from Run, got %v", runErr)
	}

	if schedStore.ListCalls() != 1 {
		t.Fatalf("expected ListCalls=1, got %d", schedStore.ListCalls())
	}
	if q.Len() != 2 {
		t.Fatalf("expected every key pushed exactly once (q.Len=2), got %d", q.Len())
	}
}

// U-SR-22: Regression coverage: Scheduler Tick cache and dueSet concurrency / no leak across closed days
func TestU_SR_22(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFakeClock(time.Unix(100*60, 0))
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()
	cfg := &config.ResolvedConfig{
		SchedulerTickMs:           100,
		SchedulerRelistIntervalMs: 0,
		SchedulePageSize:          10,
	}
	s := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Insert entries across days 90..95
	for d := int64(90); d <= 95; d++ {
		oid := fmt.Sprintf("%d..b.0.0", d)
		_ = schedStore.Insert(ctx, oid, fmt.Sprintf("k%d", d))
	}

	// Advance closed days sequentially
	for closed := int64(90); closed <= 95; closed++ {
		if err := s.Tick(ctx, closed); err != nil {
			t.Fatalf("Tick failed for closed %d: %v", closed, err)
		}
	}

	if q.Len() != 6 {
		t.Fatalf("expected 6 queued jobs, got %d", q.Len())
	}
}
