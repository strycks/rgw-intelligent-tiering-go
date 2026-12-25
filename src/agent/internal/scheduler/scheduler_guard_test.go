// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for Scheduler dispatch guards (U-AB-11..14).
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §6.1, §9.1.
// Key Invariant: Enforces holdoff, circuit breaker, and rate limiter ordering before job queue push.
// Boundary: In-memory scheduler tests using fake stores, clocks, and dispatch guards.

package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

// U-AB-11: Holdoff blocks key A, not B: Tick pushes B, not A, A not in inflight, holdoff_skipped=1;
// clock past not_before: subsequent Tick pushes A.
func TestU_AB_11(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	if err := schedStore.Insert(ctx, oid, "keyA"); err != nil {
		t.Fatalf("Insert keyA failed: %v", err)
	}
	if err := schedStore.Insert(ctx, oid, "keyB"); err != nil {
		t.Fatalf("Insert keyB failed: %v", err)
	}

	zeroJitter := func() float64 { return 0 }
	h := dispatch.NewHoldoff(dispatch.HoldoffConfig{
		BaseMs:     1000,
		MaxMs:      10000,
		MaxEntries: 10,
	}, zeroJitter, metrics)

	// Block keyA
	jA := job.Job{Day: 1, BucketInstance: "b", Key: "keyA"}
	nowMs := uint64(clk.Now().UnixNano() / int64(time.Millisecond))
	h.Fail(jA.InflightKey(), nowMs)

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)
	sch.SetGuard(Guard{Holdoff: h})

	if err := sch.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	if q.Len() != 1 {
		t.Fatalf("expected 1 job in queue, got %d", q.Len())
	}
	popped, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("Pop failed: %v", err)
	}
	if popped.Key != "keyB" {
		t.Fatalf("expected keyB pushed, got %s", popped.Key)
	}

	if !inf.TryAdd(jA.InflightKey()) {
		t.Fatal("keyA should not have been in inflight")
	}
	inf.Remove(jA.InflightKey())
	if metrics.Snapshot(0, 0).HoldoffSkipped != 1 {
		t.Fatalf("expected holdoff_skipped=1, got %d", metrics.Snapshot(0, 0).HoldoffSkipped)
	}

	// Advance clock past holdoff (not_before was nowMs + 1000)
	clk.Advance(2 * time.Second)

	// Next tick should now push keyA
	if err := sch.Tick(ctx, 1); err != nil {
		t.Fatalf("second Tick failed: %v", err)
	}

	if q.Len() != 1 {
		t.Fatalf("expected 1 job in queue after clock advance, got %d", q.Len())
	}
	popped2, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("Pop failed: %v", err)
	}
	if popped2.Key != "keyA" {
		t.Fatalf("expected keyA pushed after holdoff expired, got %s", popped2.Key)
	}
}

// U-AB-12: Breaker open until now+5000 with 2 keys due: Tick calls fake sleep 5000 ms before first Push,
// then pushes both; cancel ctx in sleep -> Tick returns context.Canceled, queue empty, inflight.Len()=0.
func TestU_AB_12(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	_ = schedStore.Insert(ctx, oid, "k1")
	_ = schedStore.Insert(ctx, oid, "k2")

	var sleptDur time.Duration
	fakeSleep := func(ctx context.Context, d time.Duration) error {
		sleptDur += d
		clk.Advance(d)
		return nil
	}

	b := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   1,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, clk, fakeSleep, func() float64 { return 1.0 }, metrics)

	// Trip breaker
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatal("breaker should be open")
	}

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)
	sch.SetGuard(Guard{Breaker: b})

	if err := sch.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	if sleptDur != 5000*time.Millisecond {
		t.Fatalf("expected fake sleep 5000ms, got %v", sleptDur)
	}
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs in queue, got %d", q.Len())
	}

	// Sub-case: cancel ctx in sleep
	cancelCtx, cancel := context.WithCancel(context.Background())
	inf2 := inflight.NewSet()
	q2 := queue.NewChannelQueue(10)
	schedStore2 := store.NewFakeScheduleStore()
	_ = schedStore2.Insert(ctx, oid, "k1")
	_ = schedStore2.Insert(ctx, oid, "k2")

	cancelSleep := func(sCtx context.Context, d time.Duration) error {
		cancel()
		return sCtx.Err()
	}

	b2 := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   1,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, clk, cancelSleep, func() float64 { return 1.0 }, metrics)
	b2.RecordFailure()

	sch2 := NewScheduler(cfg, 60, clk, schedStore2, q2, inf2, metrics, nil)
	sch2.SetGuard(Guard{Breaker: b2})

	err := sch2.Tick(cancelCtx, 1)
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if q2.Len() != 0 {
		t.Fatalf("expected queue empty, got %d", q2.Len())
	}
	if inf2.Len() != 0 {
		t.Fatalf("expected inflight.Len()=0, got %d", inf2.Len())
	}
}

// U-AB-13: Limiter rate 2, 5 keys due, queue ample room: pushes all 5;
// total fake sleep duration 1500 ms (2 initial tokens, 3 * 500 ms); dispatch_throttled=3.
func TestU_AB_13(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	for _, k := range []string{"k1", "k2", "k3", "k4", "k5"} {
		_ = schedStore.Insert(ctx, oid, k)
	}

	var mu sync.Mutex
	var totalSlept time.Duration
	fakeSleep := func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		totalSlept += d
		mu.Unlock()
		clk.Advance(d)
		return nil
	}

	lim := dispatch.NewLimiter(2, clk, fakeSleep)

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)
	sch.SetGuard(Guard{Limiter: lim})

	if err := sch.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	if q.Len() != 5 {
		t.Fatalf("expected 5 jobs in queue, got %d", q.Len())
	}
	if totalSlept != 1500*time.Millisecond {
		t.Fatalf("expected total sleep 1500ms, got %v", totalSlept)
	}
	if metrics.Snapshot(0, 0).DispatchThrottled != 3 {
		t.Fatalf("expected dispatch_throttled=3, got %d", metrics.Snapshot(0, 0).DispatchThrottled)
	}
}

// U-AB-14: No SetGuard: Tick pushes all keys, calls no sleep; RunPass with Guard having Holdoff
// blocking A -> A not pushed (note: once does not attach guard in main per PLAN_v1 §6.3).
func TestU_AB_14(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid := "1..b.0.0"
	_ = schedStore.Insert(ctx, oid, "kA")
	_ = schedStore.Insert(ctx, oid, "kB")

	// 1. Without SetGuard
	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)
	if err := sch.Tick(ctx, 1); err != nil {
		t.Fatalf("Tick without guard failed: %v", err)
	}
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs pushed without guard, got %d", q.Len())
	}
	if metrics.Snapshot(0, 0).DispatchThrottled != 0 {
		t.Fatalf("expected 0 throttled without limiter, got %d", metrics.Snapshot(0, 0).DispatchThrottled)
	}

	// Drain queue and inflight
	for q.Len() > 0 {
		j, _ := q.Pop(ctx)
		inf.Remove(j.InflightKey())
	}

	// 2. RunPass with Guard containing Holdoff blocking kA
	// Note: once command in main does not attach guard, but Scheduler.RunPass respects guard if configured.
	h := dispatch.NewHoldoff(dispatch.HoldoffConfig{
		BaseMs:     1000,
		MaxMs:      10000,
		MaxEntries: 10,
	}, func() float64 { return 0 }, metrics)

	jA := job.Job{Day: 1, BucketInstance: "b", Key: "kA"}
	nowMs := uint64(clk.Now().UnixNano() / int64(time.Millisecond))
	h.Fail(jA.InflightKey(), nowMs)

	sch.SetGuard(Guard{Holdoff: h})
	if err := sch.RunPass(ctx, Selection{ClosedDay: 1}); err != nil {
		t.Fatalf("RunPass with guard failed: %v", err)
	}

	if q.Len() != 1 {
		t.Fatalf("expected 1 job pushed in RunPass (kA blocked), got %d", q.Len())
	}
	popped, _ := q.Pop(ctx)
	if popped.Key != "kB" {
		t.Fatalf("expected kB pushed, got %s", popped.Key)
	}
}
