// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for dispatch limiter, breaker, and holdoff (U-AB-01..09, U-AB-31..32).
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §4, §9.1; docs/PLANS/agent-backoff/FIX_v1.md §3.1–§3.3; docs/PLANS/agent-backoff/FIX_v3.md §3.2
// Key Invariant: ABI6: in-memory dispatch guards only; agent does not write State or Schedule Store for backoff.
// Boundary: In-memory unit tests; uses fake clock and deterministic jitter.

package dispatch

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
)

// U-AB-01: Limiter rate 10, fake clock, fake sleep: the first 10 Waits do not sleep, slept=false; the 11th sleeps exactly 100 ms (±1 ms) then returns nil, slept=true
func TestU_AB_01(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)

	var sleepCalls []time.Duration
	fakeSleep := func(ctx context.Context, d time.Duration) error {
		sleepCalls = append(sleepCalls, d)
		clk.Advance(d)
		return nil
	}

	l := NewLimiter(10, clk, fakeSleep)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		slept, err := l.Wait(ctx)
		if err != nil {
			t.Fatalf("call %d: unexpected error %v", i, err)
		}
		if slept {
			t.Fatalf("call %d: expected slept=false, got true", i)
		}
	}
	if len(sleepCalls) != 0 {
		t.Fatalf("expected 0 sleeps during first 10 calls, got %d", len(sleepCalls))
	}

	// 11th call must sleep 100ms
	slept, err := l.Wait(ctx)
	if err != nil {
		t.Fatalf("call 11: unexpected error %v", err)
	}
	if !slept {
		t.Fatalf("call 11: expected slept=true, got false")
	}
	if len(sleepCalls) != 1 {
		t.Fatalf("expected 1 sleep call, got %d", len(sleepCalls))
	}
	diff := math.Abs(float64(sleepCalls[0] - 100*time.Millisecond))
	if diff > float64(time.Millisecond) {
		t.Fatalf("expected sleep ~100ms, got %v", sleepCalls[0])
	}
}

// U-AB-02: NewLimiter(0) returns nil and Wait on nil returns (false,nil); ctx canceled while sleeping → returns context.Canceled, no token is taken (the next Wait after the clock advances 100 ms does not sleep)
func TestU_AB_02(t *testing.T) {
	// 1. NewLimiter(0) returns nil and nil.Wait returns (false, nil)
	nilLimiter := NewLimiter(0, nil, nil)
	if nilLimiter != nil {
		t.Fatalf("expected nil limiter for rate 0, got %v", nilLimiter)
	}
	slept, err := nilLimiter.Wait(context.Background())
	if slept || err != nil {
		t.Fatalf("expected (false, nil) on nil limiter, got (%v, %v)", slept, err)
	}

	// 2. Context canceled during sleep
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)

	sleepCalled := false
	fakeSleep := func(ctx context.Context, d time.Duration) error {
		sleepCalled = true
		return context.Canceled
	}

	l := NewLimiter(10, clk, fakeSleep)
	ctx := context.Background()

	// Drain 10 tokens
	for i := 0; i < 10; i++ {
		if _, err := l.Wait(ctx); err != nil {
			t.Fatalf("drain call %d: %v", i, err)
		}
	}

	// 11th call gets canceled during sleep
	slept, err = l.Wait(ctx)
	if !errorsIs(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !sleepCalled {
		t.Fatalf("expected sleep to be called")
	}

	// Advance clock by 100ms, tokens should replenish by 1 token
	clk.Advance(100 * time.Millisecond)

	// Next call should succeed without sleeping
	sleepCalled = false
	slept, err = l.Wait(context.Background())
	if err != nil {
		t.Fatalf("unexpected error after clock advance: %v", err)
	}
	if slept {
		t.Fatalf("expected slept=false, got true")
	}
	if sleepCalled {
		t.Fatalf("expected no sleep call")
	}
}

func errorsIs(err, target error) bool {
	return err == target
}

// U-AB-03: Breaker failures 3: 2 failures + 1 success + 2 failures stay closed; 3rd consecutive failure → IsOpen=true; jitter 0 → open_until = now+base/2; jitter 1 → now+base; breaker_opens=1, breaker_open=1
func TestU_AB_03(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)
	m := observability.NewMetrics()

	// Subtest 1: 2 failure + 1 success + 2 failure remains closed; 3rd failure opens
	b := NewBreaker(BreakerConfig{Failures: 3, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, nil, func() float64 { return 1.0 }, m)
	b.RecordFailure()
	b.RecordFailure()
	if b.IsOpen() {
		t.Fatalf("expected closed after 2 failures")
	}
	b.RecordSuccess()
	if b.IsOpen() {
		t.Fatalf("expected closed after success")
	}
	b.RecordFailure()
	b.RecordFailure()
	if b.IsOpen() {
		t.Fatalf("expected closed after 2 failures")
	}
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open after 3 consecutive failures")
	}
	snap := m.Snapshot(0, 0)
	if snap.BreakerOpens != 1 {
		t.Fatalf("expected breaker_opens=1, got %d", snap.BreakerOpens)
	}
	if snap.BreakerOpen != 1 {
		t.Fatalf("expected breaker_open=1, got %d", snap.BreakerOpen)
	}

	// Subtest 2: jitter 0 -> open_until = now + base/2 (500ms)
	clk.Set(t0)
	bJ0 := NewBreaker(BreakerConfig{Failures: 1, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, nil, func() float64 { return 0.0 }, nil)
	bJ0.RecordFailure()
	if !bJ0.IsOpen() {
		t.Fatalf("expected open")
	}
	// At t0 + 499ms: open
	clk.Advance(499 * time.Millisecond)
	if !bJ0.IsOpen() {
		t.Fatalf("expected open at +499ms")
	}
	// At t0 + 500ms: expired (probing)
	clk.Advance(1 * time.Millisecond)
	if bJ0.IsOpen() {
		t.Fatalf("expected expired at +500ms")
	}

	// Subtest 3: jitter 1 -> open_until = now + base (1000ms)
	clk.Set(t0)
	bJ1 := NewBreaker(BreakerConfig{Failures: 1, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, nil, func() float64 { return 1.0 }, nil)
	bJ1.RecordFailure()
	clk.Advance(999 * time.Millisecond)
	if !bJ1.IsOpen() {
		t.Fatalf("expected open at +999ms")
	}
	clk.Advance(1 * time.Millisecond)
	if bJ1.IsOpen() {
		t.Fatalf("expected expired at +1000ms")
	}
}

// U-AB-04: Breaker failures 3, base 1000, max 4000, jitter 1: open for 1000; expired → IsOpen=false (probing); 1 failure → open for 2000; then 4000; then 4000; probing + 1 success → closed, the next open again needs 3 failures and lasts 1000; breaker_open=0 on leaving open
func TestU_AB_04(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)
	m := observability.NewMetrics()
	b := NewBreaker(BreakerConfig{Failures: 3, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, nil, func() float64 { return 1.0 }, m)

	// 3 failures -> open 1000ms
	b.RecordFailure()
	b.RecordFailure()
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open")
	}
	if m.Snapshot(0, 0).BreakerOpen != 1 {
		t.Fatalf("expected breaker_open=1")
	}

	// Expire -> probing, breaker_open = 0
	clk.Advance(1000 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("expected probing (IsOpen=false)")
	}
	if m.Snapshot(0, 0).BreakerOpen != 0 {
		t.Fatalf("expected breaker_open=0 when leaving open")
	}

	// 1 failure in probing -> open 2000ms
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open")
	}
	clk.Advance(1999 * time.Millisecond)
	if !b.IsOpen() {
		t.Fatalf("expected still open at 1999ms")
	}
	clk.Advance(1 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("expected probing at 2000ms")
	}

	// 1 failure in probing -> open 4000ms
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open")
	}
	clk.Advance(4000 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("expected probing at 4000ms")
	}

	// 1 failure in probing -> open 4000ms (capped at max 4000)
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open")
	}
	clk.Advance(4000 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("expected probing at 4000ms")
	}

	// probing + 1 success -> closed
	b.RecordSuccess()
	if b.IsOpen() {
		t.Fatalf("expected closed after success")
	}
	if m.Snapshot(0, 0).BreakerOpen != 0 {
		t.Fatalf("expected breaker_open=0")
	}

	// Next open needs 3 failures again, and opens for 1000ms
	b.RecordFailure()
	b.RecordFailure()
	if b.IsOpen() {
		t.Fatalf("expected closed after 2 failures")
	}
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open after 3 failures")
	}
	clk.Advance(999 * time.Millisecond)
	if !b.IsOpen() {
		t.Fatalf("expected open at 999ms")
	}
	clk.Advance(1 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("expected expired at 1000ms")
	}
}

// U-AB-05: Breaker is open: RecordFailure does not change open_until or opens; RecordSuccess → closed immediately, IsOpen=false, breaker_open=0
func TestU_AB_05(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)
	m := observability.NewMetrics()
	b := NewBreaker(BreakerConfig{Failures: 1, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, nil, func() float64 { return 1.0 }, m)

	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("expected open")
	}

	// RecordFailure while open: does not change open_until
	clk.Advance(500 * time.Millisecond)
	b.RecordFailure()
	b.RecordFailure()

	// Should still expire at t0 + 1000ms, not t0 + 1500ms
	clk.Advance(500 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("expected expired at t0+1000ms")
	}

	// Re-open and test RecordSuccess while open
	b.RecordFailure() // probing -> open (2000ms)
	if !b.IsOpen() {
		t.Fatalf("expected open")
	}
	if m.Snapshot(0, 0).BreakerOpen != 1 {
		t.Fatalf("expected breaker_open=1")
	}

	b.RecordSuccess()
	if b.IsOpen() {
		t.Fatalf("expected closed immediately after RecordSuccess")
	}
	if m.Snapshot(0, 0).BreakerOpen != 0 {
		t.Fatalf("expected breaker_open=0")
	}
}

// U-AB-06: WaitClosed: closed → returns nil, 0 sleeps; open until now+1000 → fake sleep of exactly 1000 ms then nil; ctx canceled during sleep → context.Canceled; NewBreaker failures 0 → nil, every method on nil is safe
func TestU_AB_06(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)

	var sleepCalls []time.Duration
	fakeSleep := func(ctx context.Context, d time.Duration) error {
		sleepCalls = append(sleepCalls, d)
		clk.Advance(d)
		return nil
	}

	b := NewBreaker(BreakerConfig{Failures: 1, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, fakeSleep, func() float64 { return 1.0 }, nil)

	// 1. Closed -> returns nil immediately, sleep 0 times
	if err := b.WaitClosed(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sleepCalls) != 0 {
		t.Fatalf("expected 0 sleep calls on closed breaker, got %d", len(sleepCalls))
	}

	// 2. Open to now+1000 -> sleep exactly 1000ms then nil
	b.RecordFailure()
	if err := b.WaitClosed(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sleepCalls) != 1 || sleepCalls[0] != 1000*time.Millisecond {
		t.Fatalf("expected 1 sleep call of 1000ms, got %v", sleepCalls)
	}

	// 3. Ctx canceled during sleep -> context.Canceled
	b.RecordFailure() // open again
	cancelSleep := func(ctx context.Context, d time.Duration) error {
		return context.Canceled
	}
	bCancel := NewBreaker(BreakerConfig{Failures: 1, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, cancelSleep, func() float64 { return 1.0 }, nil)
	bCancel.RecordFailure()
	if err := bCancel.WaitClosed(context.Background()); !errorsIs(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// 4. NewBreaker failures 0 -> nil, methods safe on nil
	nilBreaker := NewBreaker(BreakerConfig{Failures: 0}, clk, fakeSleep, nil, nil)
	if nilBreaker != nil {
		t.Fatalf("expected nil breaker for Failures=0")
	}
	if nilBreaker.IsOpen() {
		t.Fatalf("expected IsOpen=false on nil breaker")
	}
	if err := nilBreaker.WaitClosed(context.Background()); err != nil {
		t.Fatalf("expected nil from WaitClosed on nil breaker")
	}
	nilBreaker.RecordSuccess()
	nilBreaker.RecordFailure()
}

// U-AB-07: Holdoff base 1000 max 4000 jitter 1: Fail at t0 → Blocked(t0+999)=true, Blocked(t0+1000)=false; Fail 2nd, 3rd, 4th time → 2000, 4000, 4000; Clear → Blocked=false, the next Fail is 1000 again; holdoff_entries is correct
func TestU_AB_07(t *testing.T) {
	m := observability.NewMetrics()
	h := NewHoldoff(HoldoffConfig{BaseMs: 1000, MaxMs: 4000, MaxEntries: 100}, func() float64 { return 1.0 }, m)

	t0 := uint64(1000000)
	h.Fail("key1", t0)

	if !h.Blocked("key1", t0+999) {
		t.Fatalf("expected Blocked(t0+999)=true")
	}
	if h.Blocked("key1", t0+1000) {
		t.Fatalf("expected Blocked(t0+1000)=false")
	}
	if m.Snapshot(0, 0).HoldoffEntries != 1 {
		t.Fatalf("expected holdoff_entries=1, got %d", m.Snapshot(0, 0).HoldoffEntries)
	}

	// Fail 2 -> 2000ms
	h.Fail("key1", t0+1000)
	if !h.Blocked("key1", t0+1000+1999) {
		t.Fatalf("expected Blocked at +1999ms")
	}
	if h.Blocked("key1", t0+1000+2000) {
		t.Fatalf("expected not Blocked at +2000ms")
	}

	// Fail 3 -> 4000ms
	h.Fail("key1", t0+3000)
	if !h.Blocked("key1", t0+3000+3999) {
		t.Fatalf("expected Blocked at +3999ms")
	}
	if h.Blocked("key1", t0+3000+4000) {
		t.Fatalf("expected not Blocked at +4000ms")
	}

	// Fail 4 -> 4000ms (max)
	h.Fail("key1", t0+7000)
	if !h.Blocked("key1", t0+7000+3999) {
		t.Fatalf("expected Blocked at +3999ms")
	}
	if h.Blocked("key1", t0+7000+4000) {
		t.Fatalf("expected not Blocked at +4000ms")
	}

	// Clear -> Blocked=false, holdoff_entries=0
	h.Clear("key1")
	if h.Blocked("key1", t0+7000) {
		t.Fatalf("expected not Blocked after Clear")
	}
	if m.Snapshot(0, 0).HoldoffEntries != 0 {
		t.Fatalf("expected holdoff_entries=0, got %d", m.Snapshot(0, 0).HoldoffEntries)
	}

	// Next Fail -> 1000ms
	h.Fail("key1", t0+10000)
	if !h.Blocked("key1", t0+10000+999) {
		t.Fatalf("expected Blocked at +999ms")
	}
	if h.Blocked("key1", t0+10000+1000) {
		t.Fatalf("expected not Blocked at +1000ms")
	}
}

// U-AB-08: Holdoff max_entries 2: Fail(a),Fail(b) at t0; Fail(c) at t0 is not recorded, Blocked(c)=false, holdoff_full=1; at ≥ not_before(a)+max_ms, Fail(c) removes the old entry and records c; NewHoldoff max 0 → nil, methods on nil are safe
func TestU_AB_08(t *testing.T) {
	m := observability.NewMetrics()
	h := NewHoldoff(HoldoffConfig{BaseMs: 1000, MaxMs: 4000, MaxEntries: 2}, func() float64 { return 1.0 }, m)

	t0 := uint64(1000000)
	h.Fail("a", t0) // not_before = t0 + 1000
	h.Fail("b", t0) // not_before = t0 + 1000

	if h.Len() != 2 {
		t.Fatalf("expected Len=2, got %d", h.Len())
	}

	// Fail(c) at t0: table full, entries cannot be pruned yet -> not recorded, holdoff_full=1
	h.Fail("c", t0)
	if h.Blocked("c", t0) {
		t.Fatalf("expected Blocked(c)=false")
	}
	if m.Snapshot(0, 0).HoldoffFull != 1 {
		t.Fatalf("expected holdoff_full=1, got %d", m.Snapshot(0, 0).HoldoffFull)
	}

	// At t >= not_before(a) + max_ms (t0 + 1000 + 4000 = t0 + 5000), Fail(c) prunes old entries and records c
	tPrune := t0 + 5000
	h.Fail("c", tPrune)
	if !h.Blocked("c", tPrune) {
		t.Fatalf("expected Blocked(c)=true after prune")
	}

	// NewHoldoff max 0 -> nil, methods safe on nil
	nilH := NewHoldoff(HoldoffConfig{MaxEntries: 0}, nil, nil)
	if nilH != nil {
		t.Fatalf("expected nil for MaxEntries=0")
	}
	if nilH.Blocked("x", 100) {
		t.Fatalf("expected Blocked=false on nil")
	}
	nilH.Fail("x", 100)
	nilH.Clear("x")
	if nilH.Len() != 0 {
		t.Fatalf("expected Len=0 on nil")
	}
}

// U-AB-09: Run 8 goroutines in parallel calling Limiter.Wait, Breaker Record*/IsOpen, Holdoff Fail/Blocked/Clear under -race: no data race, no panic
func TestU_AB_09(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(1_000_000, 0))
	sleep := func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		clk.Advance(d)
		return nil
	}
	jitter := func() float64 { return 0.5 }
	m := observability.NewMetrics()
	l := NewLimiter(10000, clk, sleep)
	b := NewBreaker(BreakerConfig{Failures: 3, OpenBaseMs: 10, OpenMaxMs: 100}, clk, sleep, jitter, m)
	h := NewHoldoff(HoldoffConfig{BaseMs: 10, MaxMs: 100, MaxEntries: 1000}, jitter, m)

	var wg sync.WaitGroup
	ctx := context.Background()

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", id)
			for j := 0; j < 50; j++ {
				if _, err := l.Wait(ctx); err != nil {
					t.Errorf("goroutine %d iter %d: Limiter.Wait failed: %v", id, j, err)
				}
				if j%2 == 0 {
					b.RecordFailure()
				} else {
					b.RecordSuccess()
				}
				_ = b.IsOpen()
				if err := b.WaitClosed(ctx); err != nil {
					t.Errorf("goroutine %d iter %d: Breaker.WaitClosed failed: %v", id, j, err)
				}

				nowMs := uint64(clk.Now().UnixMilli())
				h.Fail(key, nowMs)
				_ = h.Blocked(key, nowMs)
				if j%10 == 0 {
					h.Clear(key)
				}
				_ = h.Len()
			}
		}(i)
	}

	wg.Wait()
}

// U-AB-31: Limiter rate 10, fake clock: pre-canceled ctx when bucket full -> (false, context.Canceled), 0 sleeps, next 10 Wait calls do not sleep; exhausted tokens, fake sleep cancels ctx, advances clock 100 ms and returns nil -> (true, context.Canceled), next Wait does not sleep; fake sleep returns context.Canceled -> (true, context.Canceled)
func TestU_AB_31(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)

	var sleepCount int
	var lastDur time.Duration
	var cancelFn context.CancelFunc
	mode := ""

	sleepFn := func(ctx context.Context, d time.Duration) error {
		sleepCount++
		lastDur = d
		switch mode {
		case "cancelThenNil":
			if cancelFn != nil {
				cancelFn()
			}
			clk.Advance(d)
			return nil
		case "returnCanceled":
			return context.Canceled
		default:
			return nil
		}
	}

	l := NewLimiter(10, clk, sleepFn)

	// Step 1: Bucket full. ctx canceled before call -> (false, context.Canceled), 0 sleeps
	ctx1, cancel1 := context.WithCancel(context.Background())
	cancel1()
	slept, err := l.Wait(ctx1)
	if slept {
		t.Fatalf("step 1: expected slept=false, got true")
	}
	if !errorsIs(err, context.Canceled) {
		t.Fatalf("step 1: expected context.Canceled, got %v", err)
	}
	if sleepCount != 0 {
		t.Fatalf("step 1: expected 0 sleeps, got %d", sleepCount)
	}

	// Step 2: 10 calls to Wait(context.Background()), clock unchanged -> each (false, nil), 0 sleeps
	for i := 0; i < 10; i++ {
		slept, err := l.Wait(context.Background())
		if slept {
			t.Fatalf("step 2 call %d: expected slept=false, got true", i)
		}
		if err != nil {
			t.Fatalf("step 2 call %d: unexpected error %v", i, err)
		}
	}
	if sleepCount != 0 {
		t.Fatalf("step 2: expected sleepCount=0, got %d", sleepCount)
	}

	// Step 3: mode = cancelThenNil: sleep calls cancel() on new ctx, clk.Advance(d), returns nil.
	// Call Wait(ctx) -> returns (true, context.Canceled); sleep count = 1; d = 100 ms (±1 ms)
	mode = "cancelThenNil"
	ctx3, cancel3 := context.WithCancel(context.Background())
	cancelFn = cancel3
	slept, err = l.Wait(ctx3)
	if !slept {
		t.Fatalf("step 3: expected slept=true, got false")
	}
	if !errorsIs(err, context.Canceled) {
		t.Fatalf("step 3: expected context.Canceled, got %v", err)
	}
	if sleepCount != 1 {
		t.Fatalf("step 3: expected sleepCount=1, got %d", sleepCount)
	}
	diff := math.Abs(float64(lastDur - 100*time.Millisecond))
	if diff > float64(time.Millisecond) {
		t.Fatalf("step 3: expected sleep ~100ms, got %v", lastDur)
	}

	// Step 4: Wait(context.Background()), clock unchanged -> (false, nil); sleep count remains 1
	slept, err = l.Wait(context.Background())
	if slept {
		t.Fatalf("step 4: expected slept=false, got true")
	}
	if err != nil {
		t.Fatalf("step 4: unexpected error %v", err)
	}
	if sleepCount != 1 {
		t.Fatalf("step 4: expected sleepCount=1, got %d", sleepCount)
	}

	// Step 5: mode = returnCanceled: sleep returns context.Canceled, clock not advanced.
	// Call Wait with new uncancelled ctx -> returns (true, context.Canceled); sleep count = 2
	mode = "returnCanceled"
	ctx5 := context.Background()
	slept, err = l.Wait(ctx5)
	if !slept {
		t.Fatalf("step 5: expected slept=true, got false")
	}
	if !errorsIs(err, context.Canceled) {
		t.Fatalf("step 5: expected context.Canceled, got %v", err)
	}
	if sleepCount != 2 {
		t.Fatalf("step 5: expected sleepCount=2, got %d", sleepCount)
	}
}

// U-AB-32: Breaker failures 1, base 1000, max 4000, jitter 1: opens at t0; clock reaches t0+1000, RecordFailure before any IsOpen/WaitClosed is ignored (breaker_opens=1, breaker_open=1); IsOpen=false (probing, breaker_open=0); RecordFailure -> opens 2000 ms (IsOpen=true at t0+2999, false at t0+3000), breaker_opens=2
func TestU_AB_32(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)
	m := observability.NewMetrics()
	b := NewBreaker(BreakerConfig{Failures: 1, OpenBaseMs: 1000, OpenMaxMs: 4000}, clk, nil, func() float64 { return 1.0 }, m)

	// Step 1: RecordFailure() -> IsOpen() = true; breaker_opens = 1, breaker_open = 1
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("step 1: expected IsOpen()=true")
	}
	snap := m.Snapshot(0, 0)
	if snap.BreakerOpens != 1 {
		t.Fatalf("step 1: expected BreakerOpens=1, got %d", snap.BreakerOpens)
	}
	if snap.BreakerOpen != 1 {
		t.Fatalf("step 1: expected BreakerOpen=1, got %d", snap.BreakerOpen)
	}

	// Step 2: clk.Advance(1000 ms); RecordFailure() (without prior IsOpen/WaitClosed) -> breaker_opens = 1, breaker_open = 1
	clk.Advance(1000 * time.Millisecond)
	b.RecordFailure()
	snap = m.Snapshot(0, 0)
	if snap.BreakerOpens != 1 {
		t.Fatalf("step 2: expected BreakerOpens=1, got %d", snap.BreakerOpens)
	}
	if snap.BreakerOpen != 1 {
		t.Fatalf("step 2: expected BreakerOpen=1, got %d", snap.BreakerOpen)
	}

	// Step 3: IsOpen() -> false; breaker_open = 0
	if b.IsOpen() {
		t.Fatalf("step 3: expected IsOpen()=false")
	}
	snap = m.Snapshot(0, 0)
	if snap.BreakerOpen != 0 {
		t.Fatalf("step 3: expected BreakerOpen=0, got %d", snap.BreakerOpen)
	}

	// Step 4: RecordFailure() -> IsOpen() = true; breaker_opens = 2
	b.RecordFailure()
	if !b.IsOpen() {
		t.Fatalf("step 4: expected IsOpen()=true")
	}
	snap = m.Snapshot(0, 0)
	if snap.BreakerOpens != 2 {
		t.Fatalf("step 4: expected BreakerOpens=2, got %d", snap.BreakerOpens)
	}

	// Step 5: clk.Advance(1999 ms) -> IsOpen() = true
	clk.Advance(1999 * time.Millisecond)
	if !b.IsOpen() {
		t.Fatalf("step 5: expected IsOpen()=true at t0+2999ms")
	}

	// Step 6: clk.Advance(1 ms) -> IsOpen() = false
	clk.Advance(1 * time.Millisecond)
	if b.IsOpen() {
		t.Fatalf("step 6: expected IsOpen()=false at t0+3000ms")
	}
}
