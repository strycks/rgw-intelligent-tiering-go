// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for background Reaper covering U-SS-07..U-SS-10.
// Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §6.2, §8; docs/PLANS/sched-scale/FIX_v1.md §3.4, §3.5.
// Key Invariant: SSI1, SSI4, SSI5: Safe background deletion with version check, bounded queue, per-worker store.
// Boundary: In-memory scheduler tests using fake stores, fake clock, and dispatch limiter.

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

// U-SS-07: Reaper capacity 2, unstarted: Enqueue a -> Accepted, duplicate a -> AlreadyPending, b -> Accepted, c -> Full; metrics and pending match.
func TestU_SS_07(t *testing.T) {
	st := store.NewFakeScheduleStore()
	m := observability.NewMetrics()
	r := NewReaper([]store.ScheduleStore{st}, 2, nil, m, nil)
	if r == nil {
		t.Fatal("expected non-nil reaper")
	}

	// 1. Enqueue a -> Accepted
	resA1 := r.Enqueue("a", 1)
	if resA1 != ReapAccepted {
		t.Fatalf("expected ReapAccepted for a, got %v", resA1)
	}

	// 2. Enqueue a again -> AlreadyPending
	resA2 := r.Enqueue("a", 1)
	if resA2 != ReapAlreadyPending {
		t.Fatalf("expected ReapAlreadyPending for duplicate a, got %v", resA2)
	}

	// 3. Enqueue b -> Accepted
	resB := r.Enqueue("b", 1)
	if resB != ReapAccepted {
		t.Fatalf("expected ReapAccepted for b, got %v", resB)
	}

	// 4. Enqueue c -> Full
	resC := r.Enqueue("c", 1)
	if resC != ReapFull {
		t.Fatalf("expected ReapFull for c, got %v", resC)
	}

	// Metric checks
	snap := m.Snapshot(0, 0)
	if snap.ScheduleReapEnqueued != 2 {
		t.Fatalf("expected schedule_reap_enqueued=2, got %d", snap.ScheduleReapEnqueued)
	}
	if snap.ScheduleReapQueueFull != 1 {
		t.Fatalf("expected schedule_reap_queue_full=1, got %d", snap.ScheduleReapQueueFull)
	}
	if snap.ScheduleReapPending != 2 {
		t.Fatalf("expected schedule_reap_pending=2, got %d", snap.ScheduleReapPending)
	}

	// Pending checks
	if !r.Pending("a") {
		t.Fatal("expected Pending(a)=true")
	}
	if r.Pending("c") {
		t.Fatal("expected Pending(c)=false")
	}
	if r.PendingLen() != 2 {
		t.Fatalf("expected PendingLen()=2, got %d", r.PendingLen())
	}
}

// U-SS-08: Reaper Start with 1 store: OID a removed, OID b version mismatch retains key, OID c transient error logs diag.
func TestU_SS_08(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// a: empty OID with version 1
	_ = st.Insert(ctx, "a", "k")
	_ = st.DeleteKey(ctx, "a", "k")
	_, _, verA, _ := st.ReadPageVersioned(ctx, "a", "", 10)

	// b: empty initially, but will be modified before removal
	_ = st.Insert(ctx, "b", "k1")
	_ = st.DeleteKey(ctx, "b", "k1")
	_, _, verB, _ := st.ReadPageVersioned(ctx, "b", "", 10)
	// Mutate b so stored version increments
	_ = st.Insert(ctx, "b", "k2")

	// c: transient error
	_ = st.Insert(ctx, "c", "k")
	_ = st.DeleteKey(ctx, "c", "k")
	_, _, verC, _ := st.ReadPageVersioned(ctx, "c", "", 10)

	m := observability.NewMetrics()
	var logBuf bytes.Buffer
	logger := observability.NewLogger(&logBuf)

	r := NewReaper([]store.ScheduleStore{st}, 10, nil, m, logger)
	doneCh := make(chan string, 3)
	r.onItemDone = func(oid string) {
		doneCh <- oid
	}

	reapCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		r.Wait()
	})

	r.Start(reapCtx)

	r.Enqueue("a", verA)
	recvWithin(t, doneCh, "a")

	r.Enqueue("b", verB)
	recvWithin(t, doneCh, "b")

	st.NextRemoveOIDError = errors.New("simulated rados failure")
	r.Enqueue("c", verC)
	recvWithin(t, doneCh, "c")

	cancel()
	r.Wait()

	snap := m.Snapshot(0, 0)
	if snap.ScheduleOidRemoved != 1 {
		t.Fatalf("expected schedule_oid_removed=1, got %d", snap.ScheduleOidRemoved)
	}
	if snap.ScheduleReapVersionMismatch != 1 {
		t.Fatalf("expected schedule_reap_version_mismatch=1, got %d", snap.ScheduleReapVersionMismatch)
	}
	if snap.ScheduleReapErrors != 1 {
		t.Fatalf("expected schedule_reap_errors=1, got %d", snap.ScheduleReapErrors)
	}

	// Check a is absent from store (ver 0)
	_, _, verAEnd, _ := st.ReadPageVersioned(ctx, "a", "", 10)
	if verAEnd != 0 {
		t.Fatalf("expected a to be deleted (ver 0), got ver %d", verAEnd)
	}

	// Check b still has key k2
	hasB, _ := st.HasKey(ctx, "b", "k2")
	if !hasB {
		t.Fatal("expected b to retain key k2 after version mismatch")
	}

	// Check c still exists
	_, _, verCEnd, _ := st.ReadPageVersioned(ctx, "c", "", 10)
	if verCEnd == 0 {
		t.Fatal("expected c to still exist after error")
	}

	// Diag log check
	logStr := logBuf.String()
	if !bytes.Contains([]byte(logStr), []byte(`"op":"remove_oid"`)) ||
		!bytes.Contains([]byte(logStr), []byte(`"level":"warn"`)) ||
		!bytes.Contains([]byte(logStr), []byte(`"oid":"c"`)) {
		t.Fatalf("expected diag log with op=remove_oid level=warn oid=c, got %s", logStr)
	}

	if r.Pending("a") || r.Pending("b") || r.Pending("c") {
		t.Fatal("expected Pending(a/b/c) all false")
	}
	if snap.ScheduleReapPending != 0 {
		t.Fatalf("expected schedule_reap_pending=0, got %d", snap.ScheduleReapPending)
	}
}

// U-SS-09: Reaper with Limiter rate 2: 5 OIDs removed with 1500ms total fake sleep.
func TestU_SS_09(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	oids := []string{"oid1", "oid2", "oid3", "oid4", "oid5"}
	vers := make([]uint64, 5)
	for i, o := range oids {
		_ = st.Insert(ctx, o, "k")
		_ = st.DeleteKey(ctx, o, "k")
		_, _, ver, _ := st.ReadPageVersioned(ctx, o, "", 10)
		vers[i] = ver
	}

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFakeClock(t0)

	var mu sync.Mutex
	var totalSleep time.Duration
	fakeSleep := func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		totalSleep += d
		clk.Advance(d)
		mu.Unlock()
		return nil
	}

	lim := dispatch.NewLimiter(2, clk, fakeSleep)
	m := observability.NewMetrics()
	r := NewReaper([]store.ScheduleStore{st}, 10, lim, m, nil)
	doneCh := make(chan string, 5)
	r.onItemDone = func(oid string) {
		doneCh <- oid
	}

	reapCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		r.Wait()
	})

	r.Start(reapCtx)

	for i, o := range oids {
		r.Enqueue(o, vers[i])
	}

	for i := 0; i < 5; i++ {
		recvWithin(t, doneCh, fmt.Sprintf("oid%d", i+1))
	}

	cancel()
	r.Wait()

	snap := m.Snapshot(0, 0)
	if snap.ScheduleOidRemoved != 5 {
		t.Fatalf("expected schedule_oid_removed=5, got %d", snap.ScheduleOidRemoved)
	}
	if r.PendingLen() != 0 {
		t.Fatalf("expected PendingLen()==0, got %d", r.PendingLen())
	}
	if snap.ScheduleReapPending != 0 {
		t.Fatalf("expected schedule_reap_pending==0, got %d", snap.ScheduleReapPending)
	}

	mu.Lock()
	slept := totalSleep
	mu.Unlock()

	expectedSleep := 1500 * time.Millisecond
	if slept != expectedSleep {
		t.Fatalf("expected total sleep %v, got %v", expectedSleep, slept)
	}
}

// U-SS-10: Reaper with 2 stores: RemoveOIDHook blocks until release, canceling context while items active.
func TestU_SS_10(t *testing.T) {
	st0 := store.NewFakeScheduleStore()
	st1 := store.NewFakeScheduleStore()

	var running0, running1 int32
	var overlapped atomic.Bool
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	stop := make(chan struct{})

	var releaseOnce sync.Once
	closeRelease := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}

	var stopOnce sync.Once
	closeStop := func() {
		stopOnce.Do(func() {
			close(stop)
		})
	}

	st0.RemoveOIDHook = func(n int, oid string) error {
		cur := atomic.AddInt32(&running0, 1)
		if cur > 1 {
			overlapped.Store(true)
		}
		entered <- struct{}{}
		select {
		case <-release:
		case <-stop:
		}
		atomic.AddInt32(&running0, -1)
		return nil
	}

	st1.RemoveOIDHook = func(n int, oid string) error {
		cur := atomic.AddInt32(&running1, 1)
		if cur > 1 {
			overlapped.Store(true)
		}
		entered <- struct{}{}
		select {
		case <-release:
		case <-stop:
		}
		atomic.AddInt32(&running1, -1)
		return nil
	}

	r := NewReaper([]store.ScheduleStore{st0, st1}, 5, nil, nil, nil)
	reapCtx, cancel := context.WithCancel(context.Background())

	t.Cleanup(func() {
		cancel()
		closeStop()
		closeRelease()
		r.Wait()
	})

	// Enqueue 5 items
	for i := 1; i <= 5; i++ {
		r.Enqueue(string(rune('a'+i-1)), 1)
	}

	r.Start(reapCtx)

	// Wait until 2 items are running in the hooks (one per store)
	recvWithin(t, entered, "st0 entered")
	recvWithin(t, entered, "st1 entered")

	// Cancel context while 2 items are active and 3 items remain in the channel
	cancel()

	waitDone := make(chan struct{})
	go func() {
		r.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		t.Fatal("Wait should not return before hooks are released")
	case <-time.After(50 * time.Millisecond):
		// Expected: blocked waiting for hooks to complete
	}

	// Release the hooks
	closeRelease()

	// Wait should now return promptly
	select {
	case <-waitDone:
		// OK
	case <-time.After(5 * time.Second):
		t.Fatal("Wait timed out after releasing hooks")
	}

	if overlapped.Load() {
		t.Fatal("store was used by multiple goroutines concurrently")
	}

	totalRemoves := st0.RemoveOIDCalls() + st1.RemoveOIDCalls()
	if totalRemoves != 2 {
		t.Fatalf("expected RemoveOIDCalls=2, got %d", totalRemoves)
	}
}

func recvWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
	var zero T
	return zero
}

// U-SS-21: Pending gauge consistency under concurrency (50 rounds).
func TestU_SS_21(t *testing.T) {
	for round := 0; round < 50; round++ {
		m := observability.NewMetrics()
		stores := make([]store.ScheduleStore, 4)
		for i := 0; i < 4; i++ {
			stores[i] = store.NewFakeScheduleStore()
		}
		r := NewReaper(stores, 1000, nil, m, nil)
		if r == nil {
			t.Fatal("expected non-nil reaper")
		}

		doneCh := make(chan string, 800)
		r.onItemDone = func(oid string) {
			doneCh <- oid
		}

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(gid int) {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					oid := fmt.Sprintf("1..g%d.0.%d", gid, i)
					res := r.Enqueue(oid, 0)
					if res != ReapAccepted {
						t.Errorf("expected ReapAccepted for %s, got %v", oid, res)
					}
				}
			}(g)
		}
		wg.Wait()

		snap := m.Snapshot(0, 0)
		if snap.ScheduleReapPending != 800 {
			t.Fatalf("round %d: expected ScheduleReapPending=800, got %d", round, snap.ScheduleReapPending)
		}
		if r.PendingLen() != 800 {
			t.Fatalf("round %d: expected PendingLen=800, got %d", round, r.PendingLen())
		}

		ctx, cancel := context.WithCancel(context.Background())
		r.Start(ctx)

		for i := 0; i < 800; i++ {
			recvWithin(t, doneCh, fmt.Sprintf("item %d done", i))
		}

		cancel()
		r.Wait()

		snapEnd := m.Snapshot(0, 0)
		if snapEnd.ScheduleReapPending != 0 {
			t.Fatalf("round %d: expected ScheduleReapPending=0, got %d", round, snapEnd.ScheduleReapPending)
		}
		if r.PendingLen() != 0 {
			t.Fatalf("round %d: expected PendingLen=0, got %d", round, r.PendingLen())
		}
		if snapEnd.ScheduleOidRemoved != 800 {
			t.Fatalf("round %d: expected ScheduleOidRemoved=800, got %d", round, snapEnd.ScheduleOidRemoved)
		}
	}
}
