// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for scheduler scaling covering U-SS-05, U-SS-06, U-SS-11..U-SS-16.
// Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §6.1, §6.3, §6.4, §8; docs/PLANS/sched-scale/FIX_v1.md §3.4, §3.5.
// Key Invariant: SSI2, SSI3, SSI5, SSI6: Pipelined ordered dispatch, sharded filtering, bounded window, crash recovery.
// Boundary: In-memory scheduler tests using fake stores, queues, and inflight sets.

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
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

// U-SS-05: Sharding: 6 OIDs for day D (shards 0..5, 1 key each), agent_shard_count 3, index 1,
// Tick closed=D -> pushes keys for shard 1 and 4 in order; schedule_oid_foreign=4;
// ReadPageCalls=2; agent_shard_count 1 -> pushes all 6.
func TestU_SS_05(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// 6 OIDs day 1, shards 0..5
	for s := 0; s < 6; s++ {
		oid := fmt.Sprintf("1..bucket.0.%d", s)
		_ = st.Insert(ctx, oid, fmt.Sprintf("k%d", s))
	}

	cfg := &config.ResolvedConfig{
		AgentShardCount:  3,
		AgentShardIndex:  1,
		SchedulePageSize: 10,
	}
	clk := clock.NewFakeClock(time.Unix(2*86400+100, 0))
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	sched := NewScheduler(cfg, 86400, clk, st, q, inf, m, nil)

	// Tick with closed=1
	err := sched.Tick(ctx, 1)
	if err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	// Should only push keys for shard 1 and shard 4
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs in queue, got %d", q.Len())
	}
	j1, _ := q.Pop(ctx)
	j2, _ := q.Pop(ctx)
	if j1.Shard != 1 || j1.Key != "k1" {
		t.Fatalf("expected job 1 with shard 1 key k1, got shard %d key %s", j1.Shard, j1.Key)
	}
	if j2.Shard != 4 || j2.Key != "k4" {
		t.Fatalf("expected job 2 with shard 4 key k4, got shard %d key %s", j2.Shard, j2.Key)
	}

	snap := m.Snapshot(0, 0)
	if snap.ScheduleOidForeign != 4 {
		t.Fatalf("expected schedule_oid_foreign=4, got %d", snap.ScheduleOidForeign)
	}
	if st.ReadPageCalls() != 2 {
		t.Fatalf("expected ReadPageCalls=2, got %d", st.ReadPageCalls())
	}

	// Now agent_shard_count = 1 -> pushes all 6
	cfgAll := &config.ResolvedConfig{
		AgentShardCount:  1,
		AgentShardIndex:  0,
		SchedulePageSize: 10,
	}
	mAll := observability.NewMetrics()
	qAll := queue.NewChannelQueue(100)
	infAll := inflight.NewSet()
	schedAll := NewScheduler(cfgAll, 86400, clk, st, qAll, infAll, mAll, nil)

	err = schedAll.Tick(ctx, 1)
	if err != nil {
		t.Fatalf("Tick failed: %v", err)
	}
	if qAll.Len() != 6 {
		t.Fatalf("expected 6 jobs in queue for count 1, got %d", qAll.Len())
	}
}

// U-SS-06: RunPass (once) with agent_shard_count 2 index 0: pushes only even shards;
// odd shard empty closed OIDs are not removed (RemoveOIDCalls=0 for them).
func TestU_SS_06(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// Even shards: have keys
	_ = st.Insert(ctx, "1..b.0.0", "k0")
	_ = st.Insert(ctx, "1..b.0.2", "k2")

	// Odd shards: empty closed day
	_ = st.Insert(ctx, "1..b.0.1", "temp")
	_ = st.DeleteKey(ctx, "1..b.0.1", "temp")
	_ = st.Insert(ctx, "1..b.0.3", "temp")
	_ = st.DeleteKey(ctx, "1..b.0.3", "temp")

	cfg := &config.ResolvedConfig{
		AgentShardCount:  2,
		AgentShardIndex:  0,
		SchedulePageSize: 10,
	}
	// Day 1 is closed when now is Day 2
	tDay2 := time.Unix(2*86400+100, 0)
	clk := clock.NewFakeClock(tDay2)
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	sched := NewScheduler(cfg, 86400, clk, st, q, inf, m, nil)

	err := sched.RunPass(ctx, Selection{ClosedDay: 1})
	if err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}

	// Only even shards pushed
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs in queue, got %d", q.Len())
	}
	j0, _ := q.Pop(ctx)
	j2, _ := q.Pop(ctx)
	if j0.Key != "k0" || j2.Key != "k2" {
		t.Fatalf("expected keys k0 and k2, got %s and %s", j0.Key, j2.Key)
	}

	// Odd shard empty OIDs were skipped by listDue, so RemoveOIDIfVersion was never called for them
	if st.RemoveOIDCalls() != 0 {
		t.Fatalf("expected RemoveOIDCalls=0 for odd shards, got %d", st.RemoveOIDCalls())
	}

	// Check odd shard OIDs still exist
	oidsLeft := 0
	_ = st.ListOIDs(ctx, func(oid string) error {
		if oid == "1..b.0.1" || oid == "1..b.0.3" {
			oidsLeft++
		}
		return nil
	})
	if oidsLeft != 2 {
		t.Fatalf("expected 2 odd shard OIDs to remain, got %d", oidsLeft)
	}
}

// U-SS-11: Tick with unstarted reaper: 100 empty OIDs for day D-1 and 1 OID for day D with key k, closed=D ->
// k is pushed on first Tick; RemoveOIDCalls=0; reaper PendingLen=100; schedule_due_oids=1.
func TestU_SS_11(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// 100 empty OIDs for day 1
	for i := 0; i < 100; i++ {
		oid := fmt.Sprintf("1..b%d.0.0", i)
		_ = st.Insert(ctx, oid, "t")
		_ = st.DeleteKey(ctx, oid, "t")
	}

	// 1 OID day 2 with key k
	_ = st.Insert(ctx, "2..b.0.0", "k")

	cfg := &config.ResolvedConfig{
		SchedulePageSize: 10,
	}
	// Day 2 closed
	clk := clock.NewFakeClock(time.Unix(3*86400+100, 0))
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	reapStore := store.NewFakeScheduleStore()
	r := NewReaper([]store.ScheduleStore{reapStore}, 200, nil, m, nil)

	sched := NewScheduler(cfg, 86400, clk, st, q, inf, m, nil)
	sched.SetReaper(r)

	err := sched.Tick(ctx, 2)
	if err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	// Key k pushed
	if q.Len() != 1 {
		t.Fatalf("expected 1 job pushed, got %d", q.Len())
	}
	j, _ := q.Pop(ctx)
	if j.Key != "k" {
		t.Fatalf("expected key k, got %s", j.Key)
	}

	if st.RemoveOIDCalls() != 0 {
		t.Fatalf("expected RemoveOIDCalls=0 on primary store, got %d", st.RemoveOIDCalls())
	}
	if r.PendingLen() != 100 {
		t.Fatalf("expected reaper PendingLen()=100, got %d", r.PendingLen())
	}

	snap := m.Snapshot(0, 0)
	if snap.ScheduleDueOids != 1 {
		t.Fatalf("expected schedule_due_oids=1, got %d", snap.ScheduleDueOids)
	}
}

// U-SS-12: Tick with reaper capacity 10 unstarted, 20 empty OIDs for day D-1: 10 Accepted,
// schedule_reap_queue_full=10, schedule_due_oids=10; start reaper, wait for schedule_oid_removed=10;
// Tick 2 (same closed) -> remaining 10 OIDs Accepted, schedule_due_oids=0.
func TestU_SS_12(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// 20 empty OIDs for day 1
	for i := 0; i < 20; i++ {
		oid := fmt.Sprintf("1..b%02d.0.0", i)
		_ = st.Insert(ctx, oid, "t")
		_ = st.DeleteKey(ctx, oid, "t")
	}

	cfg := &config.ResolvedConfig{
		SchedulePageSize: 10,
	}
	clk := clock.NewFakeClock(time.Unix(3*86400+100, 0))
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	// Reaper with capacity 10 (sharing data with st so it can remove)
	reapStore := store.NewFakeScheduleStore()
	reapStore.ShareDataFrom(st)
	r := NewReaper([]store.ScheduleStore{reapStore}, 10, nil, m, nil)

	sched := NewScheduler(cfg, 86400, clk, st, q, inf, m, nil)
	sched.SetReaper(r)

	// Tick 1 (closed=2): 10 accepted, 10 full
	err := sched.Tick(ctx, 2)
	if err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}

	snap1 := m.Snapshot(0, 0)
	if snap1.ScheduleReapQueueFull != 10 {
		t.Fatalf("expected schedule_reap_queue_full=10, got %d", snap1.ScheduleReapQueueFull)
	}
	if snap1.ScheduleDueOids != 10 {
		t.Fatalf("expected schedule_due_oids=10, got %d", snap1.ScheduleDueOids)
	}

	// Start reaper, wait for 10 removed via onItemDone
	doneCh := make(chan string, 20)
	r.onItemDone = func(oid string) {
		doneCh <- oid
	}

	reapCtx, cancelReap := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancelReap()
		r.Wait()
	})
	r.Start(reapCtx)

	for i := 0; i < 10; i++ {
		recvWithin(t, doneCh, fmt.Sprintf("first 10 items (%d)", i))
	}
	if m.Snapshot(0, 0).ScheduleOidRemoved != 10 {
		t.Fatalf("expected schedule_oid_removed == 10 before Tick 2, got %d", m.Snapshot(0, 0).ScheduleOidRemoved)
	}

	// Tick 2 (same closed): remaining 10 OIDs accepted into reaper
	err = sched.Tick(ctx, 2)
	if err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}

	snap2 := m.Snapshot(0, 0)
	if snap2.ScheduleDueOids != 0 {
		t.Fatalf("expected schedule_due_oids=0, got %d", snap2.ScheduleDueOids)
	}

	for i := 0; i < 10; i++ {
		recvWithin(t, doneCh, fmt.Sprintf("second 10 items (%d)", i))
	}

	snap3 := m.Snapshot(0, 0)
	if snap3.ScheduleOidRemoved != 20 {
		t.Fatalf("expected schedule_oid_removed == 20, got %d", snap3.ScheduleOidRemoved)
	}
	if r.PendingLen() != 0 {
		t.Fatalf("expected r.PendingLen() == 0, got %d", r.PendingLen())
	}
	var oidsRemaining []string
	_ = st.ListOIDs(ctx, func(oid string) error {
		oidsRemaining = append(oidsRemaining, oid)
		return nil
	})
	if len(oidsRemaining) != 0 {
		t.Fatalf("expected st.ListOIDs to have no OIDs remaining, found %v", oidsRemaining)
	}
}

// U-SS-13: Relist skips OIDs pending in reaper: Tick 1 with 5 empty OIDs + 1 OID with key (reaper unstarted);
// Tick 2 with closed+1 (relist) -> ReadPageCalls of Tick 2 only includes OID with key (exactly 1 call), 5 empty OIDs not re-read.
func TestU_SS_13(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// 5 empty OIDs day 1
	for i := 0; i < 5; i++ {
		oid := fmt.Sprintf("1..empty%d.0.0", i)
		_ = st.Insert(ctx, oid, "t")
		_ = st.DeleteKey(ctx, oid, "t")
	}

	// 1 OID day 1 with key
	_ = st.Insert(ctx, "1..has_key.0.0", "k")

	cfg := &config.ResolvedConfig{
		SchedulePageSize: 10,
	}
	clk := clock.NewFakeClock(time.Unix(2*86400+100, 0))
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	reapStore := store.NewFakeScheduleStore()
	r := NewReaper([]store.ScheduleStore{reapStore}, 20, nil, m, nil)

	sched := NewScheduler(cfg, 86400, clk, st, q, inf, m, nil)
	sched.SetReaper(r)

	// Tick 1 (closed=1): 5 empty OIDs enqueued in reaper
	err := sched.Tick(ctx, 1)
	if err != nil {
		t.Fatalf("Tick 1 failed: %v", err)
	}
	if r.PendingLen() != 5 {
		t.Fatalf("expected reaper PendingLen=5, got %d", r.PendingLen())
	}

	callsBefore := st.ReadPageCalls()

	// Tick 2 with closed=2 triggers relist
	err = sched.Tick(ctx, 2)
	if err != nil {
		t.Fatalf("Tick 2 failed: %v", err)
	}

	callsAfter := st.ReadPageCalls()
	callsInTick2 := callsAfter - callsBefore

	if callsInTick2 != 1 {
		t.Fatalf("expected exactly 1 ReadPageCall during Tick 2, got %d", callsInTick2)
	}
}

// U-SS-14: No reaper (inline): empty closed OID removed via RemoveOIDIfVersion, schedule_oid_removed=1;
// other OID has RemoveOIDHook inserting key before remove -> ErrVersionMismatch, OID and key retained,
// schedule_reap_version_mismatch=1, OID remains in cache (counted by schedule_due_oids).
func TestU_SS_14(t *testing.T) {
	ctx := context.Background()
	st := store.NewFakeScheduleStore()

	// OID 1: empty day 1
	_ = st.Insert(ctx, "1..oid1.0.0", "t")
	_ = st.DeleteKey(ctx, "1..oid1.0.0", "t")

	// OID 2: empty day 1
	_ = st.Insert(ctx, "1..oid2.0.0", "t")
	_ = st.DeleteKey(ctx, "1..oid2.0.0", "t")

	// Hook inserts key into oid2 before remove
	st.RemoveOIDHook = func(n int, oid string) error {
		if oid == "1..oid2.0.0" {
			_ = st.Insert(ctx, oid, "injected_key")
		}
		return nil
	}

	cfg := &config.ResolvedConfig{
		SchedulePageSize: 10,
	}
	clk := clock.NewFakeClock(time.Unix(2*86400+100, 0))
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	sched := NewScheduler(cfg, 86400, clk, st, q, inf, m, nil)
	// No reaper -> inline removal

	err := sched.Tick(ctx, 1)
	if err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	snap := m.Snapshot(0, 0)
	if snap.ScheduleOidRemoved != 1 {
		t.Fatalf("expected schedule_oid_removed=1, got %d", snap.ScheduleOidRemoved)
	}
	if snap.ScheduleReapVersionMismatch != 1 {
		t.Fatalf("expected schedule_reap_version_mismatch=1, got %d", snap.ScheduleReapVersionMismatch)
	}

	// Check oid2 and injected_key still exist
	hasKey, _ := st.HasKey(ctx, "1..oid2.0.0", "injected_key")
	if !hasKey {
		t.Fatal("expected injected_key to remain in oid2")
	}

	if snap.ScheduleDueOids != 1 {
		t.Fatalf("expected schedule_due_oids=1 (oid2 kept in cache), got %d", snap.ScheduleDueOids)
	}
}

type trackingQueue struct {
	queue.JobQueue
	onPush func(j job.Job)
}

func (tq *trackingQueue) Push(ctx context.Context, j job.Job) error {
	err := tq.JobQueue.Push(ctx, j)
	if err == nil && tq.onPush != nil {
		tq.onPush(j)
	}
	return err
}

// U-SS-15: Pipeline K=4 (4 fake stores sharing data): 12 OIDs with 1 key each;
// ReadPageHook blocks each call and test releases in reverse order in each window ->
// push order strictly equals (D, OID) order; maximum observed concurrent reads = 4 and no
// OID index >= next+4 is read before OID next is processed.
func TestU_SS_15(t *testing.T) {
	ctx := context.Background()
	baseStore := store.NewFakeScheduleStore()

	// 12 OIDs: 1..b00.0.0 through 1..b11.0.0
	for i := 0; i < 12; i++ {
		oid := fmt.Sprintf("1..b%02d.0.0", i)
		_ = baseStore.Insert(ctx, oid, fmt.Sprintf("k%02d", i))
	}

	K := 4
	scanStores := make([]store.ScheduleStore, K)

	var activeReads atomic.Int32
	var maxActiveReads atomic.Int32
	var windowViolation atomic.Bool
	var nextNeeded atomic.Int32

	// Channels to control releases for each OID index
	readStarted := make([]chan struct{}, 12)
	releaseRead := make([]chan struct{}, 12)
	for i := 0; i < 12; i++ {
		readStarted[i] = make(chan struct{}, 1)
		releaseRead[i] = make(chan struct{})
	}

	stop := make(chan struct{})
	var stopOnce sync.Once
	closeStop := func() {
		stopOnce.Do(func() {
			close(stop)
		})
	}

	releaseOnce := make([]sync.Once, 12)
	closeRelease := func(idx int) {
		releaseOnce[idx].Do(func() {
			close(releaseRead[idx])
		})
	}

	for w := 0; w < K; w++ {
		fs := store.NewFakeScheduleStore()
		fs.ShareDataFrom(baseStore)

		fs.ReadPageHook = func(n int, oid, startAfter string, max int) error {
			cur := activeReads.Add(1)
			for {
				oldMax := maxActiveReads.Load()
				if cur <= oldMax || maxActiveReads.CompareAndSwap(oldMax, cur) {
					break
				}
			}

			// Parse index from oid
			var idx int
			_, _ = fmt.Sscanf(oid, "1..b%02d.0.0", &idx)

			// Check window invariant: no OID index >= next + 4 can be read before OID next is processed
			currentNext := nextNeeded.Load()
			if int32(idx) >= currentNext+int32(K) {
				windowViolation.Store(true)
			}

			select {
			case readStarted[idx] <- struct{}{}:
			default:
			}
			select {
			case <-releaseRead[idx]:
			case <-stop:
			}

			activeReads.Add(-1)
			return nil
		}
		scanStores[w] = fs
	}

	cfg := &config.ResolvedConfig{
		SchedulerScanConcurrency: K,
		SchedulePageSize:         10,
	}
	clk := clock.NewFakeClock(time.Unix(2*86400+100, 0))
	m := observability.NewMetrics()
	baseQ := queue.NewChannelQueue(100)
	tq := &trackingQueue{
		JobQueue: baseQ,
		onPush: func(j job.Job) {
			nextNeeded.Add(1)
		},
	}
	inf := inflight.NewSet()

	sched := NewScheduler(cfg, 86400, clk, baseStore, tq, inf, m, nil)
	sched.SetScanStores(scanStores)

	tickErrCh := make(chan error, 1)
	goroutineExited := make(chan struct{})
	t.Cleanup(func() {
		closeStop()
		for i := 0; i < 12; i++ {
			closeRelease(i)
		}
		select {
		case <-goroutineExited:
		case <-time.After(5 * time.Second):
			t.Errorf("goroutine leak: Tick did not return within 5s")
		}
	})

	go func() {
		defer close(goroutineExited)
		tickErrCh <- sched.Tick(ctx, 1)
	}()

	// Release each window of 4 OIDs in reverse order:
	// Window 1: 0..3 -> release 3, 2, 1, 0
	// Window 2: 4..7 -> release 7, 6, 5, 4
	// Window 3: 8..11 -> release 11, 10, 9, 8
	for win := 0; win < 3; win++ {
		start := win * K
		// Wait for all K reads in the window to start
		for i := 0; i < K; i++ {
			recvWithin(t, readStarted[start+i], fmt.Sprintf("readStarted[%d]", start+i))
		}
		// Release them in reverse order
		for i := K - 1; i >= 0; i-- {
			closeRelease(start + i)
		}
	}

	err := recvWithin(t, tickErrCh, "tickErrCh")
	if err != nil {
		t.Fatalf("Tick failed: %v", err)
	}

	if windowViolation.Load() {
		t.Fatal("window violation: OID index >= next + 4 was read before next was processed")
	}

	if maxActiveReads.Load() > int32(K) {
		t.Fatalf("expected max concurrent reads <= %d, got %d", K, maxActiveReads.Load())
	}

	// Verify push order is strictly ascending (D, OID) order: k00 .. k11
	if tq.Len() != 12 {
		t.Fatalf("expected 12 jobs in queue, got %d", tq.Len())
	}
	for i := 0; i < 12; i++ {
		j, _ := tq.Pop(ctx)
		expectedKey := fmt.Sprintf("k%02d", i)
		if j.Key != expectedKey {
			t.Fatalf("expected job %d key %s, got %s", i, expectedKey, j.Key)
		}
	}
}

// U-SS-16: Cancel context while K=4 readers blocked by hook -> Tick returns context.Canceled;
// running hook count at moment of return = 0; cache retains all OIDs, inflight.Len()=0.
func TestU_SS_16(t *testing.T) {
	baseStore := store.NewFakeScheduleStore()

	for i := 0; i < 12; i++ {
		oid := fmt.Sprintf("1..b%02d.0.0", i)
		_ = baseStore.Insert(context.Background(), oid, fmt.Sprintf("k%02d", i))
	}

	K := 4
	scanStores := make([]store.ScheduleStore, K)

	var runningHooks atomic.Int32
	allHooksReady := make(chan struct{})
	var readyCount atomic.Int32

	tickCtx, cancelTick := context.WithCancel(context.Background())

	for w := 0; w < K; w++ {
		fs := store.NewFakeScheduleStore()
		fs.ShareDataFrom(baseStore)

		fs.ReadPageHook = func(n int, oid, startAfter string, max int) error {
			runningHooks.Add(1)
			defer runningHooks.Add(-1)

			if readyCount.Add(1) == int32(K) {
				close(allHooksReady)
			}

			// Block until context is canceled
			<-tickCtx.Done()
			return tickCtx.Err()
		}
		scanStores[w] = fs
	}

	cfg := &config.ResolvedConfig{
		SchedulerScanConcurrency: K,
		SchedulePageSize:         10,
	}
	clk := clock.NewFakeClock(time.Unix(2*86400+100, 0))
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(100)
	inf := inflight.NewSet()

	sched := NewScheduler(cfg, 86400, clk, baseStore, q, inf, m, nil)
	sched.SetScanStores(scanStores)

	tickErrCh := make(chan error, 1)
	goroutineExited := make(chan struct{})
	t.Cleanup(func() {
		cancelTick()
		select {
		case <-goroutineExited:
		case <-time.After(5 * time.Second):
			t.Errorf("goroutine leak: Tick did not return within 5s")
		}
	})

	go func() {
		defer close(goroutineExited)
		tickErrCh <- sched.Tick(tickCtx, 1)
	}()

	// Wait until all K readers are blocked in the hook
	recvWithin(t, allHooksReady, "allHooksReady")

	// Cancel the context while K readers are blocked
	cancelTick()

	err := recvWithin(t, tickErrCh, "tickErrCh")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Invariant: at the moment Tick returns, count of running hooks is 0
	if runningHooks.Load() != 0 {
		t.Fatalf("expected 0 running hooks when Tick returned, got %d", runningHooks.Load())
	}

	// Cache retains all 12 OIDs
	snap := m.Snapshot(0, 0)
	if snap.ScheduleDueOids != 12 {
		t.Fatalf("expected schedule_due_oids=12, got %d", snap.ScheduleDueOids)
	}

	if inf.Len() != 0 {
		t.Fatalf("expected inflight.Len()=0, got %d", inf.Len())
	}
}

// U-SS-22: schedule_due_oids drops to 0 when relist returns empty.
func TestU_SS_22(t *testing.T) {
	ctx := context.Background()
	ds := int64(86400)
	clk := clock.NewFakeClock(time.Unix(3*86400+100, 0))
	cfg := &config.ResolvedConfig{
		SchedulerTickMs:          1000,
		CloseGraceMs:             0,
		SchedulePageSize:         10,
		AgentShardCount:          1,
		AgentShardIndex:          0,
		SchedulerScanConcurrency: 1,
	}

	// Part 1: relist becomes empty
	st := store.NewFakeScheduleStore()
	_ = st.Insert(ctx, "1..b.0.0", "k1")
	m := observability.NewMetrics()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	sched := NewScheduler(cfg, ds, clk, st, q, inf, m, nil)

	err := sched.Tick(ctx, 1)
	if err != nil {
		t.Fatalf("first Tick failed: %v", err)
	}
	snap := m.Snapshot(0, 0)
	if snap.ScheduleDueOids != 1 {
		t.Fatalf("expected ScheduleDueOids=1 after first tick, got %d", snap.ScheduleDueOids)
	}

	// Remove key and OID from store
	_ = st.DeleteKey(ctx, "1..b.0.0", "k1")
	_ = st.RemoveOID(ctx, "1..b.0.0")

	prevListCalls := st.ListCalls()
	err = sched.Tick(ctx, 2)
	if err != nil {
		t.Fatalf("second Tick failed: %v", err)
	}
	if st.ListCalls() != prevListCalls+1 {
		t.Fatalf("expected ListCalls to increment by 1, prev=%d, curr=%d", prevListCalls, st.ListCalls())
	}
	snap2 := m.Snapshot(0, 0)
	if snap2.ScheduleDueOids != 0 {
		t.Fatalf("expected ScheduleDueOids=0 after relist empty, got %d", snap2.ScheduleDueOids)
	}

	// Part 2: new scheduler with empty store and preset metric 5
	m2 := observability.NewMetrics()
	m2.SetScheduleDueOids(5)
	st2 := store.NewFakeScheduleStore()
	q2 := queue.NewChannelQueue(10)
	inf2 := inflight.NewSet()
	sched2 := NewScheduler(cfg, ds, clk, st2, q2, inf2, m2, nil)

	err = sched2.Tick(ctx, 1)
	if err != nil {
		t.Fatalf("initial Tick on empty store failed: %v", err)
	}
	snap3 := m2.Snapshot(0, 0)
	if snap3.ScheduleDueOids != 0 {
		t.Fatalf("expected ScheduleDueOids=0 on initial tick with empty store, got %d", snap3.ScheduleDueOids)
	}
}
