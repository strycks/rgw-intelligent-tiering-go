// SPDX-License-Identifier: LGPL-2.1-or-later

package ingest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func TestProcessLockExclusive(t *testing.T) {
	tmpDir := t.TempDir()
	lockPath := filepath.Join(tmpDir, "test.lock")

	lock1, err := AcquireProcessLock(lockPath)
	if err != nil {
		t.Fatalf("first lock acquire failed: %v", err)
	}
	defer lock1.Release()

	// Second instance should fail
	_, err = AcquireProcessLock(lockPath)
	if err == nil {
		t.Fatal("expected second lock acquire to fail, got nil")
	}

	// Release first lock
	if err := lock1.Release(); err != nil {
		t.Fatalf("release lock1 failed: %v", err)
	}

	// Now second lock should succeed
	lock2, err := AcquireProcessLock(lockPath)
	if err != nil {
		t.Fatalf("subsequent lock acquire failed: %v", err)
	}
	_ = lock2.Release()
}

func TestIngestConcurrentDeliveryAndHandoff(t *testing.T) {
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "access.sock")
	cfg.LockPath = filepath.Join(tmpDir, "ingress.lock")
	cfg.IngressID = 42
	cfg.WorkerShardCnt = 4
	cfg.FlushIntervalMs = 20
	cfg.EventQueueCapacity = 2048

	st := store.NewFakeStore()
	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start error: %v", err)
	}

	// Send datagrams concurrently from multiple sender goroutines
	numSenders := 4
	eventsPerSender := 250
	var wg sync.WaitGroup

	for s := 0; s < numSenders; s++ {
		wg.Add(1)
		go func(senderID int) {
			defer wg.Done()
			conn, err := net.Dial("unixgram", cfg.SocketPath)
			if err != nil {
				t.Errorf("dial unixgram: %v", err)
				return
			}
			defer conn.Close()

			for i := 0; i < eventsPerSender; i++ {
				// 5 distinct objects for each sender
				objName := fmt.Sprintf("sender-%d-obj-%d.dat", senderID, i%5)
				pkt, err := protocol.FormatWirePacket(
					"",
					"concurrent-bucket-inst",
					"concurrent-bucket",
					objName,
					'u',
					"",
				)
				if err != nil {
					t.Errorf("FormatWirePacket error: %v", err)
					return
				}

				_, _ = conn.Write(pkt)
			}
		}(s)
	}

	wg.Wait()

	// Wait for flush interval trigger
	time.Sleep(100 * time.Millisecond)

	// Graceful stop
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()

	if _, err := mgr.Stop(stopCtx); err != nil {
		t.Fatalf("mgr.Stop error: %v", err)
	}

	snap := col.Snapshot()
	totalAccepted := snap.ValidEvents
	totalCommitted := snap.CommittedCounterDelta

	if totalAccepted == 0 {
		t.Fatal("no valid events accepted")
	}

	if totalAccepted != totalCommitted {
		t.Errorf("mismatch: valid accepted = %d, committed counter delta = %d", totalAccepted, totalCommitted)
	}
}

func TestRoutingWorkerOwnership(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.WorkerShardCnt = 4

	input1 := protocol.WorkerInput("", "bucket-1", "report")
	h1 := protocol.DJB32(input1)
	w1_1 := protocol.WorkerID(h1, cfg.WorkerShardCnt)
	w1_2 := protocol.WorkerID(h1, cfg.WorkerShardCnt)

	if w1_1 != w1_2 {
		t.Errorf("Worker routing not deterministic for same identity: %d != %d", w1_1, w1_2)
	}
}

func TestShutdownDeadlineBlockingStore(t *testing.T) {
	// Section 25.8 Scenario 8:
	// Blocking store call during shutdown deadline:
	// Stop must NOT report clean success, lock must not be released early, Close must not run.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "block.sock")
	cfg.LockPath = filepath.Join(tmpDir, "block.lock")
	cfg.IngressID = 99
	cfg.WorkerShardCnt = 1
	cfg.FlushIntervalMs = 10

	st := store.NewFakeStore()
	// Block ReadCounters
	blockCh := make(chan struct{})
	st.BlockReadCh = blockCh

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start error: %v", err)
	}

	// Send an event so that a worker attempts a flush and blocks in store.ReadCounters
	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	pkt, _ := protocol.FormatWirePacket("", "b-block-inst", "b-block", "block.txt", 'u', "")
	_, _ = conn.Write(pkt)
	conn.Close()

	// Wait briefly for worker to pick up batch and enter blocking store call
	time.Sleep(30 * time.Millisecond)

	// Initiate shutdown with short timeout
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()

	stopRes, stopErr := mgr.Stop(stopCtx)
	// Stop MUST fail and return ErrShutdownDeadline with WorkersJoined = false
	if stopErr == nil || stopRes.WorkersJoined {
		t.Fatalf("expected Stop to fail due to deadline with WorkersJoined=false, got res=%+v, err=%v", stopRes, stopErr)
	}

	// Store.Close must NOT have been called
	if st.CloseCalls != 0 {
		t.Errorf("st.CloseCalls = %d; want 0 while worker is still blocked", st.CloseCalls)
	}

	// Clean up: unblock the store call and let worker finish
	close(blockCh)
	time.Sleep(50 * time.Millisecond)
}

func TestHandoffQueueFullBoundedRetry(t *testing.T) {
	// Section 26.2 & 26.6:
	// FlushQueue full: exactly HandoffMaxAttempts, nonblocking retry backoff,
	// drops active map on exhaustion with saturating delta accounting, gauges decrement to 0.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "handoff.sock")
	cfg.LockPath = filepath.Join(tmpDir, "handoff.lock")
	cfg.IngressID = 42
	cfg.WorkerShardCnt = 1
	cfg.FlushQueueCapacity = 1
	cfg.FlushIntervalMs = 20
	cfg.HandoffMaxAttempts = 3
	cfg.HandoffMaxElapsedMs = 100
	cfg.RetryBaseMs = 5
	cfg.RetryMaxMs = 10

	st := store.NewFakeStore()
	// Block ReadCounters to keep flush worker busy and flushQueue full
	blockCh := make(chan struct{})
	st.BlockReadCh = blockCh

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// 1. Send first event -> flusher will pick it up and block in ReadCounters
	pkt1, _ := protocol.FormatWirePacket("", "b-h-inst", "b-h", "first.txt", 'u', "")
	_, _ = conn.Write(pkt1)

	// Wait for worker to consume batch 1 and block in ReadCounters
	time.Sleep(30 * time.Millisecond)

	// 2. Send second event -> counter worker creates active map 2, enqueues to flushQueue (filling capacity 1)
	pkt2, _ := protocol.FormatWirePacket("", "b-h-inst", "b-h", "second.txt", 'u', "")
	_, _ = conn.Write(pkt2)

	// Wait for batch 2 to be handed off to flushQueue
	time.Sleep(30 * time.Millisecond)

	// 3. Send third event -> counter worker creates active map 3. Since flushQueue is full, handoff will fail and retry!
	pkt3, _ := protocol.FormatWirePacket("", "b-h-inst", "b-h", "third.txt", 'u', "")
	_, _ = conn.Write(pkt3)

	// Wait long enough for counter worker to exhaust handoff attempts (3 attempts * ~10ms = ~30ms, budget 100ms)
	time.Sleep(150 * time.Millisecond)

	snap := col.Snapshot()
	if snap.HandoffRetryExhausted == 0 {
		t.Errorf("expected HandoffRetryExhausted > 0, got %d", snap.HandoffRetryExhausted)
	}
	if snap.DroppedDeltaHandoff == 0 {
		t.Errorf("expected DroppedDeltaHandoff > 0, got %d", snap.DroppedDeltaHandoff)
	}

	// Unblock flusher so it can drain and we can cleanly stop
	close(blockCh)
	time.Sleep(50 * time.Millisecond)

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	_, _ = mgr.Stop(stopCtx)
}

func TestStopConcurrentAndIdempotent(t *testing.T) {
	// Section 26.5:
	// Concurrent callers to Stop must receive the exact same ShutdownResult
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "stop.sock")
	cfg.LockPath = filepath.Join(tmpDir, "stop.lock")
	cfg.IngressID = 43
	cfg.WorkerShardCnt = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()

	const concurrency = 5
	results := make([]ShutdownResult, concurrency)
	errors := make([]error, concurrency)
	var wg sync.WaitGroup

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errors[idx] = mgr.Stop(stopCtx)
		}(i)
	}
	wg.Wait()

	for i := 0; i < concurrency; i++ {
		if !results[i].WorkersJoined {
			t.Errorf("caller %d: expected WorkersJoined=true", i)
		}
		if !results[i].DrainCompleted {
			t.Errorf("caller %d: expected DrainCompleted=true", i)
		}
		if errors[i] != nil {
			t.Errorf("caller %d: expected nil error, got %v", i, errors[i])
		}
	}
}

func TestPipelineMetricsSampling(t *testing.T) {
	// Section 26.5, 28.1:
	// UpdatePipelineMetrics samples queue depths (oldest pending age removed)
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "pipe.sock")
	cfg.LockPath = filepath.Join(tmpDir, "pipe.lock")
	cfg.IngressID = 44
	cfg.WorkerShardCnt = 2

	st := store.NewFakeStore()
	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)

	// Initially empty pipeline
	mgr.UpdatePipelineMetrics()
	snap := col.Snapshot()
	if snap.EventQueueDepth != 0 || snap.FrozenQueueDepth != 0 {
		t.Errorf("expected 0 queue depths, got events=%d frozen=%d", snap.EventQueueDepth, snap.FrozenQueueDepth)
	}
}

func TestWorkerPark_PermanentReadAndQueued_Accounting(t *testing.T) {
	// Section 28.2:
	// Permanent read + pending 7 + queued 7 -> cancel/join -> dropped 14, queue empty,
	// no backend calls after park, parked gauge 0.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "s.sock")
	cfg.LockPath = filepath.Join(tmpDir, "park_perm.lock")
	cfg.IngressID = 50
	cfg.WorkerShardCnt = 1
	cfg.FlushQueueCapacity = 4
	cfg.FlushIntervalMs = 15

	st := store.NewFakeStore()
	st.FailRead = true
	st.ReadErrorToReturn = store.ErrPermanent

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// 1. Send first 7 events for batch 1
	for i := 0; i < 7; i++ {
		pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-name", fmt.Sprintf("k1-%d.txt", i), 'u', "")
		_, _ = conn.Write(pkt)
	}

	// Wait until worker parks on permanent read error
	for i := 0; i < 50; i++ {
		if col.Snapshot().ParkedWorkers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if col.Snapshot().ParkedWorkers != 1 {
		t.Fatalf("expected 1 parked worker, got %d", col.Snapshot().ParkedWorkers)
	}

	callsAfterPark := st.GetReadCalls()

	// 2. Send next 7 events for batch 2 (counter worker hands off to flushQueue)
	for i := 0; i < 7; i++ {
		pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-name", fmt.Sprintf("k2-%d.txt", i), 'u', "")
		_, _ = conn.Write(pkt)
	}

	// Wait for batch 2 to be enqueued in flushQueue
	for i := 0; i < 50; i++ {
		mgr.UpdatePipelineMetrics()
		if col.Snapshot().FrozenQueueDepth == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Stop manager: grace expires, parked worker unblocks on cancel and joins
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()
	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected workers to join")
	}
	if res.DrainCompleted {
		t.Fatalf("expected DrainCompleted = false due to parked worker")
	}

	snap := col.Snapshot()
	if snap.ParkedWorkers != 0 {
		t.Errorf("ParkedWorkers = %d; want 0", snap.ParkedWorkers)
	}
	if snap.ShutdownDroppedDelta != 14 {
		t.Errorf("ShutdownDroppedDelta = %d; want 14 (7 pending + 7 queued)", snap.ShutdownDroppedDelta)
	}
	if snap.ReadyState != 0 {
		t.Errorf("ReadyState = %d; want 0 (unhealthy)", snap.ReadyState)
	}
	// No further backend calls while parked
	if st.GetReadCalls() != callsAfterPark {
		t.Errorf("expected no further read calls after park, got %d calls (was %d)", st.GetReadCalls(), callsAfterPark)
	}
}

func TestWorkerPark_PartialCommitted_PermanentErrorLaterChunk(t *testing.T) {
	// Section 28.2:
	// Partial committed batch -> permanent read on next chunk -> cancel only accounts pending,
	// does not double-count committed.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "s.sock")
	cfg.LockPath = filepath.Join(tmpDir, "part_comm.lock")
	cfg.IngressID = 51
	cfg.WorkerShardCnt = 1
	cfg.ActiveMaxKeys = 4  // Handoff exactly when 4 keys are accumulated
	cfg.BatchMaxKeys = 2   // 2 keys per chunk
	cfg.FlushIntervalMs = 500

	st := store.NewFakeStore()
	st.ReadFailuresLeft = 0
	var hookMu sync.Mutex
	parkedHook := make(chan struct{})
	var parkedOnce sync.Once

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	// Pre-populate control so cache succeeds
	ctrl := store.BucketControl{
		BucketName:      "b-name",
		ShardVersion:    1,
		NumShards:       1,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 1,
	}
	_ = st.CreateBucketControlExclusive(context.Background(), protocol.BucketID{Tenant: "", Instance: "b-inst"}, ctrl)

	// We configure ReadFailuresLeft = 0 initially, but on chunk 1 set, we inject ReadErrorToReturn
	st.OnSetCounters = func() {
		hookMu.Lock()
		defer hookMu.Unlock()
		// After chunk 1 commits, make chunk 2 read fail permanently
		st.FailRead = true
		st.ReadErrorToReturn = store.ErrPermanent
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send 4 keys in one batch: chunk 1 will be k-0, k-1; chunk 2 will be k-2, k-3
	for i := 0; i < 4; i++ {
		pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-name", fmt.Sprintf("chunk-key-%d.txt", i), 'u', "")
		_, _ = conn.Write(pkt)
	}

	// Wait until worker parks on permanent read error in chunk 2
	for i := 0; i < 50; i++ {
		if col.Snapshot().ParkedWorkers == 1 {
			parkedOnce.Do(func() { close(parkedHook) })
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	<-parkedHook

	// Stop manager: grace expires, parked worker unblocks on cancel and joins
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()
	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected workers to join")
	}
	if res.DrainCompleted {
		t.Fatalf("expected DrainCompleted = false due to parked worker")
	}

	snap := col.Snapshot()
	if snap.CommittedCounterDelta != 2 {
		t.Errorf("CommittedCounterDelta = %d; want 2", snap.CommittedCounterDelta)
	}
	if snap.ShutdownDroppedDelta != 2 {
		t.Errorf("ShutdownDroppedDelta = %d; want 2 (only unwritten chunk 2 keys)", snap.ShutdownDroppedDelta)
	}
	if snap.ParkedWorkers != 0 {
		t.Errorf("ParkedWorkers = %d; want 0", snap.ParkedWorkers)
	}
}

func TestWorkerPark_UnknownSetAndQueuedJob(t *testing.T) {
	// Section 28.2:
	// Unknown set + queued job -> unresolved only unknown chunk, dropped only confirmed unwritten;
	// prepared gauge release correct, no later writes.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "unk_set.sock")
	cfg.LockPath = filepath.Join(tmpDir, "unk_set.lock")
	cfg.IngressID = 52
	cfg.WorkerShardCnt = 1
	cfg.FlushQueueCapacity = 4
	cfg.FlushIntervalMs = 15

	st := store.NewFakeStore()
	st.SetFailuresLeft = 1
	st.SetErrorToReturn = store.ErrUnknownOutcome
	st.ReadHook = func(n int, oid string) error {
		if n > 1 { // n == 1 is initial counter read; subsequent read is in resolveUnknown
			return store.ErrPermanent
		}
		return nil
	}

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// 1. Send 1 event for batch 1 -> fails on Set with ErrUnknownOutcome
	pkt1, _ := protocol.FormatWirePacket("", "b-inst", "b-name", "unk-0.txt", 'u', "")
	_, _ = conn.Write(pkt1)

	// Wait until worker parks
	for i := 0; i < 50; i++ {
		if col.Snapshot().ParkedWorkers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if col.Snapshot().ParkedWorkers != 1 {
		t.Fatalf("expected 1 parked worker, got %d", col.Snapshot().ParkedWorkers)
	}
	if col.Snapshot().PendingPreparedChunks != 1 {
		t.Fatalf("expected 1 PendingPreparedChunks while parked, got %d", col.Snapshot().PendingPreparedChunks)
	}

	// 2. Send 10 events for batch 2 (queued in flushQueue)
	for i := 0; i < 10; i++ {
		pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-name", fmt.Sprintf("queued-%d.txt", i), 'u', "")
		_, _ = conn.Write(pkt)
	}

	// Wait for batch 2 to be enqueued
	for i := 0; i < 50; i++ {
		mgr.UpdatePipelineMetrics()
		if col.Snapshot().FrozenQueueDepth == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Stop manager: grace expires, parked worker unblocks on cancel and joins
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()
	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected workers to join")
	}
	if res.DrainCompleted {
		t.Fatalf("expected DrainCompleted = false due to parked worker")
	}

	snap := col.Snapshot()
	if snap.UnresolvedDelta != 1 {
		t.Errorf("UnresolvedDelta = %d; want 1", snap.UnresolvedDelta)
	}
	if snap.ShutdownDroppedDelta != 10 {
		t.Errorf("ShutdownDroppedDelta = %d; want 10 (only queued batch 2)", snap.ShutdownDroppedDelta)
	}
	if snap.PendingPreparedChunks != 0 {
		t.Errorf("PendingPreparedChunks = %d; want 0 (released upon shutdown)", snap.PendingPreparedChunks)
	}
	if snap.ParkedWorkers != 0 {
		t.Errorf("ParkedWorkers = %d; want 0", snap.ParkedWorkers)
	}
}

func TestFlusher_CorruptControl_PermanentNoRetry(t *testing.T) {
	// Section 28.3:
	// Missing required fields / corrupt control -> 1 read, zero retry sleeps,
	// zero writes, unhealthy + park.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "s.sock")
	cfg.LockPath = filepath.Join(tmpDir, "ctrl_corrupt.lock")
	cfg.IngressID = 53
	cfg.WorkerShardCnt = 1
	cfg.FlushIntervalMs = 15

	st := store.NewFakeStore()
	st.ControlReadFailuresLeft = 1
	st.ControlReadErrorToReturn = store.ErrControlCorrupt

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-name", "obj-corrupt.txt", 'u', "")
	_, _ = conn.Write(pkt)

	// Wait until worker parks on corrupt control
	for i := 0; i < 50; i++ {
		if col.Snapshot().ParkedWorkers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	snap := col.Snapshot()
	if snap.ParkedWorkers != 1 {
		t.Fatalf("expected 1 parked worker, got %d", snap.ParkedWorkers)
	}
	if snap.ReadyState != 0 {
		t.Errorf("expected ReadyState = 0 (unhealthy), got %d", snap.ReadyState)
	}
	if st.ControlReadCalls != 1 {
		t.Errorf("expected exactly 1 ControlReadCall, got %d (must not retry)", st.ControlReadCalls)
	}
	if st.SetCalls != 0 || st.ScheduleCalls != 0 {
		t.Errorf("expected 0 write calls on corrupt control, got Set=%d Sched=%d", st.SetCalls, st.ScheduleCalls)
	}

	// Stop manager: grace expires, parked worker unblocks on cancel and joins
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()
	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected workers to join")
	}
	if res.DrainCompleted {
		t.Fatalf("expected DrainCompleted = false due to parked worker")
	}

	snapAfter := col.Snapshot()
	if snapAfter.ShutdownDroppedDelta != 1 {
		t.Errorf("ShutdownDroppedDelta = %d; want 1", snapAfter.ShutdownDroppedDelta)
	}
	if snapAfter.ParkedWorkers != 0 {
		t.Errorf("ParkedWorkers = %d; want 0", snapAfter.ParkedWorkers)
	}
}

func TestShutdownDroppedDeltaAccounting(t *testing.T) {
	// Section 27.3:
	// Shutdown cancellation drops pending work cleanly without lingering gauges.
	// ActiveKeys and ActiveIdentityBytes must return to 0, and unpersisted deltas accounted in ShutdownDroppedDelta.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "drop.sock")
	cfg.LockPath = filepath.Join(tmpDir, "drop.lock")
	cfg.IngressID = 46
	cfg.WorkerShardCnt = 1
	cfg.FlushIntervalMs = 500 // long interval so counter worker holds active map

	st := store.NewFakeStore()
	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send 5 events that stay in counter worker active map
	for i := 0; i < 5; i++ {
		pkt, _ := protocol.FormatWirePacket("", "b-drop-inst", "b-drop", fmt.Sprintf("obj-%d.txt", i), 'u', "")
		_, _ = conn.Write(pkt)
	}
	time.Sleep(30 * time.Millisecond)

	// Cancel context to force workers to exit via ctx.Done()
	cancel()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stopCancel()

	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected WorkersJoined = true, got %+v", res)
	}

	snap := col.Snapshot()
	// Gauges must not linger: active keys and bytes must be 0
	if snap.ActiveKeys != 0 {
		t.Errorf("ActiveKeys = %d; want 0", snap.ActiveKeys)
	}
	if snap.ActiveIdentityBytes != 0 {
		t.Errorf("ActiveIdentityBytes = %d; want 0", snap.ActiveIdentityBytes)
	}
	// Dropped deltas must be accounted in ShutdownDroppedDelta
	if snap.ShutdownDroppedDelta != 5 {
		t.Errorf("ShutdownDroppedDelta = %d; want 5", snap.ShutdownDroppedDelta)
	}
}

func TestWorkerPark_RepairENOENT_ParksAndAccounts(t *testing.T) {
	// Section 29.6:
	// Inject repair ENOENT -> parked, ready=false, zero counter writes, no dequeue of later batch.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "s.sock")
	cfg.LockPath = filepath.Join(tmpDir, "repair_enoent.lock")
	cfg.IngressID = 60
	cfg.WorkerShardCnt = 1
	cfg.FlushIntervalMs = 15

	st := store.NewFakeStore()
	bID := protocol.BucketID{Tenant: "", Instance: "b-inst"}
	_ = st.CreateBucketControlExclusive(context.Background(), bID, store.BucketControl{
		BucketName:      "name-old",
		ShardVersion:    1,
		NumShards:       1,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 1,
	})
	// Simulate control deletion between read and repair (assert-exists failure -> ENOENT)
	st.NameRepairFailuresLeft = 1
	st.NameRepairErrorToReturn = store.ErrObjectNotFound

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send event with name-new (mismatch triggers repair -> ENOENT)
	pkt, _ := protocol.FormatWirePacket("", "b-inst", "name-new", "key1.txt", 'u', "")
	_, _ = conn.Write(pkt)

	// Wait until worker parks
	for i := 0; i < 50; i++ {
		if col.Snapshot().ParkedWorkers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	snap := col.Snapshot()
	if snap.ParkedWorkers != 1 {
		t.Fatalf("expected 1 parked worker, got %d", snap.ParkedWorkers)
	}
	if snap.ReadyState != 0 {
		t.Errorf("expected ReadyState = 0 (unhealthy), got %d", snap.ReadyState)
	}
	if st.SetCalls != 0 {
		t.Errorf("expected 0 SetCalls when repair failed with ENOENT, got %d", st.SetCalls)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()
	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected workers to join")
	}

	snapAfter := col.Snapshot()
	if snapAfter.ShutdownDroppedDelta != 1 {
		t.Errorf("ShutdownDroppedDelta = %d; want 1", snapAfter.ShutdownDroppedDelta)
	}
	if snapAfter.ParkedWorkers != 0 {
		t.Errorf("ParkedWorkers = %d; want 0", snapAfter.ParkedWorkers)
	}
}

func TestWorkerPark_UnclassifiedError_FailClosed(t *testing.T) {
	// Section 29.6:
	// Inject unclassified errors.New -> fail-closed, parked, ready=false, no silent loss.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "unclass.sock")
	cfg.LockPath = filepath.Join(tmpDir, "unclass.lock")
	cfg.IngressID = 61
	cfg.WorkerShardCnt = 1
	cfg.FlushIntervalMs = 15

	st := store.NewFakeStore()
	st.ReadFailuresLeft = 1
	st.ReadErrorToReturn = errors.New("raw unclassified io failure")

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-name", "unclass.txt", 'u', "")
	_, _ = conn.Write(pkt)

	for i := 0; i < 50; i++ {
		if col.Snapshot().ParkedWorkers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	snap := col.Snapshot()
	if snap.ParkedWorkers != 1 {
		t.Fatalf("expected worker to park on unclassified error, got parked=%d", snap.ParkedWorkers)
	}
	if snap.ReadyState != 0 {
		t.Errorf("expected ReadyState = 0, got %d", snap.ReadyState)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopCancel()
	res, _ := mgr.Stop(stopCtx)
	if !res.WorkersJoined {
		t.Fatalf("expected workers to join")
	}

	snapAfter := col.Snapshot()
	if snapAfter.ShutdownDroppedDelta != 1 {
		t.Errorf("ShutdownDroppedDelta = %d; want 1", snapAfter.ShutdownDroppedDelta)
	}
}

func TestNameMismatch_ValidRepair_FlushesSuccessfully(t *testing.T) {
	// Section 29.5:
	// Valid name mismatch repairs name atomically and proceeds with normal flush without parking.
	tmpDir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.SocketPath = filepath.Join(tmpDir, "s.sock")
	cfg.LockPath = filepath.Join(tmpDir, "name_repair_ok.lock")
	cfg.IngressID = 62
	cfg.WorkerShardCnt = 1
	cfg.FlushIntervalMs = 15

	st := store.NewFakeStore()
	bID := protocol.BucketID{Tenant: "", Instance: "b-inst"}
	_ = st.CreateBucketControlExclusive(context.Background(), bID, store.BucketControl{
		BucketName:      "b-stale-name",
		ShardVersion:    1,
		NumShards:       1,
		ReshardStatus:   "ACTIVE",
		TargetNumShards: 1,
	})

	col := observability.NewCollector()
	mgr := NewManager(&cfg, st, col)
	defer mgr.ReleaseProcessLock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("mgr.Start: %v", err)
	}

	conn, err := net.Dial("unixgram", cfg.SocketPath)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send event with authoritative name "b-authoritative-name"
	pkt, _ := protocol.FormatWirePacket("", "b-inst", "b-authoritative-name", "k-rep.txt", 'u', "")
	_, _ = conn.Write(pkt)

	// Wait for batch to flush
	for i := 0; i < 50; i++ {
		if col.Snapshot().CommittedCounterDelta == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	snap := col.Snapshot()
	if snap.CommittedCounterDelta != 1 {
		t.Fatalf("expected 1 committed counter delta, got %d", snap.CommittedCounterDelta)
	}
	if snap.ParkedWorkers != 0 {
		t.Errorf("expected 0 parked workers on valid repair, got %d", snap.ParkedWorkers)
	}
	if snap.ReadyState != 1 {
		t.Errorf("expected ReadyState = 1 (healthy), got %d", snap.ReadyState)
	}

	// Verify name was repaired in store
	if st.Controls[bID.String()].BucketName != "b-authoritative-name" {
		t.Errorf("BucketName = %q; want b-authoritative-name", st.Controls[bID.String()].BucketName)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stopCancel()
	res, err := mgr.Stop(stopCtx)
	if err != nil || !res.DrainCompleted {
		t.Fatalf("Stop error: %v, res: %+v", err, res)
	}
}
