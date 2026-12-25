// SPDX-License-Identifier: LGPL-2.1-or-later

package ingest

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/flush"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/retry"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type WorkerPair struct {
	id         int
	events     chan *protocol.AccessEvent
	flushQueue chan flush.DeltaBatch
	cfg        *config.Config
	flusher    *flush.Flusher
	collector  *observability.Collector
}

type ShutdownResult struct {
	WorkersJoined  bool  `json:"workers_joined"`
	DrainCompleted bool  `json:"drain_completed"`
	Err            error `json:"error"`
}

type Manager struct {
	cfg          *config.Config
	store        store.Store
	cache        *store.BucketControlCache
	collector    *observability.Collector
	workers      []*WorkerPair
	listener     *net.UnixConn
	lock         *ProcessLock
	receiverDone chan struct{}

	cancelFn   context.CancelFunc
	workerWg   sync.WaitGroup
	mu         sync.Mutex
	stopOnce   sync.Once
	stopResult ShutdownResult
	stopDone   chan struct{}
}

func NewManager(cfg *config.Config, s store.Store, c *observability.Collector) *Manager {
	cache := store.NewBucketControlCache(s, c)
	workers := make([]*WorkerPair, cfg.WorkerShardCnt)
	for i := 0; i < cfg.WorkerShardCnt; i++ {
		fl := flush.NewFlusher(i, cfg, s, cache, c)
		workers[i] = &WorkerPair{
			id:         i,
			events:     make(chan *protocol.AccessEvent, cfg.EventQueueCapacity),
			flushQueue: make(chan flush.DeltaBatch, cfg.FlushQueueCapacity),
			cfg:        cfg,
			flusher:    fl,
			collector:  c,
		}
	}

	return &Manager{
		cfg:          cfg,
		store:        s,
		cache:        cache,
		collector:    c,
		workers:      workers,
		receiverDone: make(chan struct{}),
		stopDone:     make(chan struct{}),
	}
}

// ReleaseProcessLock releases the held flock if not already released (sections 25.6, 27.3).
// In production, this must be called AFTER store.Close() finishes to ensure store handles
// are not closed concurrently while another process acquires the lock.
func (m *Manager) ReleaseProcessLock() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lock != nil {
		_ = m.lock.Release()
		m.lock = nil
	}
}

var (
	ErrShutdownDeadline   = errors.New("shutdown deadline exceeded: workers still active")
	ErrShutdownIncomplete = errors.New("shutdown incomplete: drain grace period expired and pending work was dropped")
)

func (m *Manager) SetProcessLock(lock *ProcessLock) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lock = lock
}

func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. Acquire local process flock before connecting backend / binding socket (sections 11.1, 25.5)
	if m.lock == nil {
		lock, err := AcquireProcessLock(m.cfg.LockPath)
		if err != nil {
			return fmt.Errorf("process lock error: %w", err)
		}
		m.lock = lock
	}

	// 2. Clean up stale socket file if left over from unclean shutdown
	if err := CleanupStaleSocket(m.cfg.SocketPath); err != nil {
		_ = m.lock.Release()
		return fmt.Errorf("cleanup stale socket: %w", err)
	}

	// 3. Listen on Unix datagram socket
	addr := &net.UnixAddr{Name: m.cfg.SocketPath, Net: "unixgram"}
	conn, err := net.ListenUnixgram("unixgram", addr)
	if err != nil {
		_ = m.lock.Release()
		return fmt.Errorf("listen unixgram on %s: %w", m.cfg.SocketPath, err)
	}
	_ = os.Chmod(m.cfg.SocketPath, 0666)
	m.listener = conn

	workerCtx, cancel := context.WithCancel(ctx)
	m.cancelFn = cancel

	// 4. Launch Flush workers (consumers of flushQueue)
	for _, w := range m.workers {
		m.workerWg.Add(1)
		go w.runFlushWorker(workerCtx, &m.workerWg)
	}

	// 5. Launch Counter workers (consumers of events, producers of flushQueue)
	for _, w := range m.workers {
		m.workerWg.Add(1)
		go w.runCounterWorker(workerCtx, &m.workerWg)
	}

	// 6. Launch Datagram receiver loop
	go m.runReceiverLoop()

	m.collector.SetReadyState(true)
	return nil
}
// UpdatePipelineMetrics samples actual event queues and flush queue depths across all workers (section 28.1).
func (m *Manager) UpdatePipelineMetrics() {
	var totalEvents int64
	var totalFrozen int64

	for _, w := range m.workers {
		totalEvents += int64(len(w.events))
		totalFrozen += int64(len(w.flushQueue))
	}

	m.collector.SetEventQueueDepth(totalEvents)
	m.collector.SetFrozenQueueDepth(totalFrozen)
}

// Stop executes sequential graceful shutdown lifecycle per sections 17, 25.6, 26.5, 27.3:
// Close socket -> JOIN receiver -> close event channels -> drain counter workers -> close flushQueue -> drain flush workers.
func (m *Manager) Stop(ctx context.Context) (ShutdownResult, error) {
	m.stopOnce.Do(func() {
		m.collector.SetReadyState(false)

		// 1. Close datagram socket listener to unblock receiver
		m.mu.Lock()
		if m.listener != nil {
			_ = m.listener.Close()
			_ = os.Remove(m.cfg.SocketPath)
		}
		m.mu.Unlock()

		// 2. CRITICAL INVARIANT (sections 17, 25.6, 27.3): Wait for receiver goroutine to exit completely
		// to ensure no producers invoke DispatchEvent, preventing send-on-closed-channel panic!
		select {
		case <-m.receiverDone:
		case <-ctx.Done():
			m.stopResult = ShutdownResult{
				WorkersJoined:  false,
				DrainCompleted: false,
				Err:            fmt.Errorf("%w: receiver goroutine failed to join", ErrShutdownDeadline),
			}
			close(m.stopDone)
			return
		}

		// 3. Safe to close event channels now to signal counter workers to drain
		for _, w := range m.workers {
			close(w.events)
		}

		// 4. Wait for all counter workers and flush workers to drain within grace period
		workersDone := make(chan struct{})
		go func() {
			m.workerWg.Wait()
			close(workersDone)
		}()

		select {
		case <-workersDone:
			// Drain completed cleanly within grace
			m.UpdatePipelineMetrics()
			m.stopResult = ShutdownResult{
				WorkersJoined:  true,
				DrainCompleted: true,
				Err:            nil,
			}
		case <-ctx.Done():
			// Grace period expired: shutdown incomplete (sections 26.5, 27.3)
			m.collector.IncShutdownIncomplete()
			if m.cancelFn != nil {
				m.cancelFn()
			}
			select {
			case <-workersDone:
				// Drain any leftover events in w.events after receiver joined and workers exited (section 27.3)
				for _, w := range m.workers {
					var leftover uint64
					for {
						select {
						case _, ok := <-w.events:
							if !ok {
								goto eventsDrained
							}
							leftover++
						default:
							goto eventsDrained
						}
					}
				eventsDrained:
					if leftover > 0 {
						m.collector.AddShutdownDroppedDelta(leftover)
					}
				}

				m.UpdatePipelineMetrics()
				m.stopResult = ShutdownResult{
					WorkersJoined:  true,
					DrainCompleted: false,
					Err:            ErrShutdownIncomplete,
				}
			case <-time.After(50 * time.Millisecond):
				// Workers still active! Do NOT claim workers joined!
				m.UpdatePipelineMetrics()
				m.stopResult = ShutdownResult{
					WorkersJoined:  false,
					DrainCompleted: false,
					Err:            fmt.Errorf("%w: workers still outstanding after cancellation", ErrShutdownDeadline),
				}
			}
		}
		close(m.stopDone)
	})

	<-m.stopDone
	return m.stopResult, m.stopResult.Err
}

func (m *Manager) DispatchEvent(event *protocol.AccessEvent) bool {
	wID := protocol.WorkerID(event.WorkerHash, m.cfg.WorkerShardCnt)
	w := m.workers[wID]

	select {
	case w.events <- event:
		m.collector.IncValidEvents()
		return true
	default:
		m.collector.IncWorkerQueueDrop()
		return false
	}
}

func (m *Manager) runReceiverLoop() {
	defer close(m.receiverDone)

	buf := make([]byte, protocol.MaxPacketSize+256)
	oob := make([]byte, 128)

	for {
		n, oobn, flags, _, err := m.listener.ReadMsgUnix(buf, oob)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}

		m.collector.IncReceivedPackets()

		// Verify packet truncation flags
		if flags&syscall.MSG_TRUNC != 0 || (oobn > 0 && flags&syscall.MSG_CTRUNC != 0) {
			m.collector.IncInvalidTruncatedPackets()
			continue
		}

		raw, err := protocol.DecodeWirePacket(buf[:n], m.cfg.MaxIdentityBytes)
		if err != nil {
			m.collector.IncInvalidTruncatedPackets()
			continue
		}

		storageKey, err := protocol.BuildStorageKey(raw.ObjectName, raw.Kind, raw.Instance)
		if err != nil {
			m.collector.IncInvalidTruncatedPackets()
			continue
		}

		// Compute two independent routing hashes (section 7)
		workerInput := protocol.WorkerInput(raw.Tenant, raw.BucketInstance, storageKey)
		workerHash := protocol.DJB32(workerInput)
		objHash := protocol.DJB32([]byte(storageKey))

		event := &protocol.AccessEvent{
			ID: protocol.ObjectID{
				Bucket: protocol.BucketID{Tenant: raw.Tenant, Instance: raw.BucketInstance},
				Key:    storageKey,
			},
			BucketName: raw.BucketName,
			WorkerHash: workerHash,
			ObjectHash: objHash,
		}

		m.DispatchEvent(event)
	}
}

func (w *WorkerPair) discardActive(active flush.DeltaBatch, activeBytes int, reason string) {
	if len(active) == 0 {
		return
	}
	var lostDelta uint64
	for _, entry := range active {
		lostDelta = retry.SaturatingAdd(lostDelta, uint64(entry.Count))
	}

	if reason == "handoff_exhausted" {
		w.collector.IncHandoffRetryExhausted()
		w.collector.AddDroppedDeltaHandoff(lostDelta)
	} else if reason == "shutdown" {
		w.collector.AddShutdownDroppedDelta(lostDelta)
	}

	w.collector.AddActiveKeys(-int64(len(active)))
	w.collector.AddActiveIdentityBytes(-int64(activeBytes))
}

func (w *WorkerPair) runCounterWorker(ctx context.Context, wg *sync.WaitGroup) {
	defer func() {
		// Counter worker is the sole owner of flushQueue; close flushQueue upon exit (section 17)
		close(w.flushQueue)
		wg.Done()
	}()

	active := make(flush.DeltaBatch)
	activeBytes := 0

	var (
		retrying      bool
		handoffBudget *retry.RetryBudget
		retryTimer    *time.Timer
		retryTimerC   <-chan time.Time
	)
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(w.id)))

	stopRetryTimer := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer = nil
			retryTimerC = nil
		}
	}
	defer stopRetryTimer()

	ticker := time.NewTicker(w.cfg.FlushInterval())
	defer ticker.Stop()

	attemptHandoff := func() {
		if len(active) == 0 {
			return
		}

		if handoffBudget == nil {
			handoffBudget = retry.NewRetryBudget(
				w.cfg.HandoffMaxAttempts,
				w.cfg.HandoffMaxElapsed(),
				w.cfg.RetryBase(),
				w.cfg.RetryMax(),
			)
			retrying = false
		}

		// Check budget BEFORE attempt (section 27.5)
		if !handoffBudget.CanAttempt() {
			w.discardActive(active, activeBytes, "handoff_exhausted")
			active = make(flush.DeltaBatch)
			activeBytes = 0
			retrying = false
			handoffBudget = nil
			stopRetryTimer()
			return
		}

		handoffBudget.RecordAttempt()
		w.collector.IncHandoffRetryAttempts()

		activeCount := len(active)
		select {
		case w.flushQueue <- active:
			// Success! Ownership transferred to flush worker (section 26.2)
			w.collector.AddActiveKeys(-int64(activeCount))
			w.collector.AddActiveIdentityBytes(-int64(activeBytes))
			active = make(flush.DeltaBatch)
			activeBytes = 0
			retrying = false
			handoffBudget = nil
			stopRetryTimer()
			return
		default:
			// Queue is full
		}

		retrying = true
		if !handoffBudget.CanAttempt() {
			w.discardActive(active, activeBytes, "handoff_exhausted")
			active = make(flush.DeltaBatch)
			activeBytes = 0
			retrying = false
			handoffBudget = nil
			stopRetryTimer()
			return
		}

		delay := handoffBudget.NextDelay(rng)
		if delay <= 0 {
			w.discardActive(active, activeBytes, "handoff_exhausted")
			active = make(flush.DeltaBatch)
			activeBytes = 0
			retrying = false
			handoffBudget = nil
			stopRetryTimer()
			return
		}

		stopRetryTimer()
		retryTimer = time.NewTimer(delay)
		retryTimerC = retryTimer.C
	}

	for {
		select {
		case event, ok := <-w.events:
			if !ok {
				// Channel closed -> final drain (sections 26.2, 27.3)
				if len(active) > 0 {
					if !retrying {
						attemptHandoff()
					}
					for retrying && len(active) > 0 {
						select {
						case <-retryTimerC:
							attemptHandoff()
						case <-ctx.Done():
							// Shutdown timeout expired, drop remaining active delta (section 27.3)
							w.discardActive(active, activeBytes, "shutdown")
							active = nil
							activeBytes = 0
							retrying = false
							break
						}
					}
				}
				return
			}

			entry, exists := active[event.ID]
			if exists {
				if entry.Count < math.MaxInt64 {
					entry.Count++
				} else {
					w.collector.IncDeltaOverflowDrop()
				}
			} else {
				// New key: check bounds
				keyLen := len(event.ID.Bucket.Tenant) + len(event.ID.Bucket.Instance) + len(event.ID.Key) + len(event.BucketName)
				if len(active) >= w.cfg.ActiveMaxKeys || (activeBytes+keyLen > w.cfg.ActiveMaxIdentityBytes && len(active) > 0) {
					if !retrying {
						attemptHandoff()
					}
					// If still full or retrying, drop new key to bound memory
					if len(active) >= w.cfg.ActiveMaxKeys || (activeBytes+keyLen > w.cfg.ActiveMaxIdentityBytes && len(active) > 0) {
						w.collector.IncActiveLimitDrop()
						continue
					}
				}

				active[event.ID] = &flush.DeltaEntry{
					BucketName: event.BucketName,
					Count:      1,
				}
				activeBytes += keyLen
				w.collector.AddActiveKeys(1)
				w.collector.AddActiveIdentityBytes(int64(keyLen))
			}

			if !retrying && (len(active) >= w.cfg.ActiveMaxKeys || activeBytes >= w.cfg.ActiveMaxIdentityBytes) {
				attemptHandoff()
			}

		case <-ticker.C:
			if !retrying {
				attemptHandoff()
			}

		case <-retryTimerC:
			attemptHandoff()

		case <-ctx.Done():
			// Normal ctx.Done() drains active map, decrements gauges, and records ShutdownDroppedDelta (section 27.3)
			w.discardActive(active, activeBytes, "shutdown")
			active = nil
			activeBytes = 0
			return
		}
	}
}

func (w *WorkerPair) discardBatch(batch flush.DeltaBatch) {
	if len(batch) == 0 {
		return
	}
	var lostDelta uint64
	for _, entry := range batch {
		lostDelta = retry.SaturatingAdd(lostDelta, uint64(entry.Count))
	}
	w.collector.AddShutdownDroppedDelta(lostDelta)
}

func (w *WorkerPair) runFlushWorker(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case batch, ok := <-w.flushQueue:
			if !ok {
				return
			}

			// Check context cancellation before starting batch (section 27.2)
			if ctx.Err() != nil {
				w.discardBatch(batch)
				for remaining := range w.flushQueue {
					w.discardBatch(remaining)
				}
				return
			}

			err := w.flusher.FlushBatch(ctx, batch)
			if err != nil {
				// Context cancellation during flush
				if ctx.Err() != nil {
					w.flusher.ReleasePreparedChunks()
					w.discardBatch(batch)
					for remaining := range w.flushQueue {
						w.discardBatch(remaining)
					}
					return
				}

				// Any other non-nil error: permanent, corrupt control, unknown outcome, or unclassified (sections 28.2, 29.6)
				errClass := "permanent"
				if errors.Is(err, store.ErrUnknownOutcome) {
					errClass = "unknown_outcome"
				} else if !store.IsPermanent(err) && !errors.Is(err, store.ErrControlCorrupt) {
					errClass = "unclassified"
				}

				phase := store.ExtractPhase(err)

				// Log transition to parked exactly once (section 29.7)
				log.Printf("worker parked: worker=%d phase=%s class=%s cause=%v action=await_shutdown_restart\n", w.id, phase, errClass, err)

				w.collector.SetReadyState(false)
				w.collector.IncPermanentErrors()
				w.collector.AddParkedWorkers(1)

				<-ctx.Done()

				w.collector.AddParkedWorkers(-1)
				w.flusher.ReleasePreparedChunks()
				w.discardBatch(batch)
				for remaining := range w.flushQueue {
					w.discardBatch(remaining)
				}
				return
			}

		case <-ctx.Done():
			// Flush worker canceled while waiting: drain any remaining queued jobs (sections 27.3, 28.2)
			for remaining := range w.flushQueue {
				w.discardBatch(remaining)
			}
			return
		}
	}
}
