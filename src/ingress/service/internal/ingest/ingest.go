package ingest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/flush"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/protocol"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
)

type WorkerPair struct {
	id         int
	events     chan *protocol.AccessEvent
	flushQueue chan flush.DeltaBatch
	cfg        *config.Config
	flusher    *flush.Flusher
	collector  *observability.Collector
}

type Manager struct {
	cfg       *config.Config
	store     store.Store
	collector *observability.Collector
	flusher   *flush.Flusher
	workers   []*WorkerPair
	listener  *net.UnixConn
	lock      *ProcessLock

	cancelFn context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.Mutex
	stopped  bool
}

func NewManager(cfg *config.Config, s store.Store, c *observability.Collector) *Manager {
	fl := flush.NewFlusher(cfg, s, c)
	workers := make([]*WorkerPair, cfg.WorkerShardCnt)
	for i := 0; i < cfg.WorkerShardCnt; i++ {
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
		cfg:       cfg,
		store:     s,
		collector: c,
		flusher:   fl,
		workers:   workers,
	}
}

func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. Acquire process flock
	lock, err := AcquireProcessLock(m.cfg.LockPath)
	if err != nil {
		return fmt.Errorf("process lock error: %w", err)
	}
	m.lock = lock

	// 2. Clean stale socket path
	if err := CleanupStaleSocket(m.cfg.SocketPath); err != nil {
		m.lock.Release()
		return fmt.Errorf("cleanup stale socket: %w", err)
	}

	// 3. Listen on Unix datagram socket
	addr := &net.UnixAddr{Name: m.cfg.SocketPath, Net: "unixgram"}
	conn, err := net.ListenUnixgram("unixgram", addr)
	if err != nil {
		m.lock.Release()
		return fmt.Errorf("listen unixgram on %s: %w", m.cfg.SocketPath, err)
	}
	// Make socket accessible to RGW process
	_ = os.Chmod(m.cfg.SocketPath, 0666)
	m.listener = conn

	workerCtx, cancel := context.WithCancel(ctx)
	m.cancelFn = cancel

	// 4. Start Flush workers (consumer of flushQueue)
	for _, w := range m.workers {
		m.wg.Add(1)
		go w.runFlushWorker(workerCtx, &m.wg)
	}

	// 5. Start Counter workers (consumer of events, producer of flushQueue)
	for _, w := range m.workers {
		m.wg.Add(1)
		go w.runCounterWorker(workerCtx, &m.wg)
	}

	// 6. Start Datagram receiver loop
	m.wg.Add(1)
	go m.runReceiverLoop(&m.wg)

	m.collector.SetReadyState(true)
	return nil
}

func (m *Manager) Stop(ctx context.Context) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return nil
	}
	m.stopped = true
	m.collector.SetReadyState(false)

	// 1. Close listener so receiver terminates
	if m.listener != nil {
		_ = m.listener.Close()
		_ = os.Remove(m.cfg.SocketPath)
	}
	m.mu.Unlock()

	// 2. Close events channels to signal counter workers to drain and exit
	for _, w := range m.workers {
		close(w.events)
	}

	// 3. Wait for workers to finish within context deadline
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		if m.cancelFn != nil {
			m.cancelFn()
		}
	}

	// 4. Release process lock
	if m.lock != nil {
		_ = m.lock.Release()
	}

	return nil
}

func (m *Manager) DispatchEvent(event *protocol.AccessEvent) bool {
	wID := protocol.WorkerID(event.Hash, m.cfg.WorkerShardCnt)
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

func (m *Manager) runReceiverLoop(wg *sync.WaitGroup) {
	defer wg.Done()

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

		// Check truncation
		if flags&syscall.MSG_TRUNC != 0 || (oobn > 0 && flags&syscall.MSG_CTRUNC != 0) {
			m.collector.IncInvalidTruncatedPackets()
			continue
		}

		event, _, err := protocol.DecodePacket(buf[:n], m.cfg.MaxIdentityBytes)
		if err != nil {
			m.collector.IncInvalidTruncatedPackets()
			continue
		}

		m.DispatchEvent(event)
	}
}

func (w *WorkerPair) runCounterWorker(ctx context.Context, wg *sync.WaitGroup) {
	defer func() {
		close(w.flushQueue)
		wg.Done()
	}()

	active := make(flush.DeltaBatch)
	activeBytes := 0

	ticker := time.NewTicker(w.cfg.FlushInterval())
	defer ticker.Stop()

	tryHandoff := func() {
		if len(active) == 0 {
			return
		}

		select {
		case w.flushQueue <- active:
			// Ownership transferred! Allocate a clean new map.
			active = make(flush.DeltaBatch)
			activeBytes = 0
		default:
			// Queue full: keep active map, continue aggregating
		}
	}

	for {
		select {
		case event, ok := <-w.events:
			if !ok {
				// Channel closed -> perform final drain handoff
				if len(active) > 0 {
					// Blocking send on drain so pending deltas are not dropped if queue has space
					select {
					case w.flushQueue <- active:
					case <-ctx.Done():
					}
				}
				return
			}

			omapKey := protocol.EncodeOMAPKey([]byte(event.Canonical))
			entry, exists := active[omapKey]

			if exists {
				if entry.Count < math.MaxInt64 {
					entry.Count++
				} else {
					w.collector.IncDeltaOverflowDrop()
				}
			} else {
				// New key: verify memory caps
				canonLen := len(event.Canonical)
				if len(active) >= w.cfg.ActiveMaxKeys || (activeBytes+canonLen > w.cfg.ActiveMaxIdentityBytes && len(active) > 0) {
					// Cap reached: try handoff first
					tryHandoff()
					// Check if still capped
					if len(active) >= w.cfg.ActiveMaxKeys || (activeBytes+canonLen > w.cfg.ActiveMaxIdentityBytes && len(active) > 0) {
						w.collector.IncActiveLimitDrop()
						continue
					}
				}

				active[omapKey] = &flush.DeltaEntry{
					Canonical: event.Canonical,
					Hash:      event.Hash,
					Count:     1,
				}
				activeBytes += canonLen
				w.collector.AddActiveKeys(1)
				w.collector.AddActiveIdentityBytes(int64(canonLen))
			}

			if len(active) >= w.cfg.ActiveMaxKeys || activeBytes >= w.cfg.ActiveMaxIdentityBytes {
				tryHandoff()
			}

		case <-ticker.C:
			tryHandoff()

		case <-ctx.Done():
			return
		}
	}
}

func (w *WorkerPair) runFlushWorker(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	for batch := range w.flushQueue {
		_ = w.flusher.FlushBatch(ctx, batch)
	}
}
