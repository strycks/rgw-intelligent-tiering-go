package ingest

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/internal/protocol"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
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
	cfg.OmapShardCnt = 100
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

	// Send datagrams concurrently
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
				// 5 distinct objects per sender
				objName := fmt.Sprintf("sender-%d-obj-%d.dat", senderID, i%5)
				id := protocol.CanonicalIdentity{
					Bucket:    "concurrent-bucket",
					ObjectKey: objName,
					Kind:      'u',
				}
				canon, _ := protocol.EncodeCanonicalIdentity(id)
				pkt, _ := protocol.FormatPacket(canon)

				_, _ = conn.Write(pkt)
			}
		}(s)
	}

	wg.Wait()

	// Allow flush interval to trigger
	time.Sleep(100 * time.Millisecond)

	// Graceful stop
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()

	if err := mgr.Stop(stopCtx); err != nil {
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
	cfg.OmapShardCnt = 1000

	canon1 := "object-identity-alpha"
	h1 := protocol.DJB32([]byte(canon1))
	w1_1 := protocol.WorkerID(h1, cfg.WorkerShardCnt)
	w1_2 := protocol.WorkerID(h1, cfg.WorkerShardCnt)

	if w1_1 != w1_2 {
		t.Errorf("Worker routing not deterministic for same identity: %d != %d", w1_1, w1_2)
	}
}
