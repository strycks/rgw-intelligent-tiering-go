// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/ingest"
	"github.com/strycks/rgw-tiering-ingress/internal/observability"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func main() {
	configPath := flag.String("config", "", "Path to strict JSON configuration file")
	flag.Parse()

	if *configPath == "" {
		log.Fatal("Fatal: --config flag is required")
	}

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Fatal: failed to load config: %v", err)
	}

	if err := cfg.LoadIngressID(); err != nil {
		log.Fatalf("Fatal: failed to load ingress ID from %s: %v", cfg.IngressIDFile, err)
	}

	collector := observability.NewCollector()

	// 1. Acquire process flock before connecting to Ceph backend (sections 11.1, 25.5)
	lock, err := ingest.AcquireProcessLock(cfg.LockPath)
	if err != nil {
		log.Fatalf("Fatal: process lock acquisition failed: %v", err)
	}

	st, err := initStore(cfg)
	if err != nil {
		_ = lock.Release()
		if errors.Is(err, protocol.ErrModeCorrupt) {
			log.Printf("Fatal: tiering mode corrupt: %v", err)
			os.Exit(2)
		}
		log.Fatalf("Fatal: initialize store failed: %v", err)
	}

	log.Printf("Starting rgw-tiering-ingress (ID: %d, Workers: %d, StatePool: %s, ControlPool: %s, CounterPool: %s, SchedulePool: %s, DaySeconds: %d, Namespace: %s)...",
		cfg.IngressID, cfg.WorkerShardCnt, cfg.StatePool, cfg.ControlPool, cfg.CounterPool, cfg.SchedulePool, cfg.DaySeconds, cfg.Namespace)

	mgr := ingest.NewManager(cfg, st, collector)
	mgr.SetProcessLock(lock)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		_ = st.Close()
		log.Fatalf("Fatal: failed to start ingest manager: %v", err)
	}

	// Periodic observability summary logger and pipeline metrics sampler
	metricsTicker := time.NewTicker(10 * time.Second)
	metricsDone := make(chan struct{})
	go func() {
		for {
			select {
			case <-metricsTicker.C:
				mgr.UpdatePipelineMetrics()
				collector.LogSummary()
			case <-metricsDone:
				return
			}
		}
	}()

	log.Printf("Ingress service ready on socket: %s", cfg.SocketPath)

	// Await termination signals from OS
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	log.Printf("Received signal %v, initiating graceful shutdown (grace: %v)...", sig, cfg.ShutdownGrace())

	stopCtx, stopCancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace())
	defer stopCancel()

	// Stop Manager: receiver -> counter workers -> flush workers -> JOIN (sections 17, 25.6, 26.5)
	stopRes, stopErr := mgr.Stop(stopCtx)
	if !stopRes.WorkersJoined {
		metricsTicker.Stop()
		close(metricsDone)
		log.Printf("FATAL: shutdown deadline exceeded, workers still active: %v. Skipping store close to protect live handles.", stopErr)
		os.Exit(1)
	}

	// Workers joined safely: close Store (sections 25.6, 26.5, 27.3)
	if err := st.Close(); err != nil {
		log.Printf("Warning during store close: %v", err)
	}

	// Release process flock strictly AFTER store is closed (sections 25.6, 27.3)
	mgr.ReleaseProcessLock()

	metricsTicker.Stop()
	close(metricsDone)

	collector.LogSummary()

	if !stopRes.DrainCompleted || stopErr != nil {
		log.Printf("ERROR: shutdown incomplete (pending work was cancelled or dropped): %v", stopErr)
		os.Exit(2)
	}

	log.Println("Ingress service terminated cleanly.")
	fmt.Println("Shutdown complete.")
}
