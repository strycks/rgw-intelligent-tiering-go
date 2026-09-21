package main

import (
	"context"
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

	log.Printf("Starting rgw-tiering-ingress (ID: %d, Workers: %d, Shards: %d)...",
		cfg.IngressID, cfg.WorkerShardCnt, cfg.OmapShardCnt)

	collector := observability.NewCollector()

	// Periodic observability summary logger
	metricsTicker := time.NewTicker(10 * time.Second)
	defer metricsTicker.Stop()
	go func() {
		for range metricsTicker.C {
			collector.LogSummary()
		}
	}()

	st, err := initStore(cfg)
	if err != nil {
		log.Fatalf("Fatal: initialize store failed: %v", err)
	}
	defer st.Close()

	mgr := ingest.NewManager(cfg, st, collector)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		log.Fatalf("Fatal: failed to start ingest manager: %v", err)
	}

	log.Printf("Ingress service ready on socket: %s", cfg.SocketPath)

	// Wait for OS termination signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan
	log.Printf("Received signal %v, initiating graceful shutdown (grace: %v)...", sig, cfg.ShutdownGrace())

	stopCtx, stopCancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace())
	defer stopCancel()

	if err := mgr.Stop(stopCtx); err != nil {
		log.Printf("Warning during stop: %v", err)
	}

	collector.LogSummary()
	log.Println("Ingress service terminated cleanly.")
	fmt.Println("Shutdown complete.")
}
