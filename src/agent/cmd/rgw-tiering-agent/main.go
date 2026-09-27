// Purpose: CLI entrypoint and subcommand dispatch for rgw-tiering-agent.
// Spec reference: PLAN_v1.md §5.1, §13, §14.1, §14.2, §15, §16.
// Key Invariant: Strict adherence to exit codes (0=success, 1=runtime, 2=usage/config/mode); structured JSON outputs.
// Boundary: Exposes CLI commands (run, once, eval, inspect, reconcile, mode) to external callers.

package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/reconcile"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/testhooks"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-agent/internal/worker"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func logStartupError(step string, err error) {
	entry := map[string]string{
		"event": "startup_error",
		"step":  step,
		"error": err.Error(),
	}
	data, _ := json.Marshal(entry)
	fmt.Println(string(data))
}

func main() {
	if err := testhooks.InitFromEnv(); err != nil {
		fmt.Fprintf(os.Stderr, "Error initializing test hook: %v\n", err)
		os.Exit(2)
	}

	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: rgw-tiering-agent <subcommand> --config <path> [flags]\n")
		os.Exit(2)
	}

	subcommand := os.Args[1]
	args := os.Args[2:]

	switch subcommand {
	case "run":
		runDaemon(args)
	case "once":
		runOnce(args)
	case "eval":
		runEval(args)
	case "inspect":
		runInspect(args)
	case "reconcile":
		runReconcile(args)
	case "mode":
		runMode(args)
	case "-h", "--help", "help":
		fmt.Fprintf(os.Stderr, "Usage: rgw-tiering-agent <run|once|eval|inspect|reconcile|mode> --config <path> [flags]\n")
		os.Exit(0)
	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand: %s\n", subcommand)
		os.Exit(2)
	}
}

type commonConfig struct {
	cfg        *config.ResolvedConfig
	conn       *store.LibradosConn
	ds         int64
	effNS      string
	ingressIDs []uint32
}

func initCommon(configPath string, forMode bool) (*commonConfig, int) {
	if configPath == "" {
		fmt.Fprintf(os.Stderr, "--config flag is required\n")
		return nil, 2
	}

	if forMode {
		cfg, err := config.LoadFileForMode(configPath)
		if err != nil {
			logStartupError("config_parse", err)
			return nil, 2
		}
		conn, err := store.NewLibradosConn(cfg)
		if err != nil {
			logStartupError("rados_connect", err)
			return nil, 1
		}
		return &commonConfig{cfg: cfg, conn: conn}, 0
	}

	cfg, err := config.LoadFile(configPath)
	if err != nil {
		logStartupError("config_parse", err)
		return nil, 2
	}

	conn, err := store.NewLibradosConn(cfg)
	if err != nil {
		logStartupError("rados_connect", err)
		return nil, 1
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.RadosMonOpTimeoutSeconds)*time.Second)
	defer cancel()

	ds, err := conn.ModeStore().ReadDaySeconds(ctx)
	if err != nil {
		if errors.Is(err, store.ErrModeCorrupt) {
			logStartupError("read_mode", err)
			_ = conn.Close()
			return nil, 2
		}
		logStartupError("read_mode", err)
		_ = conn.Close()
		return nil, 1
	}

	effNS := protocol.EffectiveNamespace(cfg.BaseNamespace, ds)
	if err := cfg.ValidateWithDS(ds); err != nil {
		logStartupError("validate_ds", err)
		_ = conn.Close()
		return nil, 2
	}

	ingressIDs, err := config.ParseIngressIDsFile(cfg.IngressIDsFile)
	if err != nil {
		logStartupError("read_ingress_ids", err)
		_ = conn.Close()
		return nil, 2
	}

	return &commonConfig{
		cfg:        cfg,
		conn:       conn,
		ds:         ds,
		effNS:      effNS,
		ingressIDs: ingressIDs,
	}, 0
}

func runDaemon(args []string) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to config JSON")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	cc, exitCode := initCommon(*configPath, false)
	if exitCode != 0 {
		os.Exit(exitCode)
	}
	defer cc.conn.Close()

	cfg := cc.cfg
	ds := cc.ds
	effNS := cc.effNS
	ingressIDs := cc.ingressIDs

	schedStore, err := cc.conn.NewSchedulerStores(effNS)
	if err != nil {
		logStartupError("open_stores", err)
		os.Exit(1)
	}

	wStoresList := make([]*store.WorkerStores, cfg.WorkerCount)
	for i := 0; i < cfg.WorkerCount; i++ {
		ws, err := cc.conn.NewWorkerStores(effNS)
		if err != nil {
			logStartupError("open_stores", err)
			os.Exit(1)
		}
		wStoresList[i] = ws
	}

	// Startup log per §14.2
	type startupLog struct {
		Event            string        `json:"event"`
		DaySeconds       int64         `json:"day_seconds"`
		Namespace        string        `json:"namespace"`
		WorkerCount      int           `json:"worker_count"`
		IngressIDs       []uint32      `json:"ingress_ids"`
		TransitionSocket string        `json:"transition_socket"`
		Policy           policy.Policy `json:"policy"`
	}
	sLog := startupLog{
		Event:            "startup",
		DaySeconds:       ds,
		Namespace:        effNS,
		WorkerCount:      cfg.WorkerCount,
		IngressIDs:       ingressIDs,
		TransitionSocket: cfg.TransitionSocket,
		Policy:           cfg.Policy,
	}
	sData, _ := json.Marshal(sLog)
	fmt.Println(string(sData))

	clk := clock.RealClock{}
	metrics := observability.NewMetrics()
	inf := inflight.NewSet()
	q := queue.NewChannelQueue(cfg.QueueCapacity)
	ctlCache := controlcache.New(wStoresList[0].Control)
	trans := transition.NewClient(cfg.TransitionSocket, time.Duration(cfg.TransitionDialTimeoutMs)*time.Millisecond)

	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics)

	sigCtx, stopSignal := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignal()

	schedCtx, cancelSched := context.WithCancel(context.Background())
	workerCtx, cancelWorker := context.WithCancel(context.Background())

	// Start worker pool
	var wg sync.WaitGroup
	for i := 0; i < cfg.WorkerCount; i++ {
		w := worker.NewWorker(
			i, cfg, ds, ingressIDs, clk,
			wStoresList[i].State, wStoresList[i].Counter, wStoresList[i].Schedule,
			ctlCache, trans, metrics, inf,
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := q.Pop(workerCtx)
				if err != nil {
					return
				}
				jlog := w.Process(workerCtx, j)
				_ = observability.LogJob(jlog)
			}
		}()
	}

	// Start scheduler tick loop
	go func() {
		_ = sched.Run(schedCtx)
	}()

	// Start metrics ticker
	metricsInterval := time.Duration(cfg.MetricsIntervalMs) * time.Millisecond
	if metricsInterval > 0 {
		go func() {
			ticker := time.NewTicker(metricsInterval)
			defer ticker.Stop()
			for {
				select {
				case <-workerCtx.Done():
					return
				case <-ticker.C:
					_ = observability.LogMetrics(metrics, q.Len(), inf.Len())
				}
			}
		}()
	}

	// Wait for shutdown signal
	<-sigCtx.Done()

	// 1. Cancel scheduler context
	cancelSched()

	// 2. Close queue and wait grace for workers
	q.Close()

	workerDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(workerDone)
	}()

	graceDuration := time.Duration(cfg.ShutdownGraceMs) * time.Millisecond
	select {
	case <-workerDone:
	case <-time.After(graceDuration):
		cancelWorker()
		<-workerDone
	}

	// 3. Emit metrics one last time, close stores, log shutdown, exit 0
	_ = observability.LogMetrics(metrics, q.Len(), inf.Len())
	_ = cc.conn.Close()
	fmt.Println(`{"event":"shutdown"}`)
	os.Exit(0)
}

func runOnce(args []string) {
	fs := flag.NewFlagSet("once", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to config JSON")
	dayFlag := fs.Int64("day", -1, "filter OID day")
	includeOpenDay := fs.Bool("include-open-day", false, "include open day in scan")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	cc, exitCode := initCommon(*configPath, false)
	if exitCode != 0 {
		os.Exit(exitCode)
	}
	defer cc.conn.Close()

	cfg := cc.cfg
	ds := cc.ds
	effNS := cc.effNS
	ingressIDs := cc.ingressIDs

	schedStore, err := cc.conn.NewSchedulerStores(effNS)
	if err != nil {
		logStartupError("open_stores", err)
		os.Exit(1)
	}

	wStoresList := make([]*store.WorkerStores, cfg.WorkerCount)
	for i := 0; i < cfg.WorkerCount; i++ {
		ws, err := cc.conn.NewWorkerStores(effNS)
		if err != nil {
			logStartupError("open_stores", err)
			os.Exit(1)
		}
		wStoresList[i] = ws
	}

	clk := clock.RealClock{}
	metrics := observability.NewMetrics()
	inf := inflight.NewSet()
	q := queue.NewChannelQueue(cfg.QueueCapacity)
	ctlCache := controlcache.New(wStoresList[0].Control)
	trans := transition.NewClient(cfg.TransitionSocket, time.Duration(cfg.TransitionDialTimeoutMs)*time.Millisecond)

	ctx := context.Background()

	// Start worker pool
	var wg sync.WaitGroup
	for i := 0; i < cfg.WorkerCount; i++ {
		w := worker.NewWorker(
			i, cfg, ds, ingressIDs, clk,
			wStoresList[i].State, wStoresList[i].Counter, wStoresList[i].Schedule,
			ctlCache, trans, metrics, inf,
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := q.Pop(ctx)
				if err != nil {
					return
				}
				jlog := w.Process(ctx, j)
				_ = observability.LogJob(jlog)
			}
		}()
	}

	nowSec := clk.Now().Unix()
	closedDay, err := scheduler.ClosedDay(nowSec, cfg.CloseGraceMs, ds)
	if err != nil {
		logStartupError("closed_day", err)
		os.Exit(1)
	}

	var filterDay *int64
	// Check if --day flag was explicitly provided
	hasDayFlag := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "day" {
			hasDayFlag = true
		}
	})
	if hasDayFlag {
		filterDay = dayFlag
	}

	sched := scheduler.NewScheduler(cfg, ds, clk, schedStore, q, inf, metrics)
	for {
		if err := sched.RunPass(ctx, closedDay, filterDay, *includeOpenDay); err != nil {
			logStartupError("scheduler_pass", err)
			os.Exit(1)
		}

		// Wait for in-flight and queued jobs of this pass to finish
		for q.Len() > 0 || inf.Len() > 0 {
			time.Sleep(10 * time.Millisecond)
		}

		if sched.LastPassQueued() == 0 {
			break
		}
	}

	q.Close()
	wg.Wait()

	snap := metrics.Snapshot(0, 0)
	fmt.Printf(`{"event":"once_summary","jobs":%d,"committed":%d,"conflict":%d,"deferred":%d,"dropped":%d}`+"\n",
		snap.JobsDone, snap.ResultCommitted, snap.ResultConflict, snap.ResultDeferred, snap.ResultDropped)
	os.Exit(0)
}

func runEval(args []string) {
	fs := flag.NewFlagSet("eval", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to config JSON")
	tenant := fs.String("tenant", "", "bucket tenant")
	bucketInstance := fs.String("bucket-instance", "", "bucket instance")
	keyHex := fs.String("key-hex", "", "key hex")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	if *bucketInstance == "" || *keyHex == "" {
		fmt.Fprintf(os.Stderr, "--bucket-instance and --key-hex flags are required\n")
		os.Exit(2)
	}

	keyBytes, err := hex.DecodeString(*keyHex)
	if err != nil || len(keyBytes) == 0 {
		fmt.Fprintf(os.Stderr, "invalid key-hex: %v\n", err)
		os.Exit(2)
	}
	key := string(keyBytes)

	cc, exitCode := initCommon(*configPath, false)
	if exitCode != 0 {
		os.Exit(exitCode)
	}
	defer cc.conn.Close()

	cfg := cc.cfg
	ds := cc.ds
	effNS := cc.effNS
	ingressIDs := cc.ingressIDs

	ws, err := cc.conn.NewWorkerStores(effNS)
	if err != nil {
		logStartupError("open_stores", err)
		os.Exit(1)
	}

	clk := clock.RealClock{}
	ctlCache := controlcache.New(ws.Control)
	trans := transition.NewClient(cfg.TransitionSocket, time.Duration(cfg.TransitionDialTimeoutMs)*time.Millisecond)

	ctx := context.Background()

	// Read control to compute V/S
	var shardVer, shard uint64
	ctl, err := ws.Control.Read(ctx, *tenant, *bucketInstance)
	if err == nil && ctl != nil && ctl.NumShards > 0 {
		shardVer = ctl.ShardVersion
		shard = uint64(protocol.ObjectShardID(protocol.DJB32(keyBytes), ctl.NumShards))
	}

	w := worker.NewWorker(
		0, cfg, ds, ingressIDs, clk,
		ws.State, ws.Counter, ws.Schedule,
		ctlCache, trans, nil, nil,
	)

	j := job.Job{
		Day:            -1,
		Tenant:         *tenant,
		BucketInstance: *bucketInstance,
		ShardVersion:   shardVer,
		Shard:          shard,
		Key:            key,
	}

	jlog := w.Process(ctx, j)
	_ = observability.LogJob(jlog)
	os.Exit(0)
}

type float17 float64

func (f float17) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatFloat(float64(f), 'g', 17, 64)), nil
}

type inspectPending struct {
	LeaseUntilUnixMs uint64 `json:"lease_until_unix_ms"`
	Target           string `json:"target"`
	JobID            string `json:"job_id"`
}

type inspectState struct {
	Generation  uint64          `json:"generation"`
	Score       float17         `json:"score"`
	LastEvalDay int64           `json:"last_eval_day"`
	NextEvalDay int64           `json:"next_eval_day"`
	LastCnt     int64           `json:"last_cnt"`
	Deleted     bool            `json:"deleted"`
	Pending     *inspectPending `json:"pending"`
}

type inspectOutput struct {
	Event          string        `json:"event"`
	Tenant         string        `json:"tenant"`
	BucketInstance string        `json:"bucket_instance"`
	ShardVersion   uint64        `json:"shard_version"`
	Shard          uint64        `json:"shard"`
	KeyHex         string        `json:"key_hex"`
	State          *inspectState `json:"state"`
	Tot            int64         `json:"tot"`
	Today          int64         `json:"today"`
	ClosedDay      int64         `json:"closed_day"`
	ScheduleDays   []int64       `json:"schedule_days"`
}

func runInspect(args []string) {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to config JSON")
	tenant := fs.String("tenant", "", "bucket tenant")
	bucketInstance := fs.String("bucket-instance", "", "bucket instance")
	keyHex := fs.String("key-hex", "", "key hex")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	if *bucketInstance == "" || *keyHex == "" {
		fmt.Fprintf(os.Stderr, "--bucket-instance and --key-hex flags are required\n")
		os.Exit(2)
	}

	keyBytes, err := hex.DecodeString(*keyHex)
	if err != nil || len(keyBytes) == 0 {
		fmt.Fprintf(os.Stderr, "invalid key-hex: %v\n", err)
		os.Exit(2)
	}
	key := string(keyBytes)

	cc, exitCode := initCommon(*configPath, false)
	if exitCode != 0 {
		os.Exit(exitCode)
	}
	defer cc.conn.Close()

	cfg := cc.cfg
	ds := cc.ds
	effNS := cc.effNS
	ingressIDs := cc.ingressIDs

	ws, err := cc.conn.NewWorkerStores(effNS)
	if err != nil {
		logStartupError("open_stores", err)
		os.Exit(1)
	}

	ctx := context.Background()

	// 1. Read control
	ctl, err := ws.Control.Read(ctx, *tenant, *bucketInstance)
	if err != nil {
		logStartupError("read_control", err)
		os.Exit(1)
	}
	shardVer := ctl.ShardVersion
	shard := uint64(protocol.ObjectShardID(protocol.DJB32(keyBytes), ctl.NumShards))

	// 2. Read state
	oidState := protocol.StateOID(*tenant, *bucketInstance, shardVer, shard)
	raw, err := ws.State.Read(ctx, oidState, key)
	if err != nil {
		logStartupError("read_state", err)
		os.Exit(1)
	}

	var stOut *inspectState
	if raw != nil {
		st, err := state.Decode(raw)
		if err != nil {
			logStartupError("decode_state", err)
			os.Exit(1)
		}
		var pOut *inspectPending
		if st.Pending != nil {
			pOut = &inspectPending{
				LeaseUntilUnixMs: st.Pending.LeaseUntilUnixMs,
				Target:           st.Pending.Target,
				JobID:            st.Pending.JobID,
			}
		}
		stOut = &inspectState{
			Generation:  st.Generation,
			Score:       float17(st.Score),
			LastEvalDay: st.LastEvalDay,
			NextEvalDay: st.NextEvalDay,
			LastCnt:     st.LastCnt,
			Deleted:     st.Deleted,
			Pending:     pOut,
		}
	}

	// 3. Tot counter
	var tot int64
	for _, ingressID := range ingressIDs {
		oidCnt := protocol.CounterOID(*tenant, *bucketInstance, shardVer, ingressID, shard)
		v, present, err := ws.Counter.Read(ctx, oidCnt, key)
		if err != nil {
			logStartupError("read_counter", err)
			os.Exit(1)
		}
		if present {
			tot += v
		}
	}

	// 4. Time
	clk := clock.RealClock{}
	nowSec := clk.Now().Unix()
	today, _ := protocol.DayIndex(nowSec, ds)
	closedDay, _ := scheduler.ClosedDay(nowSec, cfg.CloseGraceMs, ds)

	// 5. Schedule days
	scheduleDays := make([]int64, 0)
	_ = ws.Schedule.ListOIDs(ctx, func(oid string) error {
		info, err := scheduler.ParseScheduleOID(oid)
		if err != nil {
			return nil
		}
		if info.Tenant == *tenant && info.BucketInstance == *bucketInstance &&
			info.ShardVersion == shardVer && info.Shard == shard {
			has, err := ws.Schedule.HasKey(ctx, oid, key)
			if err == nil && has {
				scheduleDays = append(scheduleDays, info.Day)
			}
		}
		return nil
	})
	sort.Slice(scheduleDays, func(i, j int) bool {
		return scheduleDays[i] < scheduleDays[j]
	})

	out := inspectOutput{
		Event:          "inspect",
		Tenant:         *tenant,
		BucketInstance: *bucketInstance,
		ShardVersion:   shardVer,
		Shard:          shard,
		KeyHex:         *keyHex,
		State:          stOut,
		Tot:            tot,
		Today:          today,
		ClosedDay:      closedDay,
		ScheduleDays:   scheduleDays,
	}

	data, err := json.Marshal(out)
	if err != nil {
		logStartupError("marshal_inspect", err)
		os.Exit(1)
	}
	fmt.Println(string(data))
	os.Exit(0)
}

func runReconcile(args []string) {
	fs := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to config JSON")
	dryRun := fs.Bool("dry-run", false, "dry run without inserting hints")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	cc, exitCode := initCommon(*configPath, false)
	if exitCode != 0 {
		os.Exit(exitCode)
	}
	defer cc.conn.Close()

	cfg := cc.cfg
	ds := cc.ds
	effNS := cc.effNS
	ingressIDs := cc.ingressIDs

	ws, err := cc.conn.NewReconcilerStores(effNS)
	if err != nil {
		logStartupError("open_stores", err)
		os.Exit(1)
	}

	clk := clock.RealClock{}
	rec := reconcile.NewReconciler(
		cfg, ds, ingressIDs, clk,
		ws.State, ws.Counter, ws.Schedule, ws.Control,
	)

	ctx := context.Background()
	_, err = rec.Run(ctx, *dryRun, os.Stdout)
	if err != nil {
		logStartupError("reconcile_run", err)
		os.Exit(1)
	}
	os.Exit(0)
}

func runMode(args []string) {
	if len(args) == 0 {
		fmt.Fprintf(os.Stderr, "Usage: rgw-tiering-agent mode <get|set> --config <path> [--day-seconds N]\n")
		os.Exit(2)
	}

	sub := args[0]
	subArgs := args[1:]

	switch sub {
	case "get":
		fs := flag.NewFlagSet("mode get", flag.ContinueOnError)
		configPath := fs.String("config", "", "path to config JSON")
		if err := fs.Parse(subArgs); err != nil {
			os.Exit(2)
		}
		cc, exitCode := initCommon(*configPath, true)
		if exitCode != 0 {
			os.Exit(exitCode)
		}
		defer cc.conn.Close()

		ctx := context.Background()
		ds, err := cc.conn.ModeStore().ReadDaySeconds(ctx)
		if err != nil {
			if errors.Is(err, store.ErrModeCorrupt) {
				logStartupError("read_mode", err)
				os.Exit(2)
			}
			logStartupError("read_mode", err)
			os.Exit(1)
		}
		effNS := protocol.EffectiveNamespace(cc.cfg.BaseNamespace, ds)
		fmt.Printf(`{"event":"mode","day_seconds":%d,"namespace":"%s"}`+"\n", ds, effNS)
		os.Exit(0)

	case "set":
		fs := flag.NewFlagSet("mode set", flag.ContinueOnError)
		configPath := fs.String("config", "", "path to config JSON")
		daySeconds := fs.Int64("day-seconds", 0, "day seconds value (1..86400)")
		if err := fs.Parse(subArgs); err != nil {
			os.Exit(2)
		}

		if *daySeconds < 1 || *daySeconds > 86400 {
			fmt.Fprintf(os.Stderr, "--day-seconds must be between 1 and 86400\n")
			os.Exit(2)
		}

		cc, exitCode := initCommon(*configPath, true)
		if exitCode != 0 {
			os.Exit(exitCode)
		}
		defer cc.conn.Close()

		ctx := context.Background()
		if err := cc.conn.ModeStore().WriteDaySeconds(ctx, *daySeconds); err != nil {
			logStartupError("write_mode", err)
			os.Exit(1)
		}
		effNS := protocol.EffectiveNamespace(cc.cfg.BaseNamespace, *daySeconds)
		fmt.Printf(`{"event":"mode_set","day_seconds":%d,"namespace":"%s","note":"restart all ingress and agent processes"}`+"\n",
			*daySeconds, effNS)
		os.Exit(0)

	default:
		fmt.Fprintf(os.Stderr, "unknown mode action: %s\n", sub)
		os.Exit(2)
	}
}
