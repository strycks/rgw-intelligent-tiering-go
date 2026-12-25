// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Lifecycle coordination for daemon run and once subcommand.
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.1, §5.2, PLAN_v1.md §13, §14.2; docs/PLANS/worker-v1/PLAN_v1.md §8.2; docs/PLANS/agent-backoff/PLAN_v1.md §7.3; docs/PLANS/sched-scale/PLAN_v1.md §6.5.
// Key Invariant: Strict shutdown ordering: stop scheduler, stop reaper, close queue, drain workers under grace, stop metrics.
// Boundary: Coordinates goroutines; does not open or close stores/connections.

package lifecycle

import (
	"context"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/worker"
)

type Deps struct {
	Cfg       *config.ResolvedConfig
	Scheduler *scheduler.Scheduler
	Reaper    *scheduler.Reaper
	Workers   []*worker.Worker
	Lane      *worker.TransitionLane
	Queue     queue.JobQueue
	Inflight  *inflight.Set
	Metrics   *observability.Metrics
	Log       *observability.Logger
	DropLog   *observability.DropLogLimiter
}

type OnceSummary struct {
	Jobs      uint64
	Committed uint64
	Conflict  uint64
	Deferred  uint64
	Dropped   uint64
}

// Run runs the daemon until sigCtx is canceled, then shuts down per FIX_v1 §5.2.
// Returns after scheduler, workers, and metrics goroutine have exited.
// Does not close stores or connection (caller does that).
func Run(sigCtx context.Context, d Deps) error {
	schedCtx, cancelSched := context.WithCancel(context.Background())
	defer cancelSched()

	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()

	// Start lane if configured
	if d.Lane != nil {
		d.Lane.Start(workerCtx)
	}

	// Start workers
	var wg sync.WaitGroup
	for _, w := range d.Workers {
		wg.Add(1)
		go func(wrk *worker.Worker) {
			defer wg.Done()
			for {
				j, err := d.Queue.Pop(workerCtx)
				if err != nil {
					return
				}
				wrk.Handle(workerCtx, j, func(l observability.JobLog) {
					// Invariant: ABI4: Each dropped job in run mode is logged once or counted once in suppressed.
					// Invariant: ABI5: Non-dropped jobs are always logged in full.
					if d.DropLog != nil && l.Result == "dropped" && !d.DropLog.Allow(l.DropReason) {
						return
					}
					if d.Log != nil {
						_ = d.Log.Job(l)
					}
				})
			}
		}(w)
	}

	reapCtx, cancelReap := context.WithCancel(context.Background())
	defer cancelReap()

	// Start reaper if configured
	if d.Reaper != nil {
		d.Reaper.Start(reapCtx)
	}

	// Start scheduler goroutine
	schedDone := make(chan error, 1)
	go func() {
		schedDone <- d.Scheduler.Run(schedCtx)
	}()

	// Start drop log flush ticker with its own context
	dropLogCtx, cancelDropLog := context.WithCancel(context.Background())
	defer cancelDropLog()
	dropLogDone := make(chan struct{})
	if d.DropLog != nil && d.DropLog.IntervalMs() > 0 {
		go func() {
			defer close(dropLogDone)
			ticker := time.NewTicker(time.Duration(d.DropLog.IntervalMs()) * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-dropLogCtx.Done():
					return
				case <-ticker.C:
					if d.Log != nil {
						for _, s := range d.DropLog.Flush() {
							_ = d.Log.DropSummary(s)
						}
					}
				}
			}
		}()
	} else {
		close(dropLogDone)
	}

	// Start metrics ticker with its OWN context per FIX_v1 §5.2 step 4
	metricsCtx, cancelMetrics := context.WithCancel(context.Background())
	defer cancelMetrics()
	metricsDone := make(chan struct{})
	metricsInterval := time.Duration(d.Cfg.MetricsIntervalMs) * time.Millisecond
	if metricsInterval > 0 {
		go func() {
			defer close(metricsDone)
			ticker := time.NewTicker(metricsInterval)
			defer ticker.Stop()
			for {
				select {
				case <-metricsCtx.Done():
					return
				case <-ticker.C:
					if d.Log != nil {
						_ = d.Log.Metrics(d.Metrics, d.Queue.Len(), d.Inflight.Len())
					}
				}
			}
		}()
	} else {
		close(metricsDone)
	}

	// Wait for shutdown signal
	<-sigCtx.Done()

	// 1. Cancel schedCtx; wait for Scheduler goroutine to return
	cancelSched()
	<-schedDone

	// Stop reaper after scheduler stops
	if d.Reaper != nil {
		cancelReap()
		d.Reaper.Wait()
	}

	// 2. Queue.Close() (no more producers)
	d.Queue.Close()

	// 3. Workers process remainder in queue within shutdown_grace_ms; when grace expires -> cancel workerCtx, wait for workers
	workerDone := make(chan struct{})
	go func() {
		wg.Wait()
		if d.Lane != nil {
			d.Lane.Close()
			d.Lane.Wait()
		}
		close(workerDone)
	}()

	graceDuration := time.Duration(d.Cfg.ShutdownGraceMs) * time.Millisecond
	select {
	case <-workerDone:
	case <-time.After(graceDuration):
		cancelWorker()
		<-workerDone
	}

	// Stop drop log flush goroutine, then flush remaining summaries before metrics shutdown
	cancelDropLog()
	<-dropLogDone
	if d.DropLog != nil && d.Log != nil {
		for _, s := range d.DropLog.Flush() {
			_ = d.Log.DropSummary(s)
		}
	}

	// 4. Cancel metrics context; wait for metrics goroutine to exit
	cancelMetrics()
	<-metricsDone

	return nil
}

// Once runs exactly one pass of the scheduler and waits for workers to drain the queue.
func Once(sigCtx context.Context, d Deps, sel scheduler.Selection) (OnceSummary, error) {
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelWorker()

	// 1. Start lane if configured
	if d.Lane != nil {
		d.Lane.Start(workerCtx)
	}

	// 2. Start len(Workers) goroutines
	var wg sync.WaitGroup
	for _, w := range d.Workers {
		wg.Add(1)
		go func(wrk *worker.Worker) {
			defer wg.Done()
			for {
				j, err := d.Queue.Pop(workerCtx)
				if err != nil {
					return
				}
				wrk.Handle(workerCtx, j, func(l observability.JobLog) {
					if d.Log != nil {
						_ = d.Log.Job(l)
					}
				})
			}
		}(w)
	}

	// 3. Run RunPass once in the calling goroutine (schedCtx child of sigCtx)
	schedCtx, cancelSched := context.WithCancel(sigCtx)
	defer cancelSched()
	passErr := d.Scheduler.RunPass(schedCtx, sel)

	// 4. Queue.Close() after RunPass returns
	d.Queue.Close()

	// 5. Wait for workers; if sigCtx canceled while waiting, apply grace
	workerDone := make(chan struct{})
	go func() {
		wg.Wait()
		if d.Lane != nil {
			d.Lane.Close()
			d.Lane.Wait()
		}
		close(workerDone)
	}()

	select {
	case <-workerDone:
	case <-sigCtx.Done():
		graceDuration := time.Duration(d.Cfg.ShutdownGraceMs) * time.Millisecond
		select {
		case <-workerDone:
		case <-time.After(graceDuration):
			cancelWorker()
			<-workerDone
		}
	}

	// 5. Return OnceSummary from Metrics.Snapshot
	var snap observability.MetricsSnapshot
	if d.Metrics != nil {
		snap = d.Metrics.Snapshot(d.Queue.Len(), d.Inflight.Len())
	}
	summary := OnceSummary{
		Jobs:      snap.JobsDone,
		Committed: snap.ResultCommitted,
		Conflict:  snap.ResultConflict,
		Deferred:  snap.ResultDeferred,
		Dropped:   snap.ResultDropped,
	}

	if passErr != nil {
		return summary, passErr
	}
	if err := sigCtx.Err(); err != nil {
		return summary, err
	}
	return summary, nil
}
