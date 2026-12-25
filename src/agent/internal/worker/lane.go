// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Transition lane for concurrency-bounded transition execution.
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §8.2; docs/PLANS/worker-v1/FIX_v1.md §2.2.
// Key Invariant: Backpressure on fast workers via bounded capacity channel; independent RNG per lane goroutine.
// Boundary: Worker internal coordination.

package worker

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

type transitionTask struct {
	w            *Worker
	j            job.Job
	ctl          *protocol.BucketControl
	oidState     string
	prevRaw      []byte
	claimBase    state.State
	mtimeNs      uint64
	score        float64
	want         int
	tot, today   int64
	hintToday    bool
	jlog         observability.JobLog
	deleteKeyErr bool
	start        time.Time
	submitted    time.Time
	emit         func(observability.JobLog)
}

// TransitionLane executes transition tasks with bounded concurrency.
// transition_lane_queued = number of tasks currently in the channel (does not include fast workers
// waiting to send, does not include running tasks); may lag by one tick relative to the channel, but
// equals len(tasks) once the lane is quiet.
type TransitionLane struct {
	size       int
	capacity   int
	tasks      chan *transitionTask
	wg         sync.WaitGroup
	metrics    *observability.Metrics
	closeOnce  sync.Once
	gaugeMu    sync.Mutex
	beforeSend func()
}

func NewTransitionLane(size, capacity int, metrics *observability.Metrics) *TransitionLane {
	if size <= 0 {
		size = 1
	}
	if capacity <= 0 {
		capacity = 64
	}
	return &TransitionLane{
		size:     size,
		capacity: capacity,
		tasks:    make(chan *transitionTask, capacity),
		metrics:  metrics,
	}
}

// publishQueued stores the current channel length. Reads and stores are serialized by gaugeMu, so a
// store never overwrites a value read after it; gaugeMu is never held across a channel operation.
func (l *TransitionLane) publishQueued() {
	if l.metrics == nil {
		return
	}
	l.gaugeMu.Lock()
	l.metrics.SetTransitionLaneQueued(len(l.tasks))
	l.gaugeMu.Unlock()
}

func (l *TransitionLane) Start(ctx context.Context) {
	for i := 0; i < l.size; i++ {
		workerID := i
		l.wg.Add(1)
		go func(id int) {
			defer l.wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)*7919))
			for task := range l.tasks {
				l.publishQueued()
				if l.metrics != nil {
					l.metrics.IncTransitionLaneActive()
				}
				waitMs := time.Since(task.submitted).Milliseconds()
				if waitMs < 0 {
					waitMs = 0
				}
				laneWaitMs := &waitMs

				task.w.execTask(ctx, task, rng, laneWaitMs)

				if l.metrics != nil {
					l.metrics.DecTransitionLaneActive()
				}
			}
		}(workerID)
	}
}

func (l *TransitionLane) Submit(ctx context.Context, task *transitionTask) error {
	if l.beforeSend != nil {
		l.beforeSend()
	}
	select {
	case <-ctx.Done():
		l.publishQueued()
		return ctx.Err()
	case l.tasks <- task:
		l.publishQueued()
		return nil
	}
}

func (l *TransitionLane) Close() {
	l.closeOnce.Do(func() {
		close(l.tasks)
	})
}

func (l *TransitionLane) Wait() {
	l.wg.Wait()
}
