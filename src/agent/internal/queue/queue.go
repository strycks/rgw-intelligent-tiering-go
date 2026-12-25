// SPDX-License-Identifier: LGPL-2.1-or-later

// Package queue provides a bounded blocking job queue connecting Scheduler and Workers.
// Spec: docs/PLANS/agent/PLAN_v1.md §4.1, §14.2
// Invariant: Push blocks when queue is full; Pop returns ErrClosed only when closed and drained.
// Boundary: Transient in-memory queue; not a durable store of work.

package queue

import (
	"context"
	"errors"
	"sync"

	"github.com/strycks/rgw-tiering-agent/internal/job"
)

// ErrClosed indicates the job queue has been closed and fully drained.
var ErrClosed = errors.New("job queue closed")

// JobQueue defines the interface for passing jobs between Scheduler and Workers.
type JobQueue interface {
	Push(ctx context.Context, j job.Job) error // blocks when full; returns ctx.Err() on cancel
	Pop(ctx context.Context) (job.Job, error)  // returns ErrClosed when closed and empty
	Close()
	Len() int
}

// Invariant: callers only Close after every producer has stopped; Push after Close returns ErrClosed or the job is still accepted — never panics.
type channelQueue struct {
	ch        chan job.Job
	closeOnce sync.Once
	closed    chan struct{}
}

// NewChannelQueue creates a bounded in-memory JobQueue with the specified capacity.
func NewChannelQueue(capacity int) JobQueue {
	if capacity <= 0 {
		capacity = 64
	}
	return &channelQueue{
		ch:     make(chan job.Job, capacity),
		closed: make(chan struct{}),
	}
}

func (q *channelQueue) Push(ctx context.Context, j job.Job) error {
	select {
	case <-q.closed:
		return ErrClosed
	default:
	}

	select {
	case q.ch <- j:
		return nil
	case <-q.closed:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *channelQueue) Pop(ctx context.Context) (job.Job, error) {
	select {
	case j := <-q.ch:
		return j, nil
	case <-ctx.Done():
		return job.Job{}, ctx.Err()
	case <-q.closed:
		select {
		case j := <-q.ch:
			return j, nil
		default:
			return job.Job{}, ErrClosed
		}
	}
}

func (q *channelQueue) Close() {
	q.closeOnce.Do(func() {
		close(q.closed)
	})
}

func (q *channelQueue) Len() int {
	return len(q.ch)
}
