// SPDX-License-Identifier: LGPL-2.1-or-later

package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/job"
)

func TestQueuePushPopDrain(t *testing.T) {
	q := NewChannelQueue(2)
	ctx := context.Background()

	j1 := job.Job{Day: 1, Key: "k1"}
	j2 := job.Job{Day: 2, Key: "k2"}

	if err := q.Push(ctx, j1); err != nil {
		t.Fatalf("push j1: %v", err)
	}
	if err := q.Push(ctx, j2); err != nil {
		t.Fatalf("push j2: %v", err)
	}
	if q.Len() != 2 {
		t.Fatalf("q.Len() = %d; want 2", q.Len())
	}

	// Push on full queue with timeout should timeout
	ctxTimeout, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	j3 := job.Job{Day: 3, Key: "k3"}
	if err := q.Push(ctxTimeout, j3); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on full queue, got: %v", err)
	}

	// Close queue: elements remain until drained
	q.Close()

	p1, err := q.Pop(ctx)
	if err != nil || p1.Key != "k1" {
		t.Fatalf("pop 1: %v, job: %+v", err, p1)
	}
	p2, err := q.Pop(ctx)
	if err != nil || p2.Key != "k2" {
		t.Fatalf("pop 2: %v, job: %+v", err, p2)
	}

	// Queue is now empty and closed -> ErrClosed
	_, err = q.Pop(ctx)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on empty closed queue, got: %v", err)
	}
}

func TestU_Q_01(t *testing.T) {
	// cap 1, queue full, 3 goroutines Push blocking, then Close -> no panic; each Push returns ErrClosed or nil.
	q := NewChannelQueue(1)
	ctx := context.Background()

	// Fill the queue
	if err := q.Push(ctx, job.Job{Key: "initial"}); err != nil {
		t.Fatalf("push initial: %v", err)
	}

	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func(id int) {
			err := q.Push(ctx, job.Job{Key: "blocked"})
			errs <- err
		}(i)
	}

	// Give goroutines time to block in Push
	time.Sleep(20 * time.Millisecond)

	// Close queue while 3 Push goroutines are blocking
	q.Close()

	for i := 0; i < 3; i++ {
		err := <-errs
		if err != nil && !errors.Is(err, ErrClosed) {
			t.Fatalf("push returned unexpected error: %v", err)
		}
	}
}

func TestU_Q_02(t *testing.T) {
	// push 3 jobs, Close, Pop x4 -> 3 jobs in order, then ErrClosed
	q := NewChannelQueue(5)
	ctx := context.Background()

	for _, k := range []string{"j1", "j2", "j3"} {
		if err := q.Push(ctx, job.Job{Key: k}); err != nil {
			t.Fatalf("push %s: %v", k, err)
		}
	}

	q.Close()

	for _, expectedKey := range []string{"j1", "j2", "j3"} {
		j, err := q.Pop(ctx)
		if err != nil {
			t.Fatalf("pop for %s failed: %v", expectedKey, err)
		}
		if j.Key != expectedKey {
			t.Fatalf("expected key %s, got %s", expectedKey, j.Key)
		}
	}

	// 4th pop must return ErrClosed
	_, err := q.Pop(ctx)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on 4th pop, got: %v", err)
	}
}
