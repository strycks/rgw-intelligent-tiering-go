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
