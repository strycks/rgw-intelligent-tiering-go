// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

type mockClient struct {
	mu sync.Mutex

	discoverFunc   func(ctx context.Context, req protocol.Request) (protocol.Response, error)
	transitionFunc func(ctx context.Context, req protocol.Request) (protocol.Response, error)

	discoverCalls   []protocol.Request
	transitionCalls []protocol.Request
}

func (m *mockClient) Discover(ctx context.Context, req protocol.Request) (protocol.Response, error) {
	m.mu.Lock()
	m.discoverCalls = append(m.discoverCalls, req)
	fn := m.discoverFunc
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	return protocol.Response{}, errors.New("unimplemented")
}

func (m *mockClient) Transition(ctx context.Context, req protocol.Request) (protocol.Response, error) {
	m.mu.Lock()
	m.transitionCalls = append(m.transitionCalls, req)
	fn := m.transitionFunc
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	return protocol.Response{}, errors.New("unimplemented")
}

// TestDiscoverFirstTable tests the 6 cases required by Section 6.2 of the FIX spec.
func TestDiscoverFirstTable(t *testing.T) {
	fakeItem := itemSpec{
		Bucket:   "b1",
		BucketID: "bi1",
		Object:   "obj1",
		Target:   "COLD",
	}

	t.Run("NOT_FOUND", func(t *testing.T) {
		mock := &mockClient{
			discoverFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				return protocol.Response{Outcome: protocol.OutcomeNotFound}, nil
			},
		}
		r := newRunner(mock, 1*time.Second, true)
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if len(mock.transitionCalls) != 0 {
			t.Fatalf("expected 0 transition calls, got %d", len(mock.transitionCalls))
		}
		if res.Final != "DISCOVER_NOT_FOUND" {
			t.Fatalf("expected DISCOVER_NOT_FOUND, got %s", res.Final)
		}
	})

	t.Run("OVERLOADED_then_ok", func(t *testing.T) {
		discCount := 0
		const targetMtime uint64 = 1789203252479380042
		mock := &mockClient{
			discoverFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				discCount++
				if discCount < 3 {
					return protocol.Response{Outcome: protocol.OutcomeOverloaded}, nil
				}
				return protocol.Response{
					Outcome:       protocol.OutcomeDiscovered,
					SnapshotFlags: protocol.SnapshotPresent,
					MtimeNs:       targetMtime,
				}, nil
			},
			transitionFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				return protocol.Response{Outcome: protocol.OutcomeCompleted, Size: 1024}, nil
			},
		}
		r := newRunner(mock, 1*time.Second, true)
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if len(mock.discoverCalls) != 3 {
			t.Fatalf("expected 3 discover calls, got %d", len(mock.discoverCalls))
		}
		if len(mock.transitionCalls) != 1 {
			t.Fatalf("expected 1 transition call, got %d", len(mock.transitionCalls))
		}
		if mock.transitionCalls[0].ExpectedMtimeNs == nil || *mock.transitionCalls[0].ExpectedMtimeNs != targetMtime {
			t.Fatalf("expected ExpectedMtimeNs=%d, got %v", targetMtime, mock.transitionCalls[0].ExpectedMtimeNs)
		}
		if res.Final != "COMPLETED" {
			t.Fatalf("expected COMPLETED, got %s", res.Final)
		}
	})

	t.Run("Transport_always_error", func(t *testing.T) {
		mock := &mockClient{
			discoverFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				return protocol.Response{}, errors.New("connection reset")
			},
		}
		r := newRunner(mock, 1*time.Second, true)
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if len(mock.discoverCalls) != r.maxRetries+1 {
			t.Fatalf("expected %d discover calls, got %d", r.maxRetries+1, len(mock.discoverCalls))
		}
		if len(mock.transitionCalls) != 0 {
			t.Fatalf("expected 0 transition calls, got %d", len(mock.transitionCalls))
		}
		if res.Final != "DISCOVER_TRANSPORT_EXHAUSTED" {
			t.Fatalf("expected DISCOVER_TRANSPORT_EXHAUSTED, got %s", res.Final)
		}
	})

	t.Run("No_snapshot", func(t *testing.T) {
		mock := &mockClient{
			discoverFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				return protocol.Response{
					Outcome:       protocol.OutcomeDiscovered,
					SnapshotFlags: 0, // No SnapshotPresent
				}, nil
			},
		}
		r := newRunner(mock, 1*time.Second, true)
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if len(mock.transitionCalls) != 0 {
			t.Fatalf("expected 0 transition calls, got %d", len(mock.transitionCalls))
		}
		if res.Final != "DISCOVER_NO_SNAPSHOT" {
			t.Fatalf("expected DISCOVER_NO_SNAPSHOT, got %s", res.Final)
		}
	})

	t.Run("Expected_held_across_retry", func(t *testing.T) {
		const targetMtime uint64 = 1789203252479380042
		transCount := 0
		mock := &mockClient{
			discoverFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				return protocol.Response{
					Outcome:       protocol.OutcomeDiscovered,
					SnapshotFlags: protocol.SnapshotPresent,
					MtimeNs:       targetMtime,
				}, nil
			},
			transitionFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				transCount++
				if transCount == 1 {
					return protocol.Response{Outcome: protocol.OutcomeBusy}, nil
				}
				return protocol.Response{Outcome: protocol.OutcomeCompleted, Size: 2048}, nil
			},
		}
		r := newRunner(mock, 1*time.Second, true)
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if len(mock.transitionCalls) != 2 {
			t.Fatalf("expected 2 transition calls, got %d", len(mock.transitionCalls))
		}
		for i, call := range mock.transitionCalls {
			if call.ExpectedMtimeNs == nil || *call.ExpectedMtimeNs != targetMtime {
				t.Fatalf("call %d: expected ExpectedMtimeNs=%d, got %v", i, targetMtime, call.ExpectedMtimeNs)
			}
		}
		if res.Final != "COMPLETED" {
			t.Fatalf("expected COMPLETED, got %s", res.Final)
		}
	})

	t.Run("Discover_first_off", func(t *testing.T) {
		mock := &mockClient{
			transitionFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				return protocol.Response{Outcome: protocol.OutcomeCompleted, Size: 1024}, nil
			},
		}
		r := newRunner(mock, 1*time.Second, false) // discoverFirst = false
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if len(mock.discoverCalls) != 0 {
			t.Fatalf("expected 0 discover calls, got %d", len(mock.discoverCalls))
		}
		if len(mock.transitionCalls) != 1 {
			t.Fatalf("expected 1 transition call, got %d", len(mock.transitionCalls))
		}
		if mock.transitionCalls[0].ExpectedMtimeNs != nil {
			t.Fatalf("expected nil ExpectedMtimeNs, got %v", mock.transitionCalls[0].ExpectedMtimeNs)
		}
		if res.Final != "COMPLETED" {
			t.Fatalf("expected COMPLETED, got %s", res.Final)
		}
	})
}

// TestSection9_4Tests verifies requirements from Section 9.4.
func TestSection9_4Tests(t *testing.T) {
	fakeItem := itemSpec{
		Bucket:   "b1",
		BucketID: "bi1",
		Object:   "obj1",
		Target:   "COLD",
	}

	t.Run("BUSY_x3_then_COMPLETED_with_simulated_clock", func(t *testing.T) {
		currentTime := time.Date(2026, 9, 24, 10, 0, 0, 0, time.UTC)
		var totalSlept time.Duration

		transCount := 0
		mock := &mockClient{
			transitionFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				transCount++
				if transCount <= 3 {
					return protocol.Response{Outcome: protocol.OutcomeBusy}, nil
				}
				return protocol.Response{Outcome: protocol.OutcomeCompleted, Size: 1048576}, nil
			},
		}

		r := newRunner(mock, 1*time.Second, false)
		r.now = func() time.Time {
			return currentTime
		}
		r.sleep = func(d time.Duration) {
			totalSlept += d
			currentTime = currentTime.Add(d)
		}

		res := r.processItem(0, fakeItem)
		if res.TransitionAttempts != 4 {
			t.Fatalf("expected 4 transition attempts, got %d", res.TransitionAttempts)
		}
		if res.Final != "COMPLETED" {
			t.Fatalf("expected COMPLETED, got %s", res.Final)
		}
		if res.CompletedBytes != 1048576 {
			t.Fatalf("expected 1048576 completed bytes, got %d", res.CompletedBytes)
		}
		if res.Latency < totalSlept {
			t.Fatalf("expected latency >= totalSlept (%v), got %v", totalSlept, res.Latency)
		}

		s := aggregate([]itemResult{res}, res.Latency)
		if s.ItemsByFinal["COMPLETED"] != 1 {
			t.Fatalf("expected items_by_final[COMPLETED]==1, got %d", s.ItemsByFinal["COMPLETED"])
		}
	})

	t.Run("Transport_error_x2_then_COMPLETED", func(t *testing.T) {
		transCount := 0
		mock := &mockClient{
			transitionFunc: func(ctx context.Context, req protocol.Request) (protocol.Response, error) {
				transCount++
				if transCount <= 2 {
					return protocol.Response{}, errors.New("connection refused")
				}
				return protocol.Response{Outcome: protocol.OutcomeCompleted, Size: 512}, nil
			},
		}

		r := newRunner(mock, 1*time.Second, false)
		r.sleep = func(time.Duration) {}

		res := r.processItem(0, fakeItem)
		if res.TransitionAttempts != 3 {
			t.Fatalf("expected 3 transition attempts, got %d", res.TransitionAttempts)
		}
		if res.TransportErrorsTransition != 2 {
			t.Fatalf("expected 2 transition transport errors, got %d", res.TransportErrorsTransition)
		}
		if len(res.AttemptLatencies) != 1 {
			t.Fatalf("expected 1 attempt latency sample, got %d", len(res.AttemptLatencies))
		}
		if res.Final != "COMPLETED" {
			t.Fatalf("expected COMPLETED, got %s", res.Final)
		}
	})
}
