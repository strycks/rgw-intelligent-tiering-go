package store

import (
	"context"
	"testing"
)

func TestFakeStoreBasic(t *testing.T) {
	ctx := context.Background()
	s := NewFakeStore()

	// Initial read on non-existent object -> 0
	vals, err := s.ReadCounters(ctx, "oid1", []string{"keyA", "keyB"})
	if err != nil {
		t.Fatalf("ReadCounters error: %v", err)
	}
	if vals["keyA"] != 0 || vals["keyB"] != 0 {
		t.Errorf("expected 0, got: %v", vals)
	}

	// Set values
	err = s.SetCounters(ctx, "oid1", map[string]int64{"keyA": 107})
	if err != nil {
		t.Fatalf("SetCounters error: %v", err)
	}

	vals2, err := s.ReadCounters(ctx, "oid1", []string{"keyA", "keyB"})
	if err != nil {
		t.Fatalf("ReadCounters 2 error: %v", err)
	}
	if vals2["keyA"] != 107 || vals2["keyB"] != 0 {
		t.Errorf("expected 107 and 0, got: %v", vals2)
	}

	// Schedule
	err = s.UpsertSchedule(ctx, "day.2026-09-21.shard.0", []string{"keyA"})
	if err != nil {
		t.Fatalf("UpsertSchedule error: %v", err)
	}
	if !s.HasSchedule("day.2026-09-21.shard.0", "keyA") {
		t.Errorf("expected schedule keyA to be present")
	}
}

func TestFakeStoreFaultInjection(t *testing.T) {
	ctx := context.Background()
	s := NewFakeStore()

	s.SetFailuresLeft = 2
	s.SetErrorToReturn = ErrRetryable

	err := s.SetCounters(ctx, "oid1", map[string]int64{"keyA": 100})
	if err != ErrRetryable {
		t.Errorf("expected ErrRetryable, got: %v", err)
	}

	err = s.SetCounters(ctx, "oid1", map[string]int64{"keyA": 100})
	if err != ErrRetryable {
		t.Errorf("expected ErrRetryable, got: %v", err)
	}

	// 3rd attempt succeeds
	err = s.SetCounters(ctx, "oid1", map[string]int64{"keyA": 100})
	if err != nil {
		t.Fatalf("expected success on 3rd attempt, got: %v", err)
	}

	if s.SetCalls != 3 {
		t.Errorf("expected 3 set calls, got %d", s.SetCalls)
	}
	if s.GetCounter("oid1", "keyA") != 100 {
		t.Errorf("expected 100, got %d", s.GetCounter("oid1", "keyA"))
	}
}
