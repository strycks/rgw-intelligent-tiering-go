// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for versioned schedule store operations (U-SS-01, U-SS-02).
// Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §4.3, §8.
// Key Invariant: SSI5: Store version tracking matches RADOS assert_version semantics.
// Boundary: In-memory FakeScheduleStore testing only.

package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestU_SS_01(t *testing.T) {
	ctx := context.Background()
	s := NewFakeScheduleStore()

	// 1. Absent OID -> (nil, false, 0, nil)
	keys, more, ver, err := s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("unexpected error for absent OID: %v", err)
	}
	if keys != nil || more || ver != 0 {
		t.Fatalf("expected (nil, false, 0), got (%v, %v, %d)", keys, more, ver)
	}

	// 2. Insert creates OID with version 1
	if err := s.Insert(ctx, "oid1", "k1"); err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	keys, more, ver, err = s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if !reflect.DeepEqual(keys, []string{"k1"}) || more || ver != 1 {
		t.Fatalf("expected (['k1'], false, 1), got (%v, %v, %d)", keys, more, ver)
	}

	// 3. Each Insert / DeleteKey increments version by 1
	if err := s.Insert(ctx, "oid1", "k2"); err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	keys, more, ver, err = s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if !reflect.DeepEqual(keys, []string{"k1", "k2"}) || more || ver != 2 {
		t.Fatalf("expected (['k1', 'k2'], false, 2), got (%v, %v, %d)", keys, more, ver)
	}

	if err := s.DeleteKey(ctx, "oid1", "k1"); err != nil {
		t.Fatalf("delete key failed: %v", err)
	}
	keys, more, ver, err = s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if !reflect.DeepEqual(keys, []string{"k2"}) || more || ver != 3 {
		t.Fatalf("expected (['k2'], false, 3), got (%v, %v, %d)", keys, more, ver)
	}

	// 4. ReadPageVersioned increments ReadPageCalls and calls ReadPageHook, NextReadPageError like ReadPage
	callsBefore := s.ReadPageCalls()
	hookCalled := false
	s.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		hookCalled = true
		if oid != "oid1" || max != 10 {
			t.Errorf("hook received unexpected args: oid=%s max=%d", oid, max)
		}
		return nil
	}
	_, _, _, err = s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if !hookCalled {
		t.Fatalf("ReadPageHook was not called")
	}
	if s.ReadPageCalls() != callsBefore+1 {
		t.Fatalf("expected ReadPageCalls to increment by 1")
	}
	s.ReadPageHook = nil

	// Test NextReadPageError
	sentinelErr := errors.New("sentinel read error")
	s.NextReadPageError = sentinelErr
	callsBefore = s.ReadPageCalls()
	_, _, _, err = s.ReadPageVersioned(ctx, "oid1", "", 10)
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	if s.ReadPageCalls() != callsBefore+1 {
		t.Fatalf("expected ReadPageCalls to increment on NextReadPageError")
	}
}

func TestU_SS_02(t *testing.T) {
	ctx := context.Background()
	s := NewFakeScheduleStore()

	// 1. Absent OID -> nil
	if err := s.RemoveOIDIfVersion(ctx, "absent", 1); err != nil {
		t.Fatalf("expected nil for absent OID, got %v", err)
	}

	// 2. Setup OID with keys
	if err := s.Insert(ctx, "oid1", "k1"); err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	// version is 1
	// Wrong version -> ErrVersionMismatch, keys intact
	err := s.RemoveOIDIfVersion(ctx, "oid1", 999)
	if !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("expected ErrVersionMismatch, got %v", err)
	}
	keys, _, ver, err := s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if !reflect.DeepEqual(keys, []string{"k1"}) || ver != 1 {
		t.Fatalf("expected keys intact with ver 1, got keys=%v ver=%d", keys, ver)
	}

	// 3. Correct version -> removed, OID becomes absent
	if err := s.RemoveOIDIfVersion(ctx, "oid1", 1); err != nil {
		t.Fatalf("expected nil on correct version removal, got %v", err)
	}
	keys, more, ver, err := s.ReadPageVersioned(ctx, "oid1", "", 10)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if keys != nil || more || ver != 0 {
		t.Fatalf("expected absent OID after removal, got keys=%v ver=%d", keys, ver)
	}

	// 4. Increments RemoveOIDCalls, calls RemoveOIDHook, NextRemoveOIDError like RemoveOID
	callsBefore := s.RemoveOIDCalls()
	hookCalled := false
	s.RemoveOIDHook = func(n int, oid string) error {
		hookCalled = true
		if oid != "oid2" {
			t.Errorf("hook received unexpected oid: %s", oid)
		}
		return nil
	}
	_ = s.RemoveOIDIfVersion(ctx, "oid2", 1)
	if !hookCalled {
		t.Fatalf("RemoveOIDHook was not called")
	}
	if s.RemoveOIDCalls() != callsBefore+1 {
		t.Fatalf("expected RemoveOIDCalls to increment")
	}
	s.RemoveOIDHook = nil

	sentinelErr := errors.New("sentinel remove error")
	s.NextRemoveOIDError = sentinelErr
	callsBefore = s.RemoveOIDCalls()
	err = s.RemoveOIDIfVersion(ctx, "oid2", 1)
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	if s.RemoveOIDCalls() != callsBefore+1 {
		t.Fatalf("expected RemoveOIDCalls to increment on NextRemoveOIDError")
	}
}
