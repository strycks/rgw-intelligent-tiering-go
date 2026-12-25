// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for FakeStateStore CAS semantics (U-CAS-F).
// Spec reference: PLAN_v1.md section 21.1 (U-CAS-F), section 8.2 (E6-E8); docs/PLANS/sched-recon/PLAN_v1.md §6.1, §8.1.
// Key Invariant: Matches Ceph OMAP CMP2 semantics: empty old matches absent only; mismatch yields ErrCASConflict.
// Boundary: In-memory store tests.

package store

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/strycks/rgw-tiering-ingress/protocol"
)

func TestU_CAS_F(t *testing.T) {
	ctx := context.Background()
	s := NewFakeStateStore()
	oid := "test.oid"
	key := "key1"

	v1 := []byte("version-1")
	v2 := []byte("version-2")
	v3 := []byte("version-3")

	// 1. Absent -> set (old is nil / empty): success
	if err := s.CAS(ctx, oid, key, nil, v1); err != nil {
		t.Fatalf("expected absent->set to succeed, got %v", err)
	}

	readVal, err := s.Read(ctx, oid, key)
	if err != nil || !bytes.Equal(readVal, v1) {
		t.Fatalf("expected %q, got %q (err: %v)", v1, readVal, err)
	}

	// 2. Key exists, but old is empty (expects absent) -> ErrCASConflict
	if err := s.CAS(ctx, oid, key, nil, v2); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("expected ErrCASConflict when setting with empty old on existing key, got %v", err)
	}
	if err := s.CAS(ctx, oid, key, []byte{}, v2); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("expected ErrCASConflict when setting with empty old slice on existing key, got %v", err)
	}

	// 3. Old is wrong bytes -> ErrCASConflict
	wrongOld := []byte("wrong-version")
	if err := s.CAS(ctx, oid, key, wrongOld, v2); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("expected ErrCASConflict when old bytes mismatch, got %v", err)
	}

	// Value should still be v1
	readVal, err = s.Read(ctx, oid, key)
	if err != nil || !bytes.Equal(readVal, v1) {
		t.Fatalf("expected value to remain %q, got %q", v1, readVal)
	}

	// 4. Old is correct bytes -> success, updates to v2
	if err := s.CAS(ctx, oid, key, v1, v2); err != nil {
		t.Fatalf("expected matching old to succeed, got %v", err)
	}

	readVal, err = s.Read(ctx, oid, key)
	if err != nil || !bytes.Equal(readVal, v2) {
		t.Fatalf("expected updated value %q, got %q", v2, readVal)
	}

	// 5. Subsequent update with v2 -> v3
	if err := s.CAS(ctx, oid, key, v2, v3); err != nil {
		t.Fatalf("expected update v2->v3 to succeed, got %v", err)
	}

	readVal, err = s.Read(ctx, oid, key)
	if err != nil || !bytes.Equal(readVal, v3) {
		t.Fatalf("expected updated value %q, got %q", v3, readVal)
	}
}

// U-CAS-F2: Fake CASDelete, CmpDelete, MarkDeleted, MarkPurged, RemoveOID
// Per section 9.2: absent object -> ErrObjectNotFound; absent key + existing object -> ErrCASConflict;
// match -> key deleted, object remains; wrong control status -> ErrCASConflict; absent RemoveOID -> nil
func TestU_CAS_F2(t *testing.T) {
	ctx := context.Background()

	// 1. FakeStateStore CASDelete
	ss := NewFakeStateStore()
	oidState := "state.oid"

	// 1a. Object absent -> ErrObjectNotFound
	err := ss.CASDelete(ctx, oidState, "k1", []byte("val1"))
	if !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("CASDelete on absent object expected ErrObjectNotFound, got %v", err)
	}

	// Create object with "k2"
	ss.Set(oidState, "k2", []byte("val2"))

	// 1b. Key absent while object present -> ErrCASConflict
	err = ss.CASDelete(ctx, oidState, "k1", []byte("val1"))
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("CASDelete on absent key in existing object expected ErrCASConflict, got %v", err)
	}

	// Put "k1"
	ss.Set(oidState, "k1", []byte("val1"))

	// 1c. Old mismatch -> ErrCASConflict
	err = ss.CASDelete(ctx, oidState, "k1", []byte("wrong"))
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("CASDelete with mismatched old expected ErrCASConflict, got %v", err)
	}

	// 1d. Matching old -> success, key deleted, object still present
	err = ss.CASDelete(ctx, oidState, "k1", []byte("val1"))
	if err != nil {
		t.Fatalf("CASDelete with matching old failed: %v", err)
	}
	val, err := ss.Read(ctx, oidState, "k1")
	if err != nil || val != nil {
		t.Fatalf("expected k1 to be absent after CASDelete, got %q, err=%v", val, err)
	}
	val2, err := ss.Read(ctx, oidState, "k2")
	if err != nil || !bytes.Equal(val2, []byte("val2")) {
		t.Fatalf("expected k2 to remain present in object, got %q, err=%v", val2, err)
	}

	// 2. FakeCounterStore CmpDelete
	cs := NewFakeCounterStore()
	oidCnt := "cnt.oid"

	// 2a. Object absent -> ErrObjectNotFound
	err = cs.CmpDelete(ctx, oidCnt, "k1", []byte("10"))
	if !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("CmpDelete on absent object expected ErrObjectNotFound, got %v", err)
	}

	// Create object with "k2"
	cs.Set(oidCnt, "k2", 20)

	// 2b. Key absent while object present -> ErrCASConflict
	err = cs.CmpDelete(ctx, oidCnt, "k1", []byte("10"))
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("CmpDelete on absent key in existing object expected ErrCASConflict, got %v", err)
	}

	// Put "k1" = 10
	cs.Set(oidCnt, "k1", 10)

	// 2c. Expected mismatch -> ErrCASConflict
	err = cs.CmpDelete(ctx, oidCnt, "k1", []byte("99"))
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("CmpDelete with mismatched expected value expected ErrCASConflict, got %v", err)
	}

	// 2d. Matching expected -> success, key deleted, object still present
	err = cs.CmpDelete(ctx, oidCnt, "k1", []byte("10"))
	if err != nil {
		t.Fatalf("CmpDelete with matching expected failed: %v", err)
	}
	raw, present, err := cs.ReadRaw(ctx, oidCnt, "k1")
	if err != nil || present || raw != nil {
		t.Fatalf("expected k1 to be absent after CmpDelete, got present=%v, raw=%q, err=%v", present, raw, err)
	}
	raw2, present2, err := cs.ReadRaw(ctx, oidCnt, "k2")
	if err != nil || !present2 || string(raw2) != "20" {
		t.Fatalf("expected k2 to remain in object, got present=%v, raw=%q, err=%v", present2, raw2, err)
	}

	// 3. FakeControlStore MarkDeleted & MarkPurged
	ctlStore := NewFakeControlStore()

	// 3a. Control absent -> ErrObjectNotFound
	err = ctlStore.MarkDeleted(ctx, "", "b1", 100)
	if !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("MarkDeleted on absent control expected ErrObjectNotFound, got %v", err)
	}
	err = ctlStore.MarkPurged(ctx, "", "b1")
	if !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("MarkPurged on absent control expected ErrObjectNotFound, got %v", err)
	}

	// Set control with status DELETED
	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    50,
	})

	// 3b. MarkDeleted on non-ACTIVE status -> ErrCASConflict
	err = ctlStore.MarkDeleted(ctx, "", "b1", 100)
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("MarkDeleted on DELETED status expected ErrCASConflict, got %v", err)
	}

	// 3c. MarkPurged on DELETED status -> success, status becomes PURGED
	err = ctlStore.MarkPurged(ctx, "", "b1")
	if err != nil {
		t.Fatalf("MarkPurged on DELETED status failed: %v", err)
	}
	ctl, err := ctlStore.Read(ctx, "", "b1")
	if err != nil || ctl.ReshardStatus != protocol.ControlStatusPurged {
		t.Fatalf("expected status PURGED, got %v, ctl=%+v", err, ctl)
	}

	// 3d. MarkPurged on PURGED status (not DELETED) -> ErrCASConflict
	err = ctlStore.MarkPurged(ctx, "", "b1")
	if !errors.Is(err, ErrCASConflict) {
		t.Fatalf("MarkPurged on PURGED status expected ErrCASConflict, got %v", err)
	}

	// Reset to ACTIVE
	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		ReshardStatus: protocol.ControlStatusActive,
	})

	// 3e. MarkDeleted on ACTIVE status -> success, status becomes DELETED, deleted_day set
	err = ctlStore.MarkDeleted(ctx, "", "b1", 200)
	if err != nil {
		t.Fatalf("MarkDeleted on ACTIVE status failed: %v", err)
	}
	ctl, err = ctlStore.Read(ctx, "", "b1")
	if err != nil || ctl.ReshardStatus != protocol.ControlStatusDeleted || ctl.DeletedDay != 200 {
		t.Fatalf("expected status DELETED with DeletedDay 200, got %v, ctl=%+v", err, ctl)
	}

	// 4. RemoveOID: absent -> nil; present -> removed
	// StateStore RemoveOID
	if err := ss.RemoveOID(ctx, "absent.oid"); err != nil {
		t.Fatalf("RemoveOID on absent state oid expected nil, got %v", err)
	}
	if err := ss.RemoveOID(ctx, oidState); err != nil {
		t.Fatalf("RemoveOID on present state oid failed: %v", err)
	}
	val2, err = ss.Read(ctx, oidState, "k2")
	if err != nil || val2 != nil {
		t.Fatalf("expected oidState to be completely removed, got %v, err=%v", val2, err)
	}

	// CounterStore RemoveOID
	if err := cs.RemoveOID(ctx, "absent.oid"); err != nil {
		t.Fatalf("RemoveOID on absent counter oid expected nil, got %v", err)
	}
	if err := cs.RemoveOID(ctx, oidCnt); err != nil {
		t.Fatalf("RemoveOID on present counter oid failed: %v", err)
	}
	raw2, present2, err = cs.ReadRaw(ctx, oidCnt, "k2")
	if err != nil || present2 || raw2 != nil {
		t.Fatalf("expected oidCnt to be completely removed, got %v, present=%v", err, present2)
	}
}

// U-SR-12: FakeStateStore.ReadPage: keys in order, startAfter is exclusive, more is correct when max is exceeded,
// an absent OID returns (nil,false,nil), values are not checked, ReadPageHook and NextReadPageError work, ReadPageCalls counts correctly
func TestU_SR_12(t *testing.T) {
	ctx := context.Background()
	s := NewFakeStateStore()
	oid := "state.oid"

	// an absent OID returns (nil, false, nil)
	kvs, more, err := s.ReadPage(ctx, "absent.oid", "", 10)
	if err != nil || more || kvs != nil {
		t.Fatalf("expected absent oid to return (nil, false, nil), got (%v, %v, %v)", kvs, more, err)
	}

	// Populate keys (not sorted in map, arbitrary values)
	s.Set(oid, "k3", []byte("arbitrary-binary-\x00\xff"))
	s.Set(oid, "k1", []byte("not-an-int"))
	s.Set(oid, "k2", []byte("123"))
	s.Set(oid, "k4", []byte("456"))

	// ReadPage max=2, startAfter="" -> returns k1, k2; more=true; key in order; values not checked/validated
	kvs, more, err = s.ReadPage(ctx, oid, "", 2)
	if err != nil {
		t.Fatalf("ReadPage failed: %v", err)
	}
	if !more {
		t.Fatalf("expected more=true, got false")
	}
	if len(kvs) != 2 || kvs[0].Key != "k1" || kvs[1].Key != "k2" {
		t.Fatalf("expected [k1, k2], got %+v", kvs)
	}
	if !bytes.Equal(kvs[0].Val, []byte("not-an-int")) || !bytes.Equal(kvs[1].Val, []byte("123")) {
		t.Fatalf("unexpected values: %+v", kvs)
	}

	// ReadPage with startAfter="k2", max=2 -> returns k3, k4; more=false
	kvs, more, err = s.ReadPage(ctx, oid, "k2", 2)
	if err != nil {
		t.Fatalf("ReadPage failed: %v", err)
	}
	if more {
		t.Fatalf("expected more=false, got true")
	}
	if len(kvs) != 2 || kvs[0].Key != "k3" || kvs[1].Key != "k4" {
		t.Fatalf("expected [k3, k4], got %+v", kvs)
	}

	// ReadPage with startAfter="k4", max=2 -> returns nil, more=false
	kvs, more, err = s.ReadPage(ctx, oid, "k4", 2)
	if err != nil || more || len(kvs) != 0 {
		t.Fatalf("expected empty page, got (%+v, %v, %v)", kvs, more, err)
	}

	// ReadPageCalls count
	initialCalls := s.ReadPageCalls()
	if initialCalls != 4 {
		t.Fatalf("expected 4 ReadPageCalls, got %d", initialCalls)
	}

	// Test NextReadPageError
	injectedErr := errors.New("injected read page error")
	s.NextReadPageError = injectedErr
	_, _, err = s.ReadPage(ctx, oid, "", 10)
	if !errors.Is(err, injectedErr) {
		t.Fatalf("expected injected error, got %v", err)
	}
	if s.ReadPageCalls() != 5 {
		t.Fatalf("expected 5 ReadPageCalls, got %d", s.ReadPageCalls())
	}
	// Next call without error
	_, _, err = s.ReadPage(ctx, oid, "", 10)
	if err != nil {
		t.Fatalf("expected success after NextReadPageError cleared, got %v", err)
	}
	if s.ReadPageCalls() != 6 {
		t.Fatalf("expected 6 ReadPageCalls, got %d", s.ReadPageCalls())
	}

	// Test ReadPageHook
	hookCalled := false
	hookErr := errors.New("hook error")
	s.ReadPageHook = func(n int, o, after string, max int) error {
		hookCalled = true
		if o != oid || after != "k1" || max != 5 {
			t.Fatalf("hook unexpected args: o=%s after=%s max=%d", o, after, max)
		}
		return hookErr
	}
	_, _, err = s.ReadPage(ctx, oid, "k1", 5)
	if !hookCalled || !errors.Is(err, hookErr) {
		t.Fatalf("expected hook called and hookErr returned, got called=%v err=%v", hookCalled, err)
	}
	if s.ReadPageCalls() != 7 {
		t.Fatalf("expected 7 ReadPageCalls, got %d", s.ReadPageCalls())
	}
}
