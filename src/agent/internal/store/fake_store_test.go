// Purpose: Unit tests for FakeStateStore CAS semantics (U-CAS-F).
// Spec reference: PLAN_v1.md §21.1 (U-CAS-F), §8.2 (E6-E8).
// Key Invariant: Matches Ceph OMAP CMP2 semantics: empty old matches absent only; mismatch yields ErrCASConflict.
// Boundary: In-memory store tests.

package store

import (
	"bytes"
	"context"
	"errors"
	"testing"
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
