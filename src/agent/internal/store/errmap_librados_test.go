// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for store error mapping with real go-ceph error sentinels (U-ERR-03).
// Spec reference: docs/PLANS/agent/FIX_v2.md §5.1.4.
// Key Invariant: Real go-ceph error types are correctly classified and retain syscall errno matching.
// Boundary: Requires librados build tag; executes on build-host.

//go:build librados

package store

import (
	"errors"
	"syscall"
	"testing"

	"github.com/ceph/go-ceph/rados"
)

func TestU_ERR_03(t *testing.T) {
	// MapWriteError with rados.ErrPermissionDenied -> ErrPermanent and syscall.EPERM
	errW := MapWriteError("w", "o", rados.ErrPermissionDenied)
	if !errors.Is(errW, ErrPermanent) {
		t.Fatalf("MapWriteError(ErrPermissionDenied): expected ErrPermanent, got %v", errW)
	}
	if !errors.Is(errW, syscall.EPERM) {
		t.Fatalf("MapWriteError(ErrPermissionDenied): expected errors.Is(syscall.EPERM), got %v", errW)
	}

	// MapReadError with rados.ErrNotFound -> ErrObjectNotFound and syscall.ENOENT
	errR1 := MapReadError("r", "o", rados.ErrNotFound)
	if !errors.Is(errR1, ErrObjectNotFound) {
		t.Fatalf("MapReadError(ErrNotFound): expected ErrObjectNotFound, got %v", errR1)
	}
	if !errors.Is(errR1, syscall.ENOENT) {
		t.Fatalf("MapReadError(ErrNotFound): expected errors.Is(syscall.ENOENT), got %v", errR1)
	}

	// MapReadError with rados.ErrNotConnected -> ErrPermanent and syscall.ENOTCONN
	errR2 := MapReadError("r", "o", rados.ErrNotConnected)
	if !errors.Is(errR2, ErrPermanent) {
		t.Fatalf("MapReadError(ErrNotConnected): expected ErrPermanent, got %v", errR2)
	}
	if !errors.Is(errR2, syscall.ENOTCONN) {
		t.Fatalf("MapReadError(ErrNotConnected): expected errors.Is(syscall.ENOTCONN), got %v", errR2)
	}
}
