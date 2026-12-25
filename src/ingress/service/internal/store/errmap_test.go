// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for ingress MapStoreError with go-ceph errno structures (U-ING-ERR-02).
// Spec reference: docs/PLANS/agent/FIX_v2.md §5.1.4.
// Key Invariant: Preserves category, op, original error, and syscall.Errno across wrapping shapes.
// Boundary: In-memory unit test without librados cgo.

package store

import (
	"errors"
	"fmt"
	"syscall"
	"testing"
)

type goCephLikeErrno int

func (e goCephLikeErrno) Error() string { return fmt.Sprintf("errno %d", int(e)) }

type goCephLikeError struct{ errno goCephLikeErrno }

func (e goCephLikeError) Error() string   { return fmt.Sprintf("rados: ret=%d", int(e.errno)) }
func (e goCephLikeError) Unwrap() error   { return e.errno }
func (e goCephLikeError) Is(t error) bool { o, ok := t.(goCephLikeError); return ok && o.errno == e.errno }
func (e goCephLikeError) ErrorCode() int  { return int(e.errno) }

type opLikeError struct{ errs []error }

func (e opLikeError) Error() string   { return "operation error" }
func (e opLikeError) Unwrap() []error { return e.errs }
func (e opLikeError) Is(t error) bool {
	o, ok := t.(opLikeError)
	if !ok || len(e.errs) != len(o.errs) {
		return false
	}
	for i := range e.errs {
		if !errors.Is(e.errs[i], o.errs[i]) {
			return false
		}
	}
	return true
}

func TestU_ING_ERR_02(t *testing.T) {
	errnos := []struct {
		e          syscall.Errno
		readCat    error
		writeCat   error
	}{
		{syscall.ENOENT, ErrObjectNotFound, ErrObjectNotFound},
		{syscall.EEXIST, ErrAlreadyExists, ErrAlreadyExists},
		{syscall.EAGAIN, ErrTransient, ErrTransient},
		{syscall.EBUSY, ErrTransient, ErrTransient},
		{syscall.ENOMEM, ErrTransient, ErrTransient},
		{syscall.ETIMEDOUT, ErrTransient, ErrUnknownOutcome},
		{syscall.EPERM, ErrPermanent, ErrPermanent},
		{syscall.EACCES, ErrPermanent, ErrPermanent},
		{syscall.EINVAL, ErrPermanent, ErrPermanent},
		{syscall.E2BIG, ErrPermanent, ErrPermanent},
		{syscall.EOPNOTSUPP, ErrPermanent, ErrPermanent},
		{syscall.ECANCELED, ErrPermanent, ErrUnknownOutcome},
		{syscall.EIO, ErrPermanent, ErrUnknownOutcome},
	}

	for _, tc := range errnos {
		wraps := []struct {
			name string
			makeErr func() error
		}{
			{"bare", func() error { return goCephLikeError{goCephLikeErrno(-int(tc.e))} }},
			{"wrapped", func() error { return fmt.Errorf("ctx: %w", goCephLikeError{goCephLikeErrno(-int(tc.e))}) }},
			{"opLike", func() error { return opLikeError{[]error{goCephLikeError{goCephLikeErrno(-int(tc.e))}}} }},
		}

		for _, w := range wraps {
			orig := w.makeErr()

			// Read
			readMapped := MapStoreError(orig, "read", false)
			if !errors.Is(readMapped, tc.readCat) {
				t.Fatalf("read: errno %v wrap %s: expected category %v, got %v", tc.e, w.name, tc.readCat, readMapped)
			}
			if !errors.Is(readMapped, tc.e) {
				t.Fatalf("read: errno %v wrap %s: expected errors.Is(mapped, %v), got %v", tc.e, w.name, tc.e, readMapped)
			}
			if !errors.Is(readMapped, orig) {
				t.Fatalf("read: errno %v wrap %s: expected errors.Is(mapped, orig), got %v", tc.e, w.name, readMapped)
			}

			// Write
			writeMapped := MapStoreError(orig, "write", true)
			if !errors.Is(writeMapped, tc.writeCat) {
				t.Fatalf("write: errno %v wrap %s: expected category %v, got %v", tc.e, w.name, tc.writeCat, writeMapped)
			}
			if !errors.Is(writeMapped, tc.e) {
				t.Fatalf("write: errno %v wrap %s: expected errors.Is(mapped, %v), got %v", tc.e, w.name, tc.e, writeMapped)
			}
			if !errors.Is(writeMapped, orig) {
				t.Fatalf("write: errno %v wrap %s: expected errors.Is(mapped, orig), got %v", tc.e, w.name, writeMapped)
			}
		}
	}

	// Opaque error fallback
	opaque := errors.New("opaque")
	rOpaque := MapStoreError(opaque, "read", false)
	if !errors.Is(rOpaque, ErrPermanent) || !errors.Is(rOpaque, opaque) {
		t.Fatalf("read opaque: expected ErrPermanent and opaque, got %v", rOpaque)
	}
	wOpaque := MapStoreError(opaque, "write", true)
	if !errors.Is(wOpaque, ErrUnknownOutcome) || !errors.Is(wOpaque, opaque) {
		t.Fatalf("write opaque: expected ErrUnknownOutcome and opaque, got %v", wOpaque)
	}
}
