// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for store and radosop error mapping (U-ERR-01, U-ERR-02).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.9(a), (b), section 6.4 (U-ERR-01), PLAN_v1.md section 8.1; docs/PLANS/agent/FIX_v2.md §5.1.4.
// Key Invariant: errors.Is must return true for both category sentinel and underlying errno.
// Boundary: In-memory error mapping tests without Ceph.

package store

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/strycks/rgw-tiering-ingress/radosop"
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

func TestU_ERR_01(t *testing.T) {
	// 1. Read mappings
	readCases := []struct {
		errNo        syscall.Errno
		wantCategory error
	}{
		{syscall.ENOENT, ErrObjectNotFound},
		{syscall.EAGAIN, ErrTransient},
		{syscall.EBUSY, ErrTransient},
		{syscall.ENOMEM, ErrTransient},
		{syscall.ETIMEDOUT, ErrTransient}, // read timeout is transient
		{syscall.EACCES, ErrPermanent},
		{syscall.EPERM, ErrPermanent},
		{syscall.EINVAL, ErrPermanent},
		{syscall.E2BIG, ErrPermanent},
		{syscall.EOPNOTSUPP, ErrPermanent},
		{syscall.Errno(999), ErrPermanent}, // unknown errno for read is permanent
	}

	for _, tc := range readCases {
		// Test syscall.Errno
		err := MapReadError("read", "oid1", tc.errNo)
		if !errors.Is(err, tc.wantCategory) {
			t.Fatalf("MapReadError for %v: expected category %v, got: %v", tc.errNo, tc.wantCategory, err)
		}
		if !errors.Is(err, tc.errNo) {
			t.Fatalf("MapReadError for %v: expected errors.Is(err, %v) to be true, got: %v", tc.errNo, tc.errNo, err)
		}

		// Test goCephLikeError
		cephErr := goCephLikeError{goCephLikeErrno(-int(tc.errNo))}
		errCeph := MapReadError("read", "oid1", cephErr)
		if !errors.Is(errCeph, tc.wantCategory) {
			t.Fatalf("MapReadError for ceph %v: expected category %v, got: %v", tc.errNo, tc.wantCategory, errCeph)
		}
		if !errors.Is(errCeph, tc.errNo) {
			t.Fatalf("MapReadError for ceph %v: expected errors.Is(err, %v) to be true, got: %v", tc.errNo, tc.errNo, errCeph)
		}
		if !errors.Is(errCeph, cephErr) {
			t.Fatalf("MapReadError for ceph %v: expected errors.Is(err, cephErr) to be true, got: %v", tc.errNo, errCeph)
		}
	}

	// 2. Write mappings (without compare: Insert, DeleteKey, RemoveOID, WriteDaySeconds)
	writeCases := []struct {
		errNo        syscall.Errno
		wantCategory error
	}{
		{syscall.ENOENT, ErrObjectNotFound},
		{syscall.EAGAIN, ErrTransient},
		{syscall.EBUSY, ErrTransient},
		{syscall.ENOMEM, ErrTransient},
		{syscall.ETIMEDOUT, ErrUnknownOutcome}, // write timeout is unknown outcome
		{syscall.EACCES, ErrPermanent},
		{syscall.EPERM, ErrPermanent},
		{syscall.EINVAL, ErrPermanent},
		{syscall.E2BIG, ErrPermanent},
		{syscall.EOPNOTSUPP, ErrPermanent},
		{syscall.ECANCELED, ErrUnknownOutcome}, // write without compare maps ECANCELED to unknown outcome per section 5.9(b)
		{syscall.Errno(999), ErrUnknownOutcome}, // unknown errno for write is unknown outcome
	}

	for _, tc := range writeCases {
		// Test syscall.Errno
		err := MapWriteError("write", "oid1", tc.errNo)
		if !errors.Is(err, tc.wantCategory) {
			t.Fatalf("MapWriteError for %v: expected category %v, got: %v", tc.errNo, tc.wantCategory, err)
		}
		if !errors.Is(err, tc.errNo) {
			t.Fatalf("MapWriteError for %v: expected errors.Is(err, %v) to be true, got: %v", tc.errNo, tc.errNo, err)
		}

		// Test goCephLikeError
		cephErr := goCephLikeError{goCephLikeErrno(-int(tc.errNo))}
		errCeph := MapWriteError("write", "oid1", cephErr)
		if !errors.Is(errCeph, tc.wantCategory) {
			t.Fatalf("MapWriteError for ceph %v: expected category %v, got: %v", tc.errNo, tc.wantCategory, errCeph)
		}
		if !errors.Is(errCeph, tc.errNo) {
			t.Fatalf("MapWriteError for ceph %v: expected errors.Is(err, %v) to be true, got: %v", tc.errNo, tc.errNo, errCeph)
		}
		if !errors.Is(errCeph, cephErr) {
			t.Fatalf("MapWriteError for ceph %v: expected errors.Is(err, cephErr) to be true, got: %v", tc.errNo, errCeph)
		}
	}

	// 3. radosop.MapOperateError with compare (hasCmp = true)
	cmpCases := []struct {
		errNo        syscall.Errno
		wantCategory error
	}{
		{syscall.ECANCELED, radosop.ErrCASConflict}, // hasCmp=true maps ECANCELED to ErrCASConflict
		{syscall.ENOENT, radosop.ErrObjectNotFound},
		{syscall.EAGAIN, radosop.ErrTransient},
		{syscall.ETIMEDOUT, radosop.ErrUnknownOutcome},
		{syscall.EACCES, radosop.ErrPermanent},
		{syscall.Errno(999), radosop.ErrUnknownOutcome},
	}

	for _, tc := range cmpCases {
		err := radosop.MapOperateErrno("operate", "oid1", tc.errNo, true)
		if !errors.Is(err, tc.wantCategory) {
			t.Fatalf("radosop.MapOperateErrno(hasCmp=true) for %v: expected %v, got: %v", tc.errNo, tc.wantCategory, err)
		}
		if !errors.Is(err, tc.errNo) {
			t.Fatalf("radosop.MapOperateErrno(hasCmp=true) for %v: expected errors.Is true for %v, got: %v", tc.errNo, tc.errNo, err)
		}
	}

	// 4. radosop.MapOperateError without compare (hasCmp = false)
	errNoCmp := radosop.MapOperateErrno("operate", "oid1", syscall.ECANCELED, false)
	if !errors.Is(errNoCmp, radosop.ErrUnknownOutcome) {
		t.Fatalf("radosop.MapOperateErrno(hasCmp=false) for ECANCELED: expected ErrUnknownOutcome, got: %v", errNoCmp)
	}
	if !errors.Is(errNoCmp, syscall.ECANCELED) {
		t.Fatalf("expected errors.Is true for ECANCELED, got: %v", errNoCmp)
	}
}

func TestU_ERR_02(t *testing.T) {
	errnos := []struct {
		e        syscall.Errno
		readCat  error
		writeCat error
	}{
		{syscall.ENOENT, ErrObjectNotFound, ErrObjectNotFound},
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
			name    string
			makeErr func() error
		}{
			{"bare", func() error { return goCephLikeError{goCephLikeErrno(-int(tc.e))} }},
			{"wrapped", func() error { return fmt.Errorf("ctx: %w", goCephLikeError{goCephLikeErrno(-int(tc.e))}) }},
			{"opLike", func() error { return opLikeError{[]error{goCephLikeError{goCephLikeErrno(-int(tc.e))}}} }},
		}

		for _, w := range wraps {
			orig := w.makeErr()

			// Read mapping
			readMapped := MapReadError("read", "oid1", orig)
			if !errors.Is(readMapped, tc.readCat) {
				t.Fatalf("read: errno %v wrap %s: expected category %v, got %v", tc.e, w.name, tc.readCat, readMapped)
			}
			if !errors.Is(readMapped, tc.e) {
				t.Fatalf("read: errno %v wrap %s: expected errors.Is(mapped, %v), got %v", tc.e, w.name, tc.e, readMapped)
			}
			if !errors.Is(readMapped, orig) {
				t.Fatalf("read: errno %v wrap %s: expected errors.Is(mapped, orig), got %v", tc.e, w.name, readMapped)
			}

			// Write mapping
			writeMapped := MapWriteError("write", "oid1", orig)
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
	rOpaque := MapReadError("read", "oid1", opaque)
	if !errors.Is(rOpaque, ErrPermanent) || !errors.Is(rOpaque, opaque) {
		t.Fatalf("read opaque: expected ErrPermanent and opaque, got %v", rOpaque)
	}
	wOpaque := MapWriteError("write", "oid1", opaque)
	if !errors.Is(wOpaque, ErrUnknownOutcome) || !errors.Is(wOpaque, opaque) {
		t.Fatalf("write opaque: expected ErrUnknownOutcome and opaque, got %v", wOpaque)
	}
}
