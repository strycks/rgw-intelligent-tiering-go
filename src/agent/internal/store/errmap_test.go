// Purpose: Unit tests for store and radosop error mapping (U-ERR-01).
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.9(a), (b), section 6.4 (U-ERR-01), PLAN_v1.md section 8.1.
// Key Invariant: errors.Is must return true for both category sentinel and underlying errno.
// Boundary: In-memory error mapping tests without Ceph.

package store

import (
	"errors"
	"syscall"
	"testing"

	"github.com/strycks/rgw-tiering-ingress/radosop"
)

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
		err := MapReadError("read", "oid1", tc.errNo)
		if !errors.Is(err, tc.wantCategory) {
			t.Fatalf("MapReadError for %v: expected category %v, got: %v", tc.errNo, tc.wantCategory, err)
		}
		if !errors.Is(err, tc.errNo) {
			t.Fatalf("MapReadError for %v: expected errors.Is(err, %v) to be true, got: %v", tc.errNo, tc.errNo, err)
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
		err := MapWriteError("write", "oid1", tc.errNo)
		if !errors.Is(err, tc.wantCategory) {
			t.Fatalf("MapWriteError for %v: expected category %v, got: %v", tc.errNo, tc.wantCategory, err)
		}
		if !errors.Is(err, tc.errNo) {
			t.Fatalf("MapWriteError for %v: expected errors.Is(err, %v) to be true, got: %v", tc.errNo, tc.errNo, err)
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
