// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Pure errno mapping for radosop compound operations without librados cgo.
// Spec reference: docs/PLANS/agent/FIX_v1.md section 5.9(a), (b), PLAN_v1.md section 8.1; docs/PLANS/gc/PLAN_v1.md section 5; docs/PLANS/agent/FIX_v2.md §5.1.
// Key Invariant: Wraps category sentinel and underlying errno using fmt.Errorf with %w: %w.
// Boundary: Pure error mapping; no cgo or ceph dependencies.

package radosop

import (
	"errors"
	"fmt"
	"syscall"
)

// Errno extracts a positive errno from err. It accepts a syscall.Errno anywhere in the error chain, or any
// error in the chain that implements ErrorCode() int (go-ceph cephError; its code is negative). It walks
// multi-error chains (Unwrap() []error, e.g. go-ceph rados.OperationError) through errors.As.
// It returns (0, false) when no errno is found or the code is 0.
func Errno(err error) (syscall.Errno, bool) {
	if err == nil {
		return 0, false
	}
	var se syscall.Errno
	if errors.As(err, &se) && se != 0 {
		return se, true
	}
	var coded interface{ ErrorCode() int }
	if errors.As(err, &coded) {
		c := coded.ErrorCode()
		if c < 0 {
			c = -c
		}
		if c != 0 {
			return syscall.Errno(c), true
		}
	}
	return 0, false
}

// MapOperateError maps return value r or prval from radosop.Operate to category and wrapped error.
// hasCmp indicates whether omap_cmp2 was part of the compound operation.
func MapOperateError(op, oid string, r int, hasCmp bool) error {
	if r == 0 {
		return nil
	}
	errNo := syscall.Errno(-r)
	if errNo == syscall.ECANCELED {
		if hasCmp {
			return fmt.Errorf("%s %s: %w: %w", op, oid, ErrCASConflict, errNo)
		}
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrUnknownOutcome, errNo)
	}
	switch errNo {
	case syscall.ENOENT:
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrObjectNotFound, errNo)
	case syscall.EAGAIN, syscall.EBUSY, syscall.ENOMEM:
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrTransient, errNo)
	case syscall.ETIMEDOUT:
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrUnknownOutcome, errNo)
	case syscall.EACCES, syscall.EPERM, syscall.EINVAL, syscall.E2BIG, syscall.EOPNOTSUPP:
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrPermanent, errNo)
	default:
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrUnknownOutcome, errNo)
	}
}

// MapOperateErrno maps a syscall.Errno directly to category and wrapped error.
func MapOperateErrno(op, oid string, errNo syscall.Errno, hasCmp bool) error {
	return MapOperateError(op, oid, -int(errNo), hasCmp)
}
