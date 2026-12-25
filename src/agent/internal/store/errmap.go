// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Pure errno mapping for store read/write operations without librados cgo.
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.9(a), (b), PLAN_v1.md §8.1; docs/PLANS/agent/FIX_v2.md §5.1; docs/PLANS/sched-scale/FIX_v1.md §3.3.
// Key Invariant: Wraps category sentinel and underlying error using fmt.Errorf with %w: %w.
// Boundary: Pure error mapping; no cgo dependencies.

package store

import (
	"errors"
	"fmt"
	"syscall"

	"github.com/strycks/rgw-tiering-ingress/radosop"
)

// MapReadError maps read error for op on oid.
func MapReadError(op, oid string, err error) error {
	if err == nil {
		return nil
	}
	e, ok := radosop.Errno(err)
	if !ok {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrPermanent, err)
	}

	var category error
	switch e {
	case syscall.ENOENT:
		category = ErrObjectNotFound
	case syscall.EAGAIN, syscall.EBUSY, syscall.ENOMEM, syscall.ETIMEDOUT:
		category = ErrTransient
	case syscall.EPERM, syscall.EACCES, syscall.EINVAL, syscall.E2BIG, syscall.EOPNOTSUPP:
		category = ErrPermanent
	default:
		category = ErrPermanent
	}

	if errors.Is(err, e) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, category, err)
	}
	return fmt.Errorf("%s %s: %w: %w: %w", op, oid, category, err, e)
}

// MapWriteError maps write error for op without compare on oid.
// Note: Write without compare maps ECANCELED to ErrUnknownOutcome per FIX_v1 §5.9(b).
func MapWriteError(op, oid string, err error) error {
	if err == nil {
		return nil
	}
	e, ok := radosop.Errno(err)
	if !ok {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrUnknownOutcome, err)
	}

	var category error
	switch e {
	case syscall.ENOENT:
		category = ErrObjectNotFound
	case syscall.EAGAIN, syscall.EBUSY, syscall.ENOMEM:
		category = ErrTransient
	case syscall.ETIMEDOUT:
		category = ErrUnknownOutcome
	case syscall.EPERM, syscall.EACCES, syscall.EINVAL, syscall.E2BIG, syscall.EOPNOTSUPP:
		category = ErrPermanent
	case syscall.ECANCELED:
		category = ErrUnknownOutcome
	default:
		category = ErrUnknownOutcome
	}

	if errors.Is(err, e) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, category, err)
	}
	return fmt.Errorf("%s %s: %w: %w: %w", op, oid, category, err, e)
}

// classifyRemoveIfVersion maps the result of an assert_version+remove write op on a schedule OID
// (docs/PLANS/sched-scale/FIX_v1.md §3.3). ENOENT -> nil; ERANGE -> ErrVersionMismatch. EOVERFLOW is also
// returned for an absent object (user_version 0), so stat decides: stat ok -> ErrVersionMismatch,
// stat ENOENT -> nil, any other stat error -> MapReadError("stat_schedule_oid", ...). Other op errors ->
// MapWriteError("remove_schedule_oid", ...). stat is called only for EOVERFLOW.
func classifyRemoveIfVersion(oid string, opErr error, stat func() error) error {
	if opErr == nil {
		return nil
	}
	if hasErrno(opErr, syscall.ENOENT) {
		return nil
	}
	if hasErrno(opErr, syscall.ERANGE) {
		return ErrVersionMismatch
	}
	if hasErrno(opErr, syscall.EOVERFLOW) {
		statErr := stat()
		if statErr == nil {
			return ErrVersionMismatch
		}
		if hasErrno(statErr, syscall.ENOENT) {
			return nil
		}
		return MapReadError("stat_schedule_oid", oid, statErr)
	}
	return MapWriteError("remove_schedule_oid", oid, opErr)
}

func hasErrno(err error, want syscall.Errno) bool {
	if e, ok := radosop.Errno(err); ok && e == want {
		return true
	}
	return errors.Is(err, want)
}

// Suppress unused warning in non-cgo builds where store_librados.go is excluded.
var _ = classifyRemoveIfVersion
