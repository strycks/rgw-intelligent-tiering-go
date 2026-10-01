// Purpose: Pure errno mapping for store read/write operations without librados cgo.
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.9(a), (b), PLAN_v1.md §8.1; docs/PLANS/agent/FIX_v2.md §5.1.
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
