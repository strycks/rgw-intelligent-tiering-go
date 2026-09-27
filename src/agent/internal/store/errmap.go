// Purpose: Pure errno mapping for store read/write operations without librados cgo.
// Spec reference: docs/PLANS/agent/FIX_v1.md §5.9(a), (b), PLAN_v1.md §8.1.
// Key Invariant: Wraps category sentinel and underlying error using fmt.Errorf with %w: %w.
// Boundary: Pure error mapping; no cgo dependencies.

package store

import (
	"errors"
	"fmt"
	"syscall"
)

// MapReadError maps read error for op on oid.
func MapReadError(op, oid string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.ENOENT) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrObjectNotFound, err)
	}
	if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.ENOMEM) || errors.Is(err, syscall.ETIMEDOUT) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrTransient, err)
	}
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.E2BIG) || errors.Is(err, syscall.EOPNOTSUPP) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrPermanent, err)
	}
	return fmt.Errorf("%s %s: %w: %w", op, oid, ErrPermanent, err)
}

// MapWriteError maps write error for op without compare on oid.
// Note: Write without compare maps ECANCELED to ErrUnknownOutcome per FIX_v1 §5.9(b).
func MapWriteError(op, oid string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.ENOENT) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrObjectNotFound, err)
	}
	if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.ENOMEM) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrTransient, err)
	}
	if errors.Is(err, syscall.ETIMEDOUT) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrUnknownOutcome, err)
	}
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.E2BIG) || errors.Is(err, syscall.EOPNOTSUPP) {
		return fmt.Errorf("%s %s: %w: %w", op, oid, ErrPermanent, err)
	}
	return fmt.Errorf("%s %s: %w: %w", op, oid, ErrUnknownOutcome, err)
}
