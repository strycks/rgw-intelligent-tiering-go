// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Pure error mapping for ingress librados store operations without cgo.
// Spec reference: docs/PLANS/agent/FIX_v2.md §5.1.3; PLAN_v3.md §25.3, §29.5.
// Key Invariant: Preserves category, op, original error, and extracted syscall.Errno in error chain.
// Boundary: Pure classification; no librados cgo dependencies.

package store

import (
	"errors"
	"fmt"
	"syscall"

	"github.com/strycks/rgw-tiering-ingress/radosop"
)

// MapStoreError classifies a librados error for op (README §29.5). isWrite selects the write table.
func MapStoreError(err error, op string, isWrite bool) error {
	if err == nil {
		return nil
	}

	e, ok := radosop.Errno(err)
	if !ok {
		if isWrite {
			return fmt.Errorf("%w: %s: %w", ErrUnknownOutcome, op, err)
		}
		return fmt.Errorf("%w: %s: %w", ErrPermanent, op, err)
	}

	var category error
	switch e {
	case syscall.ENOENT:
		category = ErrObjectNotFound
	case syscall.EEXIST:
		category = ErrAlreadyExists
	case syscall.EAGAIN, syscall.EBUSY, syscall.ENOMEM:
		category = ErrTransient
	case syscall.ETIMEDOUT:
		if isWrite {
			category = ErrUnknownOutcome
		} else {
			category = ErrTransient
		}
	case syscall.EPERM, syscall.EACCES, syscall.EINVAL, syscall.E2BIG, syscall.EOPNOTSUPP:
		category = ErrPermanent
	default:
		if isWrite {
			category = ErrUnknownOutcome
		} else {
			category = ErrPermanent
		}
	}

	if errors.Is(err, e) {
		return fmt.Errorf("%w: %s: %w", category, op, err)
	}
	return fmt.Errorf("%w: %s: %w: %w", category, op, err, e)
}
