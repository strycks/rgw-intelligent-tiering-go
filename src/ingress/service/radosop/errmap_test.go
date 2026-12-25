// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for radosop.Errno extracting positive syscall.Errno from various error shapes (U-RADOS-ERRNO-01).
// Spec reference: docs/PLANS/agent/FIX_v2.md §5.1.4.
// Key Invariant: Extracts positive errno from syscall.Errno, negative ErrorCode(), wrapped and multi-error chains.
// Boundary: In-memory error checking without librados dependencies.

package radosop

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

func TestU_RADOS_ERRNO_01(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantNum  syscall.Errno
		wantBool bool
	}{
		{"nil", nil, 0, false},
		{"opaque error", errors.New("x"), 0, false},
		{"direct syscall.EACCES", syscall.EACCES, syscall.EACCES, true},
		{"wrapped syscall.EAGAIN", fmt.Errorf("w: %w", syscall.EAGAIN), syscall.EAGAIN, true},
		{"goCephLikeError -11 (EAGAIN)", goCephLikeError{-11}, syscall.EAGAIN, true},
		{"wrapped goCephLikeError -110 (ETIMEDOUT)", fmt.Errorf("w: %w", goCephLikeError{-110}), syscall.ETIMEDOUT, true},
		{"opLikeError multi-unwrap -13 (EACCES)", opLikeError{[]error{goCephLikeError{-13}}}, syscall.EACCES, true},
		{"goCephLikeError 0", goCephLikeError{0}, 0, false},
		{"goCephLikeError positive 13 (EACCES)", goCephLikeError{13}, syscall.EACCES, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotNum, gotBool := Errno(tc.err)
			if gotNum != tc.wantNum || gotBool != tc.wantBool {
				t.Fatalf("Errno(%v) = (%v, %v), want (%v, %v)", tc.err, gotNum, gotBool, tc.wantNum, tc.wantBool)
			}
		})
	}
}
