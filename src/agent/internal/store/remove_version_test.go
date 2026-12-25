// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for classifyRemoveIfVersion covering U-SS-20.
// Spec reference: docs/PLANS/sched-scale/FIX_v1.md §3.3, §3.4.
// Key Invariant: Precise errno classification distinguishing ERANGE, EOVERFLOW with Stat, ENOENT, and backend errors.
// Boundary: In-memory store error classification tests; pure Go without librados.

package store

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
)

type mockErrorCodeError struct {
	code int
	msg  string
}

func (e *mockErrorCodeError) Error() string {
	return e.msg
}

func (e *mockErrorCodeError) ErrorCode() int {
	return e.code
}

// U-SS-20: classifyRemoveIfVersion: nil -> nil; ENOENT (both a wrapped syscall.ENOENT and an error with ErrorCode -2) -> nil, does not call stat;
// ERANGE -> ErrVersionMismatch, does not call stat; EOVERFLOW + stat nil -> ErrVersionMismatch;
// EOVERFLOW + stat ENOENT -> nil; EOVERFLOW + stat ETIMEDOUT -> ErrTransient error, not ErrVersionMismatch,
// errors.Is keeps ETIMEDOUT, contains "stat_schedule_oid"; EOVERFLOW + stat EACCES -> ErrPermanent;
// EIO -> ErrUnknownOutcome, contains "remove_schedule_oid"; stat is called exactly once per EOVERFLOW case
func TestU_SS_20(t *testing.T) {
	tests := []struct {
		name         string
		opErr        error
		statErr      error
		wantStat     int
		wantErrIs    []error
		wantNotErrIs []error
		wantSubstr   string
		wantNil      bool
	}{
		{
			name:     "nil op error",
			opErr:    nil,
			wantStat: 0,
			wantNil:  true,
		},
		{
			name:     "wrapped syscall.ENOENT",
			opErr:    fmt.Errorf("op: %w", syscall.ENOENT),
			wantStat: 0,
			wantNil:  true,
		},
		{
			name:     "error with ErrorCode -2",
			opErr:    &mockErrorCodeError{code: -2, msg: "mock not found"},
			wantStat: 0,
			wantNil:  true,
		},
		{
			name:      "wrapped syscall.ERANGE",
			opErr:     fmt.Errorf("op: %w", syscall.ERANGE),
			wantStat:  0,
			wantErrIs: []error{ErrVersionMismatch},
		},
		{
			name:      "EOVERFLOW with stat nil",
			opErr:     fmt.Errorf("op: %w", syscall.EOVERFLOW),
			statErr:   nil,
			wantStat:  1,
			wantErrIs: []error{ErrVersionMismatch},
		},
		{
			name:     "EOVERFLOW with stat ENOENT",
			opErr:    fmt.Errorf("op: %w", syscall.EOVERFLOW),
			statErr:  syscall.ENOENT,
			wantStat: 1,
			wantNil:  true,
		},
		{
			name:         "EOVERFLOW with stat ETIMEDOUT",
			opErr:        fmt.Errorf("op: %w", syscall.EOVERFLOW),
			statErr:      syscall.ETIMEDOUT,
			wantStat:     1,
			wantErrIs:    []error{ErrTransient, syscall.ETIMEDOUT},
			wantNotErrIs: []error{ErrVersionMismatch},
			wantSubstr:   "stat_schedule_oid",
		},
		{
			name:      "EOVERFLOW with stat EACCES",
			opErr:     fmt.Errorf("op: %w", syscall.EOVERFLOW),
			statErr:   syscall.EACCES,
			wantStat:  1,
			wantErrIs: []error{ErrPermanent},
		},
		{
			name:       "EIO mapped to ErrUnknownOutcome",
			opErr:      fmt.Errorf("op: %w", syscall.EIO),
			wantStat:   0,
			wantErrIs:  []error{ErrUnknownOutcome},
			wantSubstr: "remove_schedule_oid",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			statCalls := 0
			stat := func() error {
				statCalls++
				return tc.statErr
			}

			err := classifyRemoveIfVersion("test_oid", tc.opErr, stat)

			if statCalls != tc.wantStat {
				t.Errorf("stat called %d times, want %d", statCalls, tc.wantStat)
			}

			if tc.wantNil {
				if err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				return
			}

			if err == nil {
				t.Fatal("expected non-nil error, got nil")
			}

			for _, wantErr := range tc.wantErrIs {
				if !errors.Is(err, wantErr) {
					t.Errorf("expected errors.Is(err, %v), got %v", wantErr, err)
				}
			}

			for _, notWant := range tc.wantNotErrIs {
				if errors.Is(err, notWant) {
					t.Errorf("expected !errors.Is(err, %v), got %v", notWant, err)
				}
			}

			if tc.wantSubstr != "" && !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Errorf("expected error containing %q, got %q", tc.wantSubstr, err.Error())
			}
		})
	}
}
