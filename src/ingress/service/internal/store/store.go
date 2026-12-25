// SPDX-License-Identifier: LGPL-2.1-or-later

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/strycks/rgw-tiering-ingress/internal/retry"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// ============================================================================
// Standard Store Error Definitions (Section 25.3)
// ============================================================================

var (
	ErrObjectNotFound      = errors.New("rados object not found (ENOENT)")
	ErrAlreadyExists       = errors.New("rados object already exists (EEXIST)")
	ErrTransient           = errors.New("transient store error (EAGAIN/EBUSY/timeout)")
	ErrPermanent           = protocol.ErrPermanent
	ErrUnknownOutcome      = errors.New("unknown outcome store error (write timeout/unproven commit)")
	ErrInvalidCounter      = protocol.ErrInvalidCounter
	ErrControlCorrupt      = protocol.ErrControlCorrupt
	ErrControlResharding   = errors.New("bucket is currently resharding (writes blocked)")
	ErrControlDeleted      = errors.New("bucket control is DELETED or PURGED (bucket removed)")
	ErrControlNameConflict = errors.New("bucket name mismatch with cached control record")
	ErrBudgetExhausted     = retry.ErrBudgetExhausted
	ErrCASConflict         = errors.New("counter compare-and-swap conflict (ECANCELED)")
)

// IsPermanent returns true if err indicates a permanent non-retryable store or control error (sections 25.3, 28.3).
func IsPermanent(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrPermanent) || errors.Is(err, ErrControlCorrupt)
}

// OpError decorates an error with the execution phase for contextual diagnostics and transition logging (section 29.7).
type OpError struct {
	Phase string
	Err   error
}

func (e *OpError) Error() string {
	return fmt.Sprintf("phase=%s: %v", e.Phase, e.Err)
}

func (e *OpError) Unwrap() error {
	return e.Err
}

// WithPhase annotates err with the execution phase if err != nil.
func WithPhase(phase string, err error) error {
	if err == nil {
		return nil
	}
	var existing *OpError
	if errors.As(err, &existing) {
		return err // Keep innermost phase
	}
	return &OpError{Phase: phase, Err: err}
}

// ExtractPhase extracts the execution phase from an annotated error, or returns default "flush".
func ExtractPhase(err error) string {
	var opErr *OpError
	if errors.As(err, &opErr) {
		return opErr.Phase
	}
	return "flush"
}

// ============================================================================
// Counter Value and Canonical Parsers (Section 25.2, 25.7)
// ============================================================================

type CounterStatus int

const (
	CounterAbsent  CounterStatus = iota // Key not found in OMAP; defaults to baseline 0
	CounterValid                        // Canonical ASCII decimal in [0, math.MaxInt64]
	CounterInvalid                      // Present in OMAP but malformed (leading zeros, sign, whitespace, overflow)
)

type CounterValue struct {
	Status CounterStatus
	Value  int64
	Raw    string
}

// Re-exports from protocol package
type BucketControl = protocol.BucketControl

const MaxShardCount = protocol.MaxShardCount

var (
	ParseCanonicalInt64  = protocol.ParseCanonicalInt64
	ParseCanonicalUint64 = protocol.ParseCanonicalUint64
)

// ============================================================================
// Store Interface
// ============================================================================

type Store interface {
	// ReadBucketControl reads the 5 bucket control fields from state pool for OID T.B (or .B when tenant is empty).
	// Returns ErrObjectNotFound if the object does not exist (ENOENT).
	ReadBucketControl(ctx context.Context, bucket protocol.BucketID) (*BucketControl, error)

	// CreateBucketControlExclusive executes an atomic compound operation on the state pool:
	// CREATE_EXCLUSIVE + OMAP SET (all 5 bootstrap fields).
	// Returns ErrAlreadyExists if the object already exists (EEXIST). Must never overwrite an existing record.
	CreateBucketControlExclusive(ctx context.Context, bucket protocol.BucketID, ctrl BucketControl) error

	// RepairBucketName updates ONLY the bucket_name field in state pool (section 25.4).
	// Must execute an atomic compound assert-exists + omap_set2.
	// Returns ErrObjectNotFound if the object does not exist.
	RepairBucketName(ctx context.Context, bucket protocol.BucketID, newName string) error

	// ReadCounters reads cumulative counter totals for requested keys from counter_oid in the cnt pool.
	// If the object does not exist (ENOENT) or a key is absent, the value defaults to CounterAbsent (baseline 0).
	// If the value is malformed or exceeds math.MaxInt64, returns CounterInvalid.
	ReadCounters(ctx context.Context, oid string, keys []string) (map[string]CounterValue, error)

	// CASCounters executes ONE compound write op on counter oid in the cnt pool:
	//   CREATE_IDEMPOTENT
	//   for each key k (sorted ascending): omap_cmp2(k, EQ, expect[k])   // empty expect = key must be absent
	//   omap_set2(k -> canonical decimal of totals[k]) for all keys
	// keys(expect) must equal keys(totals) and be non-empty, else a programming error is returned
	// (wrap ErrPermanent). Returns ErrCASConflict when any comparison fails; nothing is applied then.
	CASCounters(ctx context.Context, oid string, expect map[string][]byte, totals map[string]int64) error

	// UpsertSchedule writes key markers with ASCII byte "1" into schedule_oid in the schedule pool.
	UpsertSchedule(ctx context.Context, oid string, keys []string) error

	// Close cleans up librados cluster connections and releases all ioctx handles.
	Close() error
}

// ============================================================================
// Worker Context Helpers (Section 25.5)
// ============================================================================

type workerIDContextKey struct{}

// WithWorkerID attaches the worker index to context for dedicated ioctx selection
func WithWorkerID(ctx context.Context, id int) context.Context {
	return context.WithValue(ctx, workerIDContextKey{}, id)
}

// WorkerIDFromContext extracts worker index from context
func WorkerIDFromContext(ctx context.Context) (int, bool) {
	id, ok := ctx.Value(workerIDContextKey{}).(int)
	return id, ok
}
