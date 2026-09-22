package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/strycks/rgw-tiering-ingress/internal/protocol"
	"github.com/strycks/rgw-tiering-ingress/internal/retry"
)

// ============================================================================
// Standard Store Error Definitions (Section 25.3)
// ============================================================================

var (
	ErrObjectNotFound      = errors.New("rados object not found (ENOENT)")
	ErrAlreadyExists       = errors.New("rados object already exists (EEXIST)")
	ErrTransient           = errors.New("transient store error (EAGAIN/EBUSY/timeout)")
	ErrPermanent           = errors.New("permanent store error (EACCES/EPERM/EINVAL/E2BIG)")
	ErrUnknownOutcome      = errors.New("unknown outcome store error (write timeout/unproven commit)")
	ErrInvalidCounter      = errors.New("invalid or corrupt counter value")
	ErrControlCorrupt      = fmt.Errorf("%w: bucket control object is corrupt or missing required keys", ErrPermanent)
	ErrControlResharding   = errors.New("bucket is currently resharding (writes blocked)")
	ErrControlNameConflict = errors.New("bucket name mismatch with cached control record")
	ErrBudgetExhausted     = retry.ErrBudgetExhausted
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

// ParseCanonicalInt64 parses an ASCII decimal string strictly:
// - Non-empty
// - Digits '0'-'9' only (no signs '+', '-', no whitespace, no trailing bytes, no NUL)
// - No leading zeros unless the string is exactly "0"
// - Fits within [0, math.MaxInt64]
func ParseCanonicalInt64(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("%w: empty counter string", ErrInvalidCounter)
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, fmt.Errorf("%w: leading zero in counter string %q", ErrInvalidCounter, s)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: non-digit character in counter string %q", ErrInvalidCounter, s)
		}
	}
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil || val < 0 {
		return 0, fmt.Errorf("%w: numeric overflow in counter string %q", ErrInvalidCounter, s)
	}
	return val, nil
}

// ParseCanonicalUint64 parses an ASCII decimal string strictly for uint64 values:
// - Non-empty
// - Digits '0'-'9' only
// - No leading zeros unless the string is exactly "0"
// - Fits within [min, max]
func ParseCanonicalUint64(s string, min, max uint64) (uint64, error) {
	if s == "" {
		return 0, fmt.Errorf("%w: empty numeric string", ErrControlCorrupt)
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, fmt.Errorf("%w: leading zero in numeric string %q", ErrControlCorrupt, s)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("%w: non-digit character in numeric string %q", ErrControlCorrupt, s)
		}
	}
	val, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: numeric parse error %q: %v", ErrControlCorrupt, s, err)
	}
	if val < min || val > max {
		return 0, fmt.Errorf("%w: value %d out of bounds [%d, %d]", ErrControlCorrupt, val, min, max)
	}
	return val, nil
}

// MaxShardCount is 2^32 (section 25.7)
const MaxShardCount uint64 = 1 << 32

// ============================================================================
// Bucket Control Data Structure (Section 9.1)
// ============================================================================

// BucketControl represents the 5 textual OMAP fields stored in state pool at OID T.B
type BucketControl struct {
	BucketName      string `json:"bucket_name"`
	ShardVersion    uint64 `json:"shard_version"`
	NumShards       uint64 `json:"num_shards"`
	ReshardStatus   string `json:"reshard_status"` // "ACTIVE" or "RESHARDING"
	TargetNumShards uint64 `json:"target_num_shards"`
}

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

	// SetCounters writes absolute cumulative totals into counter_oid in the cnt pool.
	// Uses CREATE_IDEMPOTENT + OMAP SET2.
	SetCounters(ctx context.Context, oid string, totals map[string]int64) error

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
