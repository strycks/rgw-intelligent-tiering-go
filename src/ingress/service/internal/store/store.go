package store

import (
	"context"
	"errors"
)

var (
	ErrObjectNotFound = errors.New("rados object not found (ENOENT)")
	ErrRetryable      = errors.New("retryable store error")
	ErrPermanent      = errors.New("permanent store error")
	ErrUnknownOutcome = errors.New("unknown outcome store error")
	ErrInvalidValue   = errors.New("invalid or corrupt counter value")
)

type Store interface {
	// ReadCounters reads existing counter totals for the given keys from counter_oid.
	// If an object does not exist (ENOENT) or a key is absent, the key should map to 0.
	ReadCounters(ctx context.Context, oid string, keys []string) (map[string]int64, error)

	// SetCounters sets immutable absolute totals for the given keys into counter_oid.
	SetCounters(ctx context.Context, oid string, totals map[string]int64) error

	// UpsertSchedule adds keys into schedule_oid with ASCII "1" marker.
	UpsertSchedule(ctx context.Context, oid string, keys []string) error

	// Close cleans up cluster connections and ioctx handles.
	Close() error
}
