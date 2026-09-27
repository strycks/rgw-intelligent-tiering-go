// Purpose: Store interfaces and error classifications for tiering agent RADOS access.
// Spec reference: PLAN_v1.md §4.1, §8.1.
// Key Invariant: Interfaces hide backend specifics; error classification distinguishes CAS conflicts from transient/permanent failures.
// Boundary: Data access contracts; implementations reside in fake_store.go and store_librados.go.

package store

import (
	"context"
	"errors"

	"github.com/strycks/rgw-tiering-agent/internal/radosop"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

var (
	ErrObjectNotFound  = radosop.ErrObjectNotFound
	ErrCASConflict     = radosop.ErrCASConflict
	ErrTransient       = radosop.ErrTransient
	ErrUnknownOutcome  = radosop.ErrUnknownOutcome
	ErrPermanent       = radosop.ErrPermanent
	ErrCounterInvalid  = errors.New("counter value invalid")
	ErrCounterOverflow = errors.New("counter total overflow")
	ErrModeCorrupt     = protocol.ErrModeCorrupt
)

type KV struct {
	Key string
	Val []byte
}

type StateStore interface {
	Read(ctx context.Context, oid, key string) ([]byte, error) // (nil, nil) = absent
	CAS(ctx context.Context, oid, key string, old, new []byte) error
}

type ScheduleStore interface {
	ListOIDs(ctx context.Context, fn func(oid string) error) error
	ReadPage(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, err error)
	Insert(ctx context.Context, oid, key string) error
	DeleteKey(ctx context.Context, oid, key string) error
	RemoveOID(ctx context.Context, oid string) error
	HasKey(ctx context.Context, oid, key string) (bool, error)
}

type CounterStore interface {
	Read(ctx context.Context, oid, key string) (value int64, present bool, err error)
	ListOIDs(ctx context.Context, fn func(oid string) error) error
	ReadPage(ctx context.Context, oid, startAfter string, max int) (kvs []KV, more bool, err error)
}

type ControlStore interface {
	Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error)
	ListStateOIDs(ctx context.Context, fn func(oid string) error) error
}

type ModeStore interface {
	ReadDaySeconds(ctx context.Context) (int64, error)
	WriteDaySeconds(ctx context.Context, ds int64) error
}
