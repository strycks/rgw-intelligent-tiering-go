// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Store interfaces and error classifications for tiering agent RADOS access.
// Spec reference: PLAN_v1.md section 4.1, section 8.1; docs/PLANS/agent/FIX_v3.md §5.5; docs/PLANS/sched-recon/PLAN_v1.md §6.1; docs/PLANS/sched-scale/PLAN_v1.md §4.1.
// Key Invariant: Interfaces hide backend specifics; error classification distinguishes CAS conflicts from transient/permanent failures.
// Boundary: Data access contracts; implementations reside in fake_store.go and store_librados.go.

package store

import (
	"context"
	"errors"

	"github.com/strycks/rgw-tiering-ingress/protocol"
	"github.com/strycks/rgw-tiering-ingress/radosop"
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
	ErrVersionMismatch = errors.New("object version mismatch")
)

type KV struct {
	Key string
	Val []byte
}

type StateStore interface {
	Read(ctx context.Context, oid, key string) ([]byte, error) // (nil, nil) = absent
	// ReadPage returns up to max key/value pairs of oid with key > startAfter, in key order;
	// absent object -> (nil, false, nil). Values are returned as stored (not decoded).
	ReadPage(ctx context.Context, oid, startAfter string, max int) (kvs []KV, more bool, err error)
	CAS(ctx context.Context, oid, key string, old, new []byte) error
	// CASDelete: omap_cmp2(key, EQ, old) + omap_rm_keys2(key); old must be non-empty.
	// ErrCASConflict on mismatch, ErrObjectNotFound when the object is absent.
	CASDelete(ctx context.Context, oid, key string, old []byte) error
	// RemoveOID removes the whole state object; absent -> nil.
	RemoveOID(ctx context.Context, oid string) error
	// ListOIDs lists every object of the state pool in the effective namespace (FIX_v3 §5.5).
	ListOIDs(ctx context.Context, fn func(oid string) error) error
}

type ScheduleStore interface {
	ListOIDs(ctx context.Context, fn func(oid string) error) error
	ReadPage(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, err error)
	Insert(ctx context.Context, oid, key string) error
	DeleteKey(ctx context.Context, oid, key string) error
	RemoveOID(ctx context.Context, oid string) error
	HasKey(ctx context.Context, oid, key string) (bool, error)

	// ReadPageVersioned is ReadPage plus the object version observed by the same read op.
	// Absent object -> (nil, false, 0, nil). The version is only valid when the caller is the
	// only goroutine using this store instance (SSI5).
	ReadPageVersioned(ctx context.Context, oid, startAfter string, max int) (keys []string, more bool, ver uint64, err error)

	// RemoveOIDIfVersion removes oid only if its object version still equals ver
	// (assert_version + remove in one write op). Absent -> nil. Version differs -> ErrVersionMismatch.
	RemoveOIDIfVersion(ctx context.Context, oid string, ver uint64) error
}

type CounterStore interface {
	Read(ctx context.Context, oid, key string) (value int64, present bool, err error)
	// ReadRaw returns the stored bytes without parsing; (nil,false,nil) when absent.
	ReadRaw(ctx context.Context, oid, key string) ([]byte, bool, error)
	ListOIDs(ctx context.Context, fn func(oid string) error) error
	ReadPage(ctx context.Context, oid, startAfter string, max int) (kvs []KV, more bool, err error)
	// CmpDelete: omap_cmp2(key, EQ, expected) + omap_rm_keys2(key), no create.
	// ErrCASConflict on mismatch (including key absent while object exists), ErrObjectNotFound when object absent.
	CmpDelete(ctx context.Context, oid, key string, expected []byte) error
	RemoveOID(ctx context.Context, oid string) error // absent -> nil
}

type ControlStore interface {
	Read(ctx context.Context, tenant, bucketInstance string) (*protocol.BucketControl, error)
	// ListOIDs lists every object of the control pool in the effective namespace; every object is a
	// Bucket Control T.B (FIX_v3 §5.1).
	ListOIDs(ctx context.Context, fn func(oid string) error) error
	// MarkDeleted: on ControlOID, omap_cmp2("reshard_status", EQ, "ACTIVE")
	//   + omap_set2({"reshard_status":"DELETED","deleted_day":canonical(day)}); no create.
	MarkDeleted(ctx context.Context, tenant, bucketInstance string, day int64) error
	// MarkPurged: omap_cmp2("reshard_status", EQ, "DELETED") + omap_set2({"reshard_status":"PURGED"}); no create.
	MarkPurged(ctx context.Context, tenant, bucketInstance string) error
}

type ModeStore interface {
	ReadDaySeconds(ctx context.Context) (int64, error)
	WriteDaySeconds(ctx context.Context, ds int64) error
}
