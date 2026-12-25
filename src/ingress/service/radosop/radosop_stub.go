// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Stub implementation of compound RADOS write operations for non-librados builds.
// Spec reference: PLAN_v1.md section 8.2, section 18.1; docs/PLANS/gc/PLAN_v1.md section 5.
// Key Invariant: Allows packages importing radosop to build without cgo/librados.
// Boundary: Stub only; definitions match types without importing go-ceph/rados.

//go:build !librados

package radosop

type KV struct {
	Key string
	Val []byte
}

type CmpSet struct {
	CreateIdempotent bool
	CmpEq            []KV     // omap_cmp2(key, EQ, val); Val empty = key must be absent
	Set              []KV     // omap_set2
	Rm               []string // omap_rm_keys2
}
