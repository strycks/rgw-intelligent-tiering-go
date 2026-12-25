// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Garbage collection due-day calculation for tombstones.
// Spec reference: docs/PLANS/gc/PLAN_v1.md section 8.3.
// Key Invariant: spreadDays >= 1 and afterDays >= 1; uses FNV-1a 64-bit on inflightKey.
// Boundary: Pure calculation; does not perform RADOS I/O.

package gc

import (
	"errors"
	"hash/fnv"

	"github.com/strycks/rgw-tiering-agent/internal/policy"
)

// Day calculates the GC due day for an object key using FNV-1a 64-bit on inflightKey.
// Invariant: spreadDays >= 1 and afterDays >= 1 (checked by config validation).
func Day(today int64, inflightKey string, afterDays, spreadDays int64) (int64, error) {
	if spreadDays < 1 || afterDays < 1 {
		return 0, errors.New("invalid afterDays or spreadDays")
	}

	h := fnv.New64a()
	h.Write([]byte(inflightKey))
	offset := int64(h.Sum64() % uint64(spreadDays))

	d1, err := policy.AddDays(today, afterDays)
	if err != nil {
		return 0, err
	}
	return policy.AddDays(d1, offset)
}
