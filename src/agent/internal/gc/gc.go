// Package gc implements garbage collection schedule due day calculations.
// Spec: docs/PLANS/gc/PLAN_v1.md §8.3.
// Key Invariant: spreadDays >= 1 and afterDays >= 1; uses FNV-1a 64-bit on inflightKey.
// Boundary: Pure calculation; does not perform RADOS I/O.

package gc

import (
	"errors"
	"hash/fnv"
	"math"
)

var ErrDayOverflow = errors.New("gc due day calculation integer overflow")

// Day calculates the GC due day for an object key using FNV-1a 64-bit on inflightKey.
// Invariant: spreadDays >= 1 and afterDays >= 1 (checked by config validation).
func Day(today int64, inflightKey []byte, afterDays, spreadDays int) (int64, error) {
	if spreadDays < 1 || afterDays < 1 {
		return 0, errors.New("invalid afterDays or spreadDays")
	}

	h := fnv.New64a()
	h.Write(inflightKey)
	offset := int64(h.Sum64() % uint64(spreadDays))

	delta := int64(afterDays) + offset
	if delta < 0 {
		return 0, ErrDayOverflow
	}

	if today > math.MaxInt64-delta {
		return 0, ErrDayOverflow
	}

	return today + delta, nil
}
