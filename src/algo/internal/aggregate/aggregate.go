// SPDX-License-Identifier: LGPL-2.1-or-later

// Package aggregate processes daily count traces into object profiles.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6.5, docs/PLANS/algo/FIX_v1.md §5.4, docs/PLANS/algo/FIX_v2.md §5.2
// Key Invariant: L2 (FIX_v2 §2): every object is created by a PUT on day 0 and lives in [0, n).
// Boundary: Transforms daily count matrix into structured dataset for simulator layers.

package aggregate

import (
	"fmt"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// DayCount represents counted access events for a single day.
type DayCount struct {
	Day   int64
	Count uint32
}

// Object holds the aggregated daily profile for an individual object.
type Object struct {
	ID        string
	Index     int32
	Class     string
	CreateDay int64
	EndDay    int64 // exclusive; EndDay = meta.NDays
	Size      int64 // fixed size for this category per FIX_v2 §5.2
	Accesses  []DayCount
}

// Config configures dataset boundaries.
type Config struct {
	StartDay int64
	NDays    int64
}

// Dataset represents the fully aggregated trace in memory.
type Dataset struct {
	Objects   []*Object
	Config    Config
	Meta      trace.Meta
	TraceMeta trace.Meta // Alias for compatibility
}

// Build aggregates count trace into a Dataset per FIX_v2 §5.2.
func Build(tr *trace.CountTrace, sizeBytes int64) (*Dataset, error) {
	if sizeBytes < 1 {
		return nil, fmt.Errorf("size_bytes must be >= 1, got %d", sizeBytes)
	}

	// Invariant: L2 (FIX_v2 §2): every object is created by a PUT on day 0 and lives in [0, n).
	n := tr.Meta.NDays
	objects := make([]*Object, len(tr.Rows))

	for i, r := range tr.Rows {
		var accesses []DayCount
		for d, count := range r.Counts {
			if count > 0 {
				accesses = append(accesses, DayCount{
					Day:   int64(d),
					Count: count,
				})
			}
		}

		objects[i] = &Object{
			ID:        r.ID,
			Index:     int32(i),
			Class:     r.Class,
			CreateDay: 0,
			EndDay:    n,
			Size:      sizeBytes,
			Accesses:  accesses,
		}
	}

	return &Dataset{
		Objects:   objects,
		Config:    Config{StartDay: 0, NDays: n},
		Meta:      tr.Meta,
		TraceMeta: tr.Meta,
	}, nil
}
