// Package aggregate processes canonical trace events into daily access profiles.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6.5
// Key Invariant: Sparse day representation; deterministic object indexing; fail-closed on max_objects limit.
// Boundary: Transforms sequential trace stream into structured dataset for simulator layers.

package aggregate

import (
	"fmt"
	"io"
	"sort"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// DayCount represents counted access events for a single day.
type DayCount struct {
	Day   int64
	Count uint32
}

// DaySize represents object size change on a specific day.
type DaySize struct {
	Day       int64
	SizeBytes int64
}

// Object holds the aggregated daily profile for an individual object.
type Object struct {
	ID          string
	Index       int32
	CreateDay   int64
	EndDay      int64 // exclusive; DELETE day or start_day + n_days
	InitialSize int64
	Accesses    []DayCount
	Sizes       []DaySize
}

// SizeAt returns the object size in effect on the specified day.
func (o *Object) SizeAt(day int64) int64 {
	if len(o.Sizes) == 0 {
		return o.InitialSize
	}
	// Sizes is in non-decreasing day order
	var lastSize = o.InitialSize
	for _, s := range o.Sizes {
		if s.Day <= day {
			lastSize = s.SizeBytes
		} else {
			break
		}
	}
	return lastSize
}

// Metrics captures aggregate statistics across all processed events.
type Metrics struct {
	TotalEvents       int64
	OpCounts          map[trace.Op]int64
	UncountedEvents   int64
	ReusedAfterDelete int64
}

// Config configures dataset aggregation.
type Config struct {
	DaySeconds int64
	StartDay   int64
	NDays      int64
	MaxObjects int
}

// Dataset represents the fully aggregated trace in memory.
type Dataset struct {
	Objects []*Object
	ByID    map[string][]*Object
	Metrics Metrics
	Config  Config
}

// Build aggregates events from a trace.Source into a Dataset.
// Invariant: A3: Core components depend only on trace.Source or aggregate.Dataset.
func Build(src trace.Source, cfg Config) (*Dataset, error) {
	if cfg.DaySeconds <= 0 {
		cfg.DaySeconds = 86400
	}

	metrics := Metrics{
		OpCounts: make(map[trace.Op]int64),
	}

	// Active living objects by ObjectID
	activeMap := make(map[string]*Object)
	var allObjects []*Object

	for {
		event, err := src.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("trace read error: %w", err)
		}

		metrics.TotalEvents++
		metrics.OpCounts[event.Op]++

		counted := trace.Counted(event.Op, event.Status)
		endsLife := trace.EndsLife(event.Op, event.Status)

		if !counted {
			metrics.UncountedEvents++
		}

		day := trace.DayOf(event.TsUnixMs, cfg.DaySeconds)
		obj, active := activeMap[event.ObjectID]

		if !active {
			// Object not currently active
			if endsLife {
				// DELETE on non-active object is a no-op
				continue
			}
			if !counted {
				// Uncounted event on non-active object does not create state (N5)
				continue
			}

			// First counted creation event or PUT after DELETE
			// Check if this object ID was previously created and deleted
			for _, prev := range allObjects {
				if prev.ID == event.ObjectID && prev.EndDay <= day {
					metrics.ReusedAfterDelete++
					break
				}
			}

			initSize := event.SizeBytes
			if initSize < 0 {
				initSize = 0
			}

			newObj := &Object{
				ID:          event.ObjectID,
				CreateDay:   day,
				EndDay:      -1, // open until DELETE or trace end
				InitialSize: initSize,
			}
			newObj.Accesses = append(newObj.Accesses, DayCount{Day: day, Count: 1})
			if event.SizeBytes >= 0 {
				newObj.Sizes = append(newObj.Sizes, DaySize{Day: day, SizeBytes: event.SizeBytes})
			}

			activeMap[event.ObjectID] = newObj
			allObjects = append(allObjects, newObj)

			if cfg.MaxObjects > 0 && len(allObjects) > cfg.MaxObjects {
				return nil, fmt.Errorf("exceeded max_objects limit: %d > %d", len(allObjects), cfg.MaxObjects)
			}
			continue
		}

		// Object is currently active
		if endsLife {
			obj.EndDay = day
			delete(activeMap, event.ObjectID)
			continue
		}

		if counted {
			nAcc := len(obj.Accesses)
			if nAcc > 0 && obj.Accesses[nAcc-1].Day == day {
				obj.Accesses[nAcc-1].Count++
			} else {
				obj.Accesses = append(obj.Accesses, DayCount{Day: day, Count: 1})
			}

			if event.SizeBytes >= 0 {
				nSizes := len(obj.Sizes)
				if nSizes > 0 && obj.Sizes[nSizes-1].Day == day {
					obj.Sizes[nSizes-1].SizeBytes = event.SizeBytes
				} else if nSizes == 0 || obj.Sizes[nSizes-1].SizeBytes != event.SizeBytes {
					obj.Sizes = append(obj.Sizes, DaySize{Day: day, SizeBytes: event.SizeBytes})
				}
			}
		}
	}

	defaultEndDay := cfg.StartDay + cfg.NDays
	for _, obj := range allObjects {
		if obj.EndDay < 0 {
			obj.EndDay = defaultEndDay
		}
	}

	// Sort deterministically by ID ascending, then by CreateDay ascending
	sort.Slice(allObjects, func(i, j int) bool {
		if allObjects[i].ID != allObjects[j].ID {
			return allObjects[i].ID < allObjects[j].ID
		}
		return allObjects[i].CreateDay < allObjects[j].CreateDay
	})

	byID := make(map[string][]*Object)
	for i, obj := range allObjects {
		obj.Index = int32(i)
		byID[obj.ID] = append(byID[obj.ID], obj)
	}

	return &Dataset{
		Objects: allObjects,
		ByID:    byID,
		Metrics: metrics,
		Config:  cfg,
	}, nil
}
