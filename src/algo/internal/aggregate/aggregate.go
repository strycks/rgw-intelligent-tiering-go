// Package aggregate processes canonical trace events into daily access profiles.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6.5, docs/PLANS/algo/FIX_v1.md §5.4, §11.2
// Key Invariant: Fixed object size at creation; sparse day representation; fail-closed on max_objects and max_object_days.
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

// Object holds the aggregated daily profile for an individual object.
type Object struct {
	ID        string
	Index     int32
	CreateDay int64
	EndDay    int64 // exclusive; DELETE day or start_day + n_days
	Size      int64 // fixed size at creation per FIX_v1 §5.4
	Accesses  []DayCount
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
	DaySeconds    int64
	StartDay      int64
	NDays         int64
	MaxObjects    int
	MaxObjectDays int64
}

// Dataset represents the fully aggregated trace in memory.
type Dataset struct {
	Objects   []*Object
	ByID      map[string][]*Object
	Metrics   Metrics
	Config    Config
	TraceMeta trace.Meta
}

// Build aggregates events from a trace.Source into a Dataset per FIX_v1 §5.4.
// Invariant: A3: Core components depend only on trace.Source or aggregate.Dataset.
func Build(src trace.Source, cfg Config) (*Dataset, error) {
	if cfg.DaySeconds <= 0 {
		cfg.DaySeconds = 86400
	}

	metrics := Metrics{
		OpCounts: make(map[trace.Op]int64),
	}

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
			if endsLife {
				// DELETE on non-active object is a no-op
				continue
			}
			if !counted {
				// Uncounted event on non-active object does not create state (N5)
				continue
			}

			// First counted creation event or PUT after DELETE
			for _, prev := range allObjects {
				if prev.ID == event.ObjectID && prev.EndDay <= day {
					metrics.ReusedAfterDelete++
					break
				}
			}

			if event.SizeBytes < 0 {
				line := event.LineNum
				if line <= 0 {
					line = 1
				}
				return nil, fmt.Errorf("line %d: creation event has unknown size", line)
			}

			newObj := &Object{
				ID:        event.ObjectID,
				CreateDay: day,
				EndDay:    -1, // open until DELETE or trace end
				Size:      event.SizeBytes,
			}
			newObj.Accesses = append(newObj.Accesses, DayCount{Day: day, Count: 1})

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
			// Size is fixed from creation; access events do not modify obj.Size
		}
	}

	defaultEndDay := cfg.StartDay + cfg.NDays
	for _, obj := range allObjects {
		if obj.EndDay < 0 {
			obj.EndDay = defaultEndDay
		}
		if cfg.MaxObjectDays > 0 && (obj.EndDay-obj.CreateDay) > cfg.MaxObjectDays {
			return nil, fmt.Errorf("object %s lifespan %d days exceeds max_object_days %d",
				obj.ID, obj.EndDay-obj.CreateDay, cfg.MaxObjectDays)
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
		Objects:   allObjects,
		ByID:      byID,
		Metrics:   metrics,
		Config:    cfg,
		TraceMeta: src.Meta(),
	}, nil
}
