// Package aggregate tests trace aggregation invariants and memory bounds.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.1
// Key Invariant: Sparse day profile; proper lifecycle termination and recreation; memory cap enforcement.
// Boundary: Unit tests for Dataset construction from trace sources.

package aggregate_test

import (
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

type sliceSource struct {
	events []trace.Event
	meta   trace.Meta
	idx    int
}

func (s *sliceSource) Next() (trace.Event, error) {
	if s.idx >= len(s.events) {
		return trace.Event{}, io.EOF
	}
	e := s.events[s.idx]
	s.idx++
	return e, nil
}

func (s *sliceSource) Meta() trace.Meta {
	return s.meta
}

// TestU_AGG_01 tests mixed counted/uncounted events, multiple objects, and empty days.
func TestU_AGG_01(t *testing.T) {
	daySec := int64(86400)
	events := []trace.Event{
		// Day 0: obj1 PUT (counted), HEAD (uncounted)
		{TsUnixMs: 1000, ObjectID: "obj1", Op: trace.OpPut, Status: 200, SizeBytes: 1024},
		{TsUnixMs: 2000, ObjectID: "obj1", Op: trace.OpHead, Status: 200, SizeBytes: 1024},
		// Day 0: obj2 PUT (counted)
		{TsUnixMs: 3000, ObjectID: "obj2", Op: trace.OpPut, Status: 200, SizeBytes: 2048},
		// Day 1: empty for both obj1 and obj2
		// Day 2: obj1 GET (counted), obj2 LIST (uncounted)
		{TsUnixMs: 2 * 86400 * 1000, ObjectID: "obj1", Op: trace.OpGet, Status: 200, SizeBytes: 1024},
		{TsUnixMs: 2*86400*1000 + 500, ObjectID: "obj2", Op: trace.OpList, Status: 200, SizeBytes: -1},
		// Day 3: obj1 GET 404 (uncounted)
		{TsUnixMs: 3 * 86400 * 1000, ObjectID: "obj1", Op: trace.OpGet, Status: 404, SizeBytes: -1},
	}

	src := &sliceSource{
		events: events,
		meta:   trace.Meta{DaySeconds: daySec, StartDay: 0, NDays: 5},
	}

	ds, err := aggregate.Build(src, aggregate.Config{
		DaySeconds: daySec,
		StartDay:   0,
		NDays:      5,
		MaxObjects: 10,
	})
	if err != nil {
		t.Fatalf("aggregate.Build failed: %v", err)
	}

	if len(ds.Objects) != 2 {
		t.Fatalf("expected 2 objects, got %d", len(ds.Objects))
	}

	obj1 := ds.ByID["obj1"][0]
	if obj1.CreateDay != 0 {
		t.Errorf("obj1 createDay = %d; want 0", obj1.CreateDay)
	}
	if obj1.EndDay != 5 {
		t.Errorf("obj1 endDay = %d; want 5", obj1.EndDay)
	}
	// obj1 should have counted accesses on day 0 and day 2 only
	if len(obj1.Accesses) != 2 {
		t.Fatalf("obj1 accesses len = %d; want 2", len(obj1.Accesses))
	}
	if obj1.Accesses[0].Day != 0 || obj1.Accesses[0].Count != 1 {
		t.Errorf("obj1 access[0] = %+v; want (day 0, count 1)", obj1.Accesses[0])
	}
	if obj1.Accesses[1].Day != 2 || obj1.Accesses[1].Count != 1 {
		t.Errorf("obj1 access[1] = %+v; want (day 2, count 1)", obj1.Accesses[1])
	}

	obj2 := ds.ByID["obj2"][0]
	// obj2 has only day 0 access
	if len(obj2.Accesses) != 1 || obj2.Accesses[0].Day != 0 {
		t.Errorf("obj2 accesses = %+v; want only day 0", obj2.Accesses)
	}

	if ds.Metrics.TotalEvents != int64(len(events)) {
		t.Errorf("totalEvents = %d; want %d", ds.Metrics.TotalEvents, len(events))
	}
	if ds.Metrics.UncountedEvents != 3 { // HEAD, LIST, GET 404
		t.Errorf("uncountedEvents = %d; want 3", ds.Metrics.UncountedEvents)
	}
}

// TestU_AGG_02 tests overwrite size change, size -1 preservation, DELETE end_day, and PUT reuse.
func TestU_AGG_02(t *testing.T) {
	daySec := int64(86400)
	events := []trace.Event{
		// Day 0: obj1 PUT size 1000
		{TsUnixMs: 0, ObjectID: "obj1", Op: trace.OpPut, Status: 200, SizeBytes: 1000},
		// Day 1: obj1 PUT size 2000 (overwrite)
		{TsUnixMs: 1 * 86400 * 1000, ObjectID: "obj1", Op: trace.OpPut, Status: 200, SizeBytes: 2000},
		// Day 2: obj1 GET size -1 (keeps size 2000)
		{TsUnixMs: 2 * 86400 * 1000, ObjectID: "obj1", Op: trace.OpGet, Status: 200, SizeBytes: -1},
		// Day 3: obj1 DELETE
		{TsUnixMs: 3 * 86400 * 1000, ObjectID: "obj1", Op: trace.OpDelete, Status: 204, SizeBytes: -1},
		// Day 4: obj1 PUT size 3000 (reused after delete!)
		{TsUnixMs: 4 * 86400 * 1000, ObjectID: "obj1", Op: trace.OpPut, Status: 200, SizeBytes: 3000},
	}

	src := &sliceSource{
		events: events,
		meta:   trace.Meta{DaySeconds: daySec, StartDay: 0, NDays: 10},
	}

	ds, err := aggregate.Build(src, aggregate.Config{
		DaySeconds: daySec,
		StartDay:   0,
		NDays:      10,
		MaxObjects: 10,
	})
	if err != nil {
		t.Fatalf("aggregate.Build failed: %v", err)
	}

	if ds.Metrics.ReusedAfterDelete != 1 {
		t.Errorf("reused_after_delete = %d; want 1", ds.Metrics.ReusedAfterDelete)
	}

	objs := ds.ByID["obj1"]
	if len(objs) != 2 {
		t.Fatalf("expected 2 instances of obj1, got %d", len(objs))
	}

	first := objs[0]
	if first.CreateDay != 0 {
		t.Errorf("first instance CreateDay = %d; want 0", first.CreateDay)
	}
	if first.EndDay != 3 {
		t.Errorf("first instance EndDay = %d; want 3", first.EndDay)
	}
	if first.SizeAt(0) != 1000 {
		t.Errorf("first instance SizeAt(0) = %d; want 1000", first.SizeAt(0))
	}
	if first.SizeAt(1) != 2000 {
		t.Errorf("first instance SizeAt(1) = %d; want 2000", first.SizeAt(1))
	}
	if first.SizeAt(2) != 2000 {
		t.Errorf("first instance SizeAt(2) = %d; want 2000 (preserved from day 1)", first.SizeAt(2))
	}

	second := objs[1]
	if second.CreateDay != 4 {
		t.Errorf("second instance CreateDay = %d; want 4", second.CreateDay)
	}
	if second.EndDay != 10 {
		t.Errorf("second instance EndDay = %d; want 10", second.EndDay)
	}
	if second.SizeAt(4) != 3000 {
		t.Errorf("second instance SizeAt(4) = %d; want 3000", second.SizeAt(4))
	}
}

// TestU_AGG_03 verifies that exceeding max_objects returns an error.
func TestU_AGG_03(t *testing.T) {
	daySec := int64(86400)
	var events []trace.Event
	for i := 0; i < 5; i++ {
		events = append(events, trace.Event{
			TsUnixMs:  int64(i * 1000),
			ObjectID:  fmt.Sprintf("obj_%d", i),
			Op:        trace.OpPut,
			Status:    200,
			SizeBytes: 100,
		})
	}

	src := &sliceSource{
		events: events,
		meta:   trace.Meta{DaySeconds: daySec, StartDay: 0, NDays: 1},
	}

	// Limit to max 3 objects
	_, err := aggregate.Build(src, aggregate.Config{
		DaySeconds: daySec,
		StartDay:   0,
		NDays:      1,
		MaxObjects: 3,
	})

	if err == nil {
		t.Fatal("expected error when exceeding max_objects, got nil")
	}
	if !strings.Contains(err.Error(), "max_objects") {
		t.Errorf("error %q does not mention max_objects", err.Error())
	}
}
