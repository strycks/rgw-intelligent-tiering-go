package warpdata

import (
	"path/filepath"
	"testing"
	"time"
)

// U-B-06: Parse a real --full fixture (§8.3a): count requests, error, bytes match the manual counts written in the test
func TestUB06_ParseRealFixture(t *testing.T) {
	fixturePath := filepath.Join("..", "testdata", "warp_full_fixture.csv")
	records, err := ParseBenchdataFile(fixturePath)
	if err != nil {
		t.Fatalf("failed to parse fixture %s: %v", fixturePath, err)
	}

	summary := CalculateSummary(records)

	// Hand-counted numbers from testdata/warp_full_fixture.csv:
	// 40 total request rows (39 PUT/GET success + 1 GET error)
	// 39 ok, 1 error, bytes = 39 * 4096 = 159744
	const expectedRequests = 40
	const expectedOk = 39
	const expectedErrors = 1
	const expectedBytes = 159744

	if summary.TotalRequests != expectedRequests {
		t.Errorf("expected %d total requests, got %d", expectedRequests, summary.TotalRequests)
	}
	if summary.TotalOk != expectedOk {
		t.Errorf("expected %d ok requests, got %d", expectedOk, summary.TotalOk)
	}
	if summary.TotalErrors != expectedErrors {
		t.Errorf("expected %d errors, got %d", expectedErrors, summary.TotalErrors)
	}
	if summary.TotalBytes != expectedBytes {
		t.Errorf("expected %d bytes, got %d", expectedBytes, summary.TotalBytes)
	}
	if summary.ErrorsByType["NoSuchBucket"] != 1 {
		t.Errorf("expected 1 NoSuchBucket error, got %d", summary.ErrorsByType["NoSuchBucket"])
	}
	if summary.RequestsByEndpoint["http://127.0.0.1:8000"] != expectedRequests {
		t.Errorf("expected %d requests for endpoint, got %d", expectedRequests, summary.RequestsByEndpoint["http://127.0.0.1:8000"])
	}
}

// U-B-14: Per second: ok/errors/bytes and p50/p90/p99/max match hand calculations on synthetic requests
func TestUB14_PerSecondStats(t *testing.T) {
	baseTime := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)

	// Build 10 synthetic requests in the same second [12:00:00 - 12:00:01)
	// Durations in ns: 10_000, 20_000, ..., 100_000 (i.e., 10, 20, ..., 100 microseconds)
	// 9 successes with 1024 bytes each, 1 failure with 0 bytes
	var records []*RequestRecord
	for i := 1; i <= 10; i++ {
		errMsg := ""
		bytes := int64(1024)
		if i == 10 {
			errMsg = "InternalError"
			bytes = 0
		}
		records = append(records, &RequestRecord{
			Idx:        int64(i),
			Op:         "GET",
			Bytes:      bytes,
			Error:      errMsg,
			Start:      baseTime.Add(time.Duration(i*50) * time.Millisecond),
			DurationNs: int64(i * 10_000), // i * 10 us
		})
	}

	stats := CalculatePerSecond(records, baseTime)
	if len(stats) != 1 {
		t.Fatalf("expected 1 second stat bucket, got %d", len(stats))
	}

	s0 := stats[0]
	// Hand calculations:
	// ok = 9, err = 1, bytes = 9 * 1024 = 9216
	// durations us: [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
	// p50: ceil(10 * 0.5) = 5th element -> index 4 -> 50 us
	// p90: ceil(10 * 0.9) = 9th element -> index 8 -> 90 us
	// p99: ceil(10 * 0.99) = 10th element -> index 9 -> 100 us
	// max: 100 us
	if s0.Ok != 9 {
		t.Errorf("expected 9 ok, got %d", s0.Ok)
	}
	if s0.Err != 1 {
		t.Errorf("expected 1 err, got %d", s0.Err)
	}
	if s0.Bytes != 9216 {
		t.Errorf("expected 9216 bytes, got %d", s0.Bytes)
	}
	if s0.P50Us != 50 {
		t.Errorf("expected p50 50 us, got %d", s0.P50Us)
	}
	if s0.P90Us != 90 {
		t.Errorf("expected p90 90 us, got %d", s0.P90Us)
	}
	if s0.P99Us != 100 {
		t.Errorf("expected p99 100 us, got %d", s0.P99Us)
	}
	if s0.MaxUs != 100 {
		t.Errorf("expected max 100 us, got %d", s0.MaxUs)
	}
}

// U-B-15: Tail GETs of put are counted separately (requests, distinct objects).
// Reads per object: GET with repeated keys → correct distribution; reads = 0 = N − number of distinct keys;
// read ≥ 2 times on the same logical day by day_seconds (two GETs on either side of a day boundary do not count).
func TestUB15_TailGetsAndReadsPerObject(t *testing.T) {
	t0 := time.Unix(0, 0).UTC() // epoch = 0
	daySeconds := int64(60)     // 1 day = 60s

	// 1. Tail GETs test
	putRecords := []*RequestRecord{
		{Op: "PUT", File: "obj1"},
		{Op: "PUT", File: "obj2"},
		{Op: "GET", File: "obj1"},
		{Op: "GET", File: "obj1"},
		{Op: "GET", File: "obj2"},
	}
	tail := CalculateTailGets(putRecords)
	if tail.TailGetsCount != 3 {
		t.Errorf("expected 3 tail gets, got %d", tail.TailGetsCount)
	}
	if tail.DistinctObjectsRead != 2 {
		t.Errorf("expected 2 distinct objects in tail gets, got %d", tail.DistinctObjectsRead)
	}

	// 2. Reads per object & logical day boundary test
	// Total N = 5 objects: objA, objB, objC, objD, objE
	// objA: read at t=10s and t=20s (both day 0) -> repeated same day!
	// objB: read at t=50s (day 0) and t=70s (day 1) -> crosses boundary, NOT repeated in same day!
	// objC: read at t=15s (day 0) once.
	// objD: read at t=75s (day 1) once.
	// objE: never read (reads = 0)
	getRecords := []*RequestRecord{
		{Op: "GET", File: "objA", Start: t0.Add(10 * time.Second)},
		{Op: "GET", File: "objA", Start: t0.Add(20 * time.Second)},
		{Op: "GET", File: "objB", Start: t0.Add(50 * time.Second)},
		{Op: "GET", File: "objB", Start: t0.Add(70 * time.Second)},
		{Op: "GET", File: "objC", Start: t0.Add(15 * time.Second)},
		{Op: "GET", File: "objD", Start: t0.Add(75 * time.Second)},
	}

	rpo := CalculateReadsPerObject(getRecords, 5, daySeconds)

	// Distinct objects read: objA, objB, objC, objD -> 4
	if rpo.DistinctObjects != 4 {
		t.Errorf("expected 4 distinct objects, got %d", rpo.DistinctObjects)
	}
	// Unaccessed objects (reads = 0): N - distinct = 5 - 4 = 1 (objE)
	if rpo.UnaccessedObjects != 1 {
		t.Errorf("expected 1 unaccessed object, got %d", rpo.UnaccessedObjects)
	}

	// Histogram:
	// objA: 2 reads
	// objB: 2 reads
	// objC: 1 read
	// objD: 1 read
	// reads="2" -> 2 objects; reads="1" -> 2 objects
	if rpo.ReadsHistogram["2"] != 2 {
		t.Errorf("expected 2 objects with 2 reads, got %d", rpo.ReadsHistogram["2"])
	}
	if rpo.ReadsHistogram["1"] != 2 {
		t.Errorf("expected 2 objects with 1 read, got %d", rpo.ReadsHistogram["1"])
	}

	// Repeated reads same logical day: only objA had 2 reads in day 0!
	// objB had 1 read in day 0 and 1 read in day 1 -> does not count!
	if rpo.RepeatedReadsSameLogicalDay != 1 {
		t.Errorf("expected 1 repeated read in same logical day, got %d", rpo.RepeatedReadsSameLogicalDay)
	}
}
