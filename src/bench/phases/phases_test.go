package phases

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// U-12: start1/end1/start2 → found=false; start1/end1/start2/end2 → returns pair 2; mark has no effect
func TestU12_PhasesBoundsAndRerun(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "phases-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	rec := NewRecorder(tmpDir)

	t1 := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 10, 8, 10, 5, 0, 0, time.UTC)
	t3 := time.Date(2026, 10, 8, 10, 10, 0, 0, time.UTC)
	t4 := time.Date(2026, 10, 8, 10, 20, 0, 0, time.UTC)

	// 1. Sequence: start1, end1, start2
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "start", Ts: t1}); err != nil {
		t.Fatalf("failed to record start1: %v", err)
	}
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "end", Ts: t2, Status: "INTERRUPTED"}); err != nil {
		t.Fatalf("failed to record end1: %v", err)
	}
	// Interleaved mark should not affect bounds
	if err := rec.Mark("cluster notice"); err != nil {
		t.Fatalf("failed to record mark: %v", err)
	}
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "start", Ts: t3}); err != nil {
		t.Fatalf("failed to record start2: %v", err)
	}

	records, err := ReadAll(filepath.Join(tmpDir, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}

	// start1/end1/start2 -> found=false
	_, _, _, found := GetLastPhaseBounds(records, "settle")
	if found {
		t.Fatalf("expected found=false for incomplete sequence start1/end1/start2")
	}

	// 2. Add end2
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "end", Ts: t4, Status: "SETTLED"}); err != nil {
		t.Fatalf("failed to record end2: %v", err)
	}
	// Another mark after end2
	if err := rec.Mark("another notice"); err != nil {
		t.Fatalf("failed to record mark: %v", err)
	}

	records2, err := ReadAll(filepath.Join(tmpDir, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}

	// start1/end1/start2/end2 -> returns pair 2
	start, end, status, found := GetLastPhaseBounds(records2, "settle")
	if !found {
		t.Fatalf("expected found=true after end2")
	}
	if !start.Equal(t3) {
		t.Errorf("expected last start %v (t3), got %v", t3, start)
	}
	if !end.Equal(t4) {
		t.Errorf("expected last end %v (t4), got %v", t4, end)
	}
	if status != "SETTLED" {
		t.Errorf("expected status 'SETTLED', got %q", status)
	}
}
