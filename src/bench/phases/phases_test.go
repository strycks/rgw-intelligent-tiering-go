package phases

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// U-B-20: Phase start/end, rerunning wait takes the last pair, INTERRUPTED on SIGINT
func TestUB20_PhasesRerunAndInterrupted(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "phases-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	rec := NewRecorder(tmpDir)

	// Phase put
	if err := rec.StartPhase("put"); err != nil {
		t.Fatalf("failed to start phase put: %v", err)
	}
	if err := rec.EndPhase("put", "OK"); err != nil {
		t.Fatalf("failed to end phase put: %v", err)
	}

	// Mark
	if err := rec.Mark("agent restart"); err != nil {
		t.Fatalf("failed to record mark: %v", err)
	}

	// Rerun wait settle:
	// First run: interrupted
	t1 := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 10, 8, 10, 5, 0, 0, time.UTC)
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "start", Ts: t1}); err != nil {
		t.Fatalf("failed to record start: %v", err)
	}
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "end", Ts: t2, Status: "INTERRUPTED"}); err != nil {
		t.Fatalf("failed to record end: %v", err)
	}

	// Second run: succeeds with SETTLED
	t3 := time.Date(2026, 10, 8, 10, 10, 0, 0, time.UTC)
	t4 := time.Date(2026, 10, 8, 10, 20, 0, 0, time.UTC)
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "start", Ts: t3}); err != nil {
		t.Fatalf("failed to record start: %v", err)
	}
	if err := rec.Record(PhaseRecord{Phase: "settle", Event: "end", Ts: t4, Status: "SETTLED"}); err != nil {
		t.Fatalf("failed to record end: %v", err)
	}

	records, err := ReadAll(filepath.Join(tmpDir, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}

	if len(records) != 7 {
		t.Fatalf("expected 7 records, got %d", len(records))
	}

	// Verify GetLastPhaseBounds gets the last pair (t3, t4, SETTLED)
	start, end, status, found := GetLastPhaseBounds(records, "settle")
	if !found {
		t.Fatalf("expected to find settle phase bounds")
	}
	if !start.Equal(t3) {
		t.Errorf("expected last start %v, got %v", t3, start)
	}
	if !end.Equal(t4) {
		t.Errorf("expected last end %v, got %v", t4, end)
	}
	if status != "SETTLED" {
		t.Errorf("expected last status SETTLED, got %q", status)
	}
}
