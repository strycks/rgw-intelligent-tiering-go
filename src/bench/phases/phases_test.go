// SPDX-License-Identifier: LGPL-2.1-or-later

package phases

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// U-12: start1/end1/start2 → found=false; start1/end1/start2/end2 → returns pair 2; mark has no effect
// FIX_v2: ReadAll: a line > 64 KiB parses; broken line at line 3 → error contains phases.jsonl:3
func TestU12_PhasesBoundsAndRerun(t *testing.T) {
	tmpDir := t.TempDir()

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

	// 3. ReadAll: a line > 64 KiB parses
	largeDir := t.TempDir()
	largeRec := NewRecorder(largeDir)
	largeName := strings.Repeat("A", 70*1024) // 70 KiB
	if err := largeRec.Mark(largeName); err != nil {
		t.Fatalf("failed to record large record: %v", err)
	}
	largeRecords, err := ReadAll(filepath.Join(largeDir, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read large record (> 64 KiB): %v", err)
	}
	if len(largeRecords) != 1 || largeRecords[0].Name != largeName {
		t.Errorf("failed to parse large record correctly, len=%d", len(largeRecords))
	}

	// 4. ReadAll: broken line at line 3 → error contains phases.jsonl:3
	corruptDir := t.TempDir()
	corruptFile := filepath.Join(corruptDir, "phases.jsonl")
	corruptContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:05:00Z","status":"OK"}
{"phase":"settle", NOT VALID JSON
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
`
	if err := os.WriteFile(corruptFile, []byte(corruptContent), 0o644); err != nil {
		t.Fatal(err)
	}
	_, corruptErr := ReadAll(corruptFile)
	if corruptErr == nil {
		t.Fatalf("expected error reading corrupt phases.jsonl, got nil")
	}
	if !strings.Contains(corruptErr.Error(), "phases.jsonl:3") {
		t.Errorf("expected error to contain 'phases.jsonl:3', got: %v", corruptErr)
	}
}
