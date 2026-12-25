// SPDX-License-Identifier: LGPL-2.1-or-later

package export

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// U-L-11: Hand-calculated 4-sample listing (STANDARD->COLD->GLACIER), t0 given.
// Asserts all cells of settle_summary.csv against exact hand-calculated values,
// including lo = 0 when the first sample satisfies, and empty rate_max when ramp_min = 0.
func TestUL11_SettleSummaryHandCalculated(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. manifest.json
	manifestJSON := `{"run_id":"RUN_UL11","system":"agent","n_observed":100}`
	if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(manifestJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. config/bench.json
	if err := os.MkdirAll(filepath.Join(tmpDir, "config"), 0o755); err != nil {
		t.Fatal(err)
	}
	benchJSON := `{"system":"agent","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}`
	if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(benchJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. phases.jsonl
	// t0 = 12:00:00Z from last OK put end
	phasesJSONL := `{"phase":"put","event":"start","ts":"2026-10-08T11:59:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T12:00:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T12:00:10Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T12:02:00Z","status":"SETTLED"}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesJSONL), 0o644); err != nil {
		t.Fatal(err)
	}

	// 4. logs/ empty
	if err := os.MkdirAll(filepath.Join(tmpDir, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 5. wait/settle/listing.jsonl (4 samples)
	if err := os.MkdirAll(filepath.Join(tmpDir, "wait", "settle"), 0o755); err != nil {
		t.Fatal(err)
	}
	listingJSONL := `{"ts_start":"2026-10-08T12:00:20Z","ts_end":"2026-10-08T12:00:22Z","classes":{"STANDARD":90,"COLD":10,"GLACIER":0}}
{"ts_start":"2026-10-08T12:00:30Z","ts_end":"2026-10-08T12:00:33Z","classes":{"STANDARD":0,"COLD":80,"GLACIER":20}}
{"ts_start":"2026-10-08T12:00:40Z","ts_end":"2026-10-08T12:00:44Z","classes":{"STANDARD":0,"COLD":50,"GLACIER":50}}
{"ts_start":"2026-10-08T12:00:50Z","ts_end":"2026-10-08T12:00:55Z","classes":{"STANDARD":0,"COLD":0,"GLACIER":100}}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte(listingJSONL), 0o644); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(tmpDir, "graphs")
	if err := ExportRun(tmpDir, outDir); err != nil {
		t.Fatalf("ExportRun failed: %v", err)
	}

	summaryCSVPath := filepath.Join(outDir, "settle_summary.csv")
	f, err := os.Open(summaryCSVPath)
	if err != nil {
		t.Fatalf("failed to open %s: %v", summaryCSVPath, err)
	}
	defer f.Close()

	r := csv.NewReader(f)
	rows, err := r.ReadAll()
	if err != nil {
		t.Fatalf("failed to read %s: %v", summaryCSVPath, err)
	}

	expectedHeader := []string{
		"run_id", "system", "n_observed", "list_interval_s", "storage_class",
		"first_lo_s", "first_hi_s", "all_lo_s", "all_hi_s",
		"ramp_min_s", "ramp_max_s", "rate_min_obj_s", "rate_max_obj_s", "settle_status",
	}
	if strings.Join(rows[0], ",") != strings.Join(expectedHeader, ",") {
		t.Errorf("header mismatch: got %v, want %v", rows[0], expectedHeader)
	}

	if len(rows) != 3 {
		t.Fatalf("expected 3 rows (header + COLD + GLACIER), got %d", len(rows))
	}

	expectedCold := []string{
		"RUN_UL11", "agent", "100", "10", "COLD",
		"0.000", "22.000", "20.000", "33.000",
		"0.000", "33.000", "3.030", "", "SETTLED",
	}
	if strings.Join(rows[1], ",") != strings.Join(expectedCold, ",") {
		t.Errorf("COLD row mismatch:\ngot:  %v\nwant: %v", rows[1], expectedCold)
	}

	expectedGlacier := []string{
		"RUN_UL11", "agent", "100", "10", "GLACIER",
		"20.000", "33.000", "40.000", "55.000",
		"7.000", "35.000", "2.857", "14.286", "SETTLED",
	}
	if strings.Join(rows[2], ",") != strings.Join(expectedGlacier, ",") {
		t.Errorf("GLACIER row mismatch:\ngot:  %v\nwant: %v", rows[2], expectedGlacier)
	}
}

// U-L-12: Edge cases for settle_summary:
// 1. Two settle phases (start/end/start/end): only samples of the last settle phase are used.
// 2. Unknown storage class in listing.jsonl -> error (exit 1).
// 3. Missing OK put end in phases.jsonl -> error (exit 1).
// 4. Settle phase has no end event -> settle_status = NO_END.
func TestUL12_SettleSummaryEdgeCases(t *testing.T) {
	// Case 1: Two settle phases
	t.Run("two_settle_phases_uses_last", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(`{"run_id":"R1","system":"agent","n_observed":100}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "config"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(`{"system":"agent","storage_classes":["STANDARD","COLD"],"target_storage_class":"COLD","list_interval_s":10}`), 0o644); err != nil {
			t.Fatal(err)
		}
		phases := `{"phase":"put","event":"start","ts":"2026-10-08T11:59:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T12:00:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T12:00:10Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T12:00:20Z","status":"TIMEOUT"}
{"phase":"settle","event":"start","ts":"2026-10-08T12:00:30Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T12:00:50Z","status":"SETTLED"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phases), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "logs"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "wait", "settle"), 0o755); err != nil {
			t.Fatal(err)
		}
		// First sample is at 12:00:15Z (before second settle start), should be ignored
		// Second sample is at 12:00:35Z (in second settle)
		listing := `{"ts_start":"2026-10-08T12:00:15Z","ts_end":"2026-10-08T12:00:16Z","classes":{"STANDARD":95,"COLD":5}}
{"ts_start":"2026-10-08T12:00:35Z","ts_end":"2026-10-08T12:00:36Z","classes":{"STANDARD":0,"COLD":100}}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte(listing), 0o644); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun failed: %v", err)
		}

		f, err := os.Open(filepath.Join(outDir, "settle_summary.csv"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		rows, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		// Since sample 1 was ignored, sample 2 is first and all
		// first_lo = 0.000, first_hi = 36.000, all_lo = 0.000, all_hi = 36.000
		if len(rows) != 2 {
			t.Fatalf("expected 2 rows, got %d", len(rows))
		}
		coldRow := rows[1]
		if coldRow[5] != "0.000" || coldRow[6] != "36.000" {
			t.Errorf("expected sample 2 as first (first_lo=0.000, first_hi=36.000), got %v", coldRow)
		}
		if coldRow[13] != "SETTLED" {
			t.Errorf("expected settle_status SETTLED, got %s", coldRow[13])
		}
	})

	// Case 2: Unknown storage class
	t.Run("unknown_storage_class_fails", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(`{"run_id":"R1","system":"agent","n_observed":100}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "config"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(`{"system":"agent","storage_classes":["STANDARD","COLD"],"target_storage_class":"COLD","list_interval_s":10}`), 0o644); err != nil {
			t.Fatal(err)
		}
		phases := `{"phase":"put","event":"start","ts":"2026-10-08T11:59:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T12:00:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T12:00:10Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T12:00:20Z","status":"SETTLED"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phases), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "logs"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "wait", "settle"), 0o755); err != nil {
			t.Fatal(err)
		}
		listing := `{"ts_start":"2026-10-08T12:00:15Z","ts_end":"2026-10-08T12:00:16Z","classes":{"STANDARD":95,"ALIEN_CLASS":5}}`
		if err := os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte(listing), 0o644); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(tmpDir, "graphs")
		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected error on unknown storage class, got nil")
		}
	})

	// Case 3: Missing OK put end event
	t.Run("missing_put_ok_end_fails", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(`{"run_id":"R1","system":"agent","n_observed":100}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "config"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(`{"system":"agent","storage_classes":["STANDARD","COLD"],"target_storage_class":"COLD","list_interval_s":10}`), 0o644); err != nil {
			t.Fatal(err)
		}
		phases := `{"phase":"put","event":"start","ts":"2026-10-08T11:59:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T12:00:00Z","status":"FAILED"}
{"phase":"settle","event":"start","ts":"2026-10-08T12:00:10Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T12:00:20Z","status":"SETTLED"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phases), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "logs"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "wait", "settle"), 0o755); err != nil {
			t.Fatal(err)
		}
		listing := `{"ts_start":"2026-10-08T12:00:15Z","ts_end":"2026-10-08T12:00:16Z","classes":{"STANDARD":95,"COLD":5}}`
		if err := os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte(listing), 0o644); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(tmpDir, "graphs")
		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected error on missing OK put end, got nil")
		}
	})

	// Case 4: Settle has no end event -> NO_END
	t.Run("settle_no_end_records_NO_END", func(t *testing.T) {
		tmpDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(`{"run_id":"R1","system":"agent","n_observed":100}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "config"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(`{"system":"agent","storage_classes":["STANDARD","COLD"],"target_storage_class":"COLD","list_interval_s":10}`), 0o644); err != nil {
			t.Fatal(err)
		}
		phases := `{"phase":"put","event":"start","ts":"2026-10-08T11:59:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T12:00:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T12:00:10Z"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phases), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "logs"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(tmpDir, "wait", "settle"), 0o755); err != nil {
			t.Fatal(err)
		}
		listing := `{"ts_start":"2026-10-08T12:00:15Z","ts_end":"2026-10-08T12:00:16Z","classes":{"STANDARD":0,"COLD":100}}`
		if err := os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte(listing), 0o644); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun failed: %v", err)
		}

		f, err := os.Open(filepath.Join(outDir, "settle_summary.csv"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		rows, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 2 {
			t.Fatalf("expected 2 rows, got %d", len(rows))
		}
		coldRow := rows[1]
		if coldRow[13] != "NO_END" {
			t.Errorf("expected settle_status NO_END, got %s", coldRow[13])
		}
	})
}
