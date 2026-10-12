package compare

import (
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Helper to create a valid evidence dir
func setupEvidenceDir(t *testing.T, baseDir, runID, system string, count int, daySeconds int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(baseDir, "config"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfgJSON := `{"system":"` + system + `","object_count":` + strings.TrimSpace(string(rune('0'+count))) + `,"object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}`
	if count >= 10 {
		cfgJSON = `{"system":"` + system + `","object_count":100,"object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}`
		if count == 200 {
			cfgJSON = `{"system":"` + system + `","object_count":200,"object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}`
		}
	}
	if err := os.WriteFile(filepath.Join(baseDir, "config", "bench.json"), []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	manJSON := `{"run_id":"` + runID + `","system":"` + system + `","day_seconds":` + string(rune('0'+daySeconds)) + `,"day_seconds_source":"config"}`
	if daySeconds >= 10 {
		manJSON = `{"run_id":"` + runID + `","system":"` + system + `","day_seconds":86400,"day_seconds_source":"config"}`
		if daySeconds == 3600 {
			manJSON = `{"run_id":"` + runID + `","system":"` + system + `","day_seconds":3600,"day_seconds_source":"config"}`
		}
	}
	if err := os.WriteFile(filepath.Join(baseDir, "manifest.json"), []byte(manJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(filepath.Join(baseDir, "graphs"), 0o755); err != nil {
		t.Fatal(err)
	}
	summaryCSV := "run_id,system,n_observed,list_interval_s,storage_class,first_lo_s,first_hi_s,all_lo_s,all_hi_s,ramp_min_s,ramp_max_s,rate_min_obj_s,rate_max_obj_s,settle_status\n" +
		runID + "," + system + ",100,10,COLD,0.000,20.000,10.000,30.000,0.000,30.000,3.333,,SETTLED\n" +
		runID + "," + system + ",100,10,GLACIER,10.000,30.000,20.000,50.000,0.000,40.000,2.500,,SETTLED\n"
	if err := os.WriteFile(filepath.Join(baseDir, "graphs", "settle_summary.csv"), []byte(summaryCSV), 0o644); err != nil {
		t.Fatal(err)
	}
}

// U-L-14: Test compare subcommand covering:
// 1. Two matching evidences -> compare.csv concatenates rows A then B, compare.json valid.
// 2. Mismatch on object_count and day_seconds -> exit 1, error lists both fields, out not created.
// 3. Missing settle_summary.csv -> exit 2.
// 4. --out not empty -> exit 2.
// 5. Only one --evidence -> exit 2.
func TestUL14_CompareSubcommand(t *testing.T) {
	// 1. Matching evidence A and B
	t.Run("matching_evidences", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if err != nil || code != 0 {
			t.Fatalf("expected code 0, err nil, got code=%d, err=%v", code, err)
		}

		// Verify compare.csv
		fCSV, err := os.Open(filepath.Join(outDir, "compare.csv"))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(fCSV).ReadAll()
		fCSV.Close()
		if err != nil {
			t.Fatal(err)
		}

		// Header + 2 rows from A + 2 rows from B = 5 rows
		if len(rows) != 5 {
			t.Fatalf("expected 5 rows in compare.csv, got %d", len(rows))
		}
		if rows[1][0] != "RUN_A" || rows[2][0] != "RUN_A" {
			t.Errorf("expected rows 1 and 2 to be RUN_A, got %v and %v", rows[1][0], rows[2][0])
		}
		if rows[3][0] != "RUN_B" || rows[4][0] != "RUN_B" {
			t.Errorf("expected rows 3 and 4 to be RUN_B, got %v and %v", rows[3][0], rows[4][0])
		}

		// Verify compare.json
		jBytes, err := os.ReadFile(filepath.Join(outDir, "compare.json"))
		if err != nil {
			t.Fatal(err)
		}
		var out CompareOutput
		if err := json.Unmarshal(jBytes, &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Runs) != 2 {
			t.Fatalf("expected 2 runs in compare.json, got %d", len(out.Runs))
		}
		if out.Runs[0].RunID != "RUN_A" || out.Runs[1].RunID != "RUN_B" {
			t.Errorf("run IDs mismatch: %v", out.Runs)
		}
		if out.CheckedFields.TargetStorageClass != "GLACIER" {
			t.Errorf("target_storage_class mismatch: %v", out.CheckedFields.TargetStorageClass)
		}
	})

	// 2. Mismatched object_count and day_seconds
	t.Run("mismatched_fields_fails_code_1_no_out", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 200, 3600)

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 1 {
			t.Fatalf("expected exit code 1, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		errMsg := err.Error()
		if !strings.Contains(errMsg, "object_count") {
			t.Errorf("expected error to mention object_count, got: %s", errMsg)
		}
		if !strings.Contains(errMsg, "day_seconds") {
			t.Errorf("expected error to mention day_seconds, got: %s", errMsg)
		}

		// Out dir must NOT exist
		if _, err := os.Stat(outDir); !os.IsNotExist(err) {
			t.Errorf("outDir %s should not exist, but does", outDir)
		}
	})

	// 3. Missing settle_summary.csv -> exit 2
	t.Run("missing_settle_summary_fails_code_2", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)
		if err := os.Remove(filepath.Join(dirB, "graphs", "settle_summary.csv")); err != nil {
			t.Fatal(err)
		}

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 2 {
			t.Fatalf("expected exit code 2, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	// 4. Non-empty outDir -> exit 2
	t.Run("non_empty_out_fails_code_2", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

		if err := os.MkdirAll(outDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(outDir, "existing.txt"), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 2 {
			t.Fatalf("expected exit code 2, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	// 5. Only one evidence dir -> exit 2
	t.Run("single_evidence_fails_code_2", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)

		code, err := RunCompare([]string{dirA}, outDir)
		if code != 2 {
			t.Fatalf("expected exit code 2, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}
