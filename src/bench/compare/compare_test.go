// SPDX-License-Identifier: LGPL-2.1-or-later

package compare

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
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
	cfgJSON := fmt.Sprintf(`{"system":%q,"object_count":%d,"object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}`+"\n", system, count)
	if err := os.WriteFile(filepath.Join(baseDir, "config", "bench.json"), []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	manJSON := fmt.Sprintf(`{"run_id":%q,"system":%q,"day_seconds":%d,"day_seconds_source":"config"}`+"\n", runID, system, daySeconds)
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

// U-L-21: compare: Two valid evidence directories, then:
// each field of the §3.5 table missing in one run, and object_count missing in both runs;
// config/bench.json has broken JSON; settle_summary.csv has only a header
// -> exit 1; stderr names field + path (when both are missing it names both paths); --out is not created;
// day_seconds_source missing in both runs -> exit 0, compare.json has "unknown"
func TestUL21_CompareMetadataValidation(t *testing.T) {
	type failureCase struct {
		name          string
		mutateA       func(dirA string)
		mutateB       func(dirB string)
		expectedField string
		expectedPaths []string
	}

	failureCases := []failureCase{
		{
			name: "missing_object_count_in_run_a",
			mutateA: func(dirA string) {
				cfgJSON := `{"system":"agent","object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			expectedField: "object_count",
			expectedPaths: []string{filepath.Join("run_a", "config", "bench.json")},
		},
		{
			name: "missing_object_size_in_run_a",
			mutateA: func(dirA string) {
				cfgJSON := `{"system":"agent","object_count":100,"storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			expectedField: "object_size",
			expectedPaths: []string{filepath.Join("run_a", "config", "bench.json")},
		},
		{
			name: "missing_storage_classes_in_run_a",
			mutateA: func(dirA string) {
				cfgJSON := `{"system":"agent","object_count":100,"object_size":"64KiB","target_storage_class":"GLACIER","list_interval_s":10}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			expectedField: "storage_classes",
			expectedPaths: []string{filepath.Join("run_a", "config", "bench.json")},
		},
		{
			name: "missing_target_storage_class_in_run_a",
			mutateA: func(dirA string) {
				cfgJSON := `{"system":"agent","object_count":100,"object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"list_interval_s":10}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			expectedField: "target_storage_class",
			expectedPaths: []string{filepath.Join("run_a", "config", "bench.json")},
		},
		{
			name: "missing_list_interval_s_in_run_a",
			mutateA: func(dirA string) {
				cfgJSON := `{"system":"agent","object_count":100,"object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER"}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			expectedField: "list_interval_s",
			expectedPaths: []string{filepath.Join("run_a", "config", "bench.json")},
		},
		{
			name: "missing_run_id_in_run_a",
			mutateA: func(dirA string) {
				manJSON := `{"system":"agent","day_seconds":86400,"day_seconds_source":"config"}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "manifest.json"), []byte(manJSON), 0o644)
			},
			expectedField: "run_id",
			expectedPaths: []string{filepath.Join("run_a", "manifest.json")},
		},
		{
			name: "missing_day_seconds_in_run_a",
			mutateA: func(dirA string) {
				manJSON := `{"run_id":"RUN_A","system":"agent","day_seconds_source":"config"}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "manifest.json"), []byte(manJSON), 0o644)
			},
			expectedField: "day_seconds",
			expectedPaths: []string{filepath.Join("run_a", "manifest.json")},
		},
		{
			name: "missing_object_count_in_both_runs",
			mutateA: func(dirA string) {
				cfgJSON := `{"system":"agent","object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}` + "\n"
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			mutateB: func(dirB string) {
				cfgJSON := `{"system":"lifecycle","object_size":"64KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}` + "\n"
				_ = os.WriteFile(filepath.Join(dirB, "config", "bench.json"), []byte(cfgJSON), 0o644)
			},
			expectedField: "object_count",
			expectedPaths: []string{
				filepath.Join("run_a", "config", "bench.json"),
				filepath.Join("run_b", "config", "bench.json"),
			},
		},
		{
			name: "corrupt_json_in_config",
			mutateA: func(dirA string) {
				_ = os.WriteFile(filepath.Join(dirA, "config", "bench.json"), []byte("{corrupt-json"), 0o644)
			},
			expectedField: "failed to parse",
			expectedPaths: []string{filepath.Join("run_a", "config", "bench.json")},
		},
		{
			name: "settle_summary_only_header",
			mutateA: func(dirA string) {
				_ = os.WriteFile(filepath.Join(dirA, "graphs", "settle_summary.csv"), []byte("run_id,system,n_observed\n"), 0o644)
			},
			expectedField: "must have header and at least 1 data row",
			expectedPaths: []string{filepath.Join("run_a", "graphs", "settle_summary.csv")},
		},
	}

	for _, tc := range failureCases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := t.TempDir()
			dirA := filepath.Join(tempDir, "run_a")
			dirB := filepath.Join(tempDir, "run_b")
			outDir := filepath.Join(tempDir, "compare_out")

			setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
			setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

			if tc.mutateA != nil {
				tc.mutateA(dirA)
			}
			if tc.mutateB != nil {
				tc.mutateB(dirB)
			}

			code, err := RunCompare([]string{dirA, dirB}, outDir)
			if code != 1 {
				t.Fatalf("expected code 1, got code=%d, err=%v", code, err)
			}
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			errMsg := err.Error()
			if !strings.Contains(errMsg, tc.expectedField) {
				t.Errorf("expected error to contain %q, got: %s", tc.expectedField, errMsg)
			}
			for _, p := range tc.expectedPaths {
				if !strings.Contains(errMsg, p) {
					t.Errorf("expected error to contain path %q, got: %s", p, errMsg)
				}
			}
			if _, statErr := os.Stat(outDir); statErr == nil {
				t.Errorf("outDir %s should not have been created", outDir)
			}
		})
	}

	// Missing day_seconds_source in both runs -> exit 0, compare.json has "unknown"
	t.Run("missing_day_seconds_source_defaults_unknown", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

		// Overwrite manifest without day_seconds_source
		_ = os.WriteFile(filepath.Join(dirA, "manifest.json"), []byte(`{"run_id":"RUN_A","system":"agent","day_seconds":86400}`+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(dirB, "manifest.json"), []byte(`{"run_id":"RUN_B","system":"lifecycle","day_seconds":86400}`+"\n"), 0o644)

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 0 || err != nil {
			t.Fatalf("expected code 0, err nil, got code=%d, err=%v", code, err)
		}

		jBytes, err := os.ReadFile(filepath.Join(outDir, "compare.json"))
		if err != nil {
			t.Fatal(err)
		}
		var out CompareOutput
		if err := json.Unmarshal(jBytes, &out); err != nil {
			t.Fatal(err)
		}
		if out.Runs[0].DaySecondsSource != "unknown" || out.Runs[1].DaySecondsSource != "unknown" {
			t.Errorf("expected day_seconds_source to be 'unknown', got %q and %q",
				out.Runs[0].DaySecondsSource, out.Runs[1].DaySecondsSource)
		}
	})
}

// U-L-22: compare: Inject a rename error at the commit point:
// with --out (a) not existing yet, (b) an empty directory;
// (c) inject an error removing the temp directory on the error path
// -> exit 1; (a) --out does not exist; (b) --out exists, empty; in no case does --out contain only compare.csv;
// (c) stderr names the path of the leftover temp directory
func TestUL22_CompareAtomicPublish(t *testing.T) {
	origRename := rename
	origRemoveAll := removeAll
	defer func() {
		rename = origRename
		removeAll = origRemoveAll
	}()

	// Case (a): outDir does not exist initially, commit rename fails
	t.Run("out_not_exist_commit_fails", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

		rename = func(oldpath, newpath string) error {
			if strings.Contains(oldpath, ".tmp-") && newpath == outDir {
				return errors.New("injected commit rename failure")
			}
			return origRename(oldpath, newpath)
		}

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 1 {
			t.Fatalf("expected code 1, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if _, statErr := os.Stat(outDir); statErr == nil {
			t.Errorf("outDir %s should not exist after failed commit", outDir)
		}
	})

	// Case (b): outDir exists as empty directory initially, commit rename fails -> restored empty
	t.Run("out_exists_empty_commit_fails_restored", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

		if err := os.MkdirAll(outDir, 0o755); err != nil {
			t.Fatal(err)
		}

		rename = func(oldpath, newpath string) error {
			if strings.Contains(oldpath, ".tmp-") && newpath == outDir {
				return errors.New("injected commit rename failure")
			}
			return origRename(oldpath, newpath)
		}

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 1 {
			t.Fatalf("expected code 1, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}

		entries, readErr := os.ReadDir(outDir)
		if readErr != nil {
			t.Fatalf("failed to read outDir: %v", readErr)
		}
		if len(entries) != 0 {
			t.Errorf("expected outDir to remain empty, found %d entries", len(entries))
		}
	})

	// Case (c): Commit fails AND removing tmp directory on error path fails -> err mentions tmp directory path
	t.Run("cleanup_tmp_fails_mentions_path", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		outDir := filepath.Join(tempDir, "compare_out")

		setupEvidenceDir(t, dirA, "RUN_A", "agent", 100, 86400)
		setupEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 86400)

		rename = func(oldpath, newpath string) error {
			if strings.Contains(oldpath, ".tmp-") && newpath == outDir {
				return errors.New("injected commit rename failure")
			}
			return origRename(oldpath, newpath)
		}
		removeAll = func(path string) error {
			if strings.Contains(path, ".tmp-") {
				return errors.New("injected removeAll failure")
			}
			return origRemoveAll(path)
		}

		code, err := RunCompare([]string{dirA, dirB}, outDir)
		if code != 1 {
			t.Fatalf("expected code 1, got %d", code)
		}
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !strings.Contains(err.Error(), ".tmp-") {
			t.Errorf("expected error to mention leftover tmp dir path (.tmp-), got: %v", err)
		}
	})
}
