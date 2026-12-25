// SPDX-License-Identifier: LGPL-2.1-or-later

package export

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func setupEvidenceFixture(t *testing.T, baseDir string) {
	t.Helper()
	// 0. manifest.json
	_ = os.WriteFile(filepath.Join(baseDir, "manifest.json"), []byte(
		`{"run_id":"20261008T120000Z","system":"agent","n_observed":100}`+"\n",
	), 0o644)

	// 1. config/bench.json
	_ = os.MkdirAll(filepath.Join(baseDir, "config"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "config", "bench.json"), []byte(
		`{"system":"agent","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":1}`+"\n",
	), 0o644)

	// 2. phases.jsonl with put start at 12:00:00Z
	_ = os.WriteFile(filepath.Join(baseDir, "phases.jsonl"), []byte(
		`{"phase":"put","event":"start","ts":"2026-10-08T12:00:00Z"}`+"\n"+
			`{"phase":"put","event":"end","ts":"2026-10-08T12:01:00Z","status":"OK"}`+"\n"+
			`{"phase":"settle","event":"start","ts":"2026-10-08T12:01:00Z"}`+"\n"+
			`{"phase":"settle","event":"end","ts":"2026-10-08T12:02:00Z","status":"SETTLED"}`+"\n",
	), 0o644)

	// 3. warp/put/listing.json (phase "put") at 12:00:30Z (t_s = 30.000)
	_ = os.MkdirAll(filepath.Join(baseDir, "warp", "put"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "put", "listing.json"), []byte(
		`{"ts_start":"2026-10-08T12:00:30Z","ts_end":"2026-10-08T12:00:32Z","total":100,"classes":{"STANDARD":100}}`+"\n",
	), 0o644)

	// 4. wait/settle/listing.jsonl at 12:01:30Z (t_s = 90.000)
	_ = os.MkdirAll(filepath.Join(baseDir, "wait", "settle"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "settle", "listing.jsonl"), []byte(
		`{"ts_start":"2026-10-08T12:01:30Z","ts_end":"2026-10-08T12:01:32Z","total":100,"classes":{"GLACIER":100}}`+"\n",
	), 0o644)

	// 5. prometheus: status.json and pool_objects.json
	_ = os.MkdirAll(filepath.Join(baseDir, "prometheus"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "prometheus", "status.json"), []byte(
		`[{"id":"pool_objects","status":"OK","reason":""},{"id":"node_disk_read_bytes","status":"OK","reason":""}]`+"\n",
	), 0o644)

	// Epoch 1791460815.123 corresponds to 2026-10-08T12:00:15.123Z (t_s = 15.123)
	// Two series unsorted to verify sorting: pool_id="2" before pool_id="1"
	_ = os.WriteFile(filepath.Join(baseDir, "prometheus", "pool_objects.json"), []byte(
		`{"status":"success","data":{"resultType":"matrix","result":[`+
			`{"metric":{"job":"ceph","pool_id":"2"},"values":[[1791460815.123,"200"]]},`+
			`{"metric":{"job":"ceph","pool_id":"1"},"values":[[1791460815.123,"100"]]}`+
			`]}}`,
	), 0o644)

	// 6. component logs: includes a corrupt line on line 2 for unparsable test
	_ = os.MkdirAll(filepath.Join(baseDir, "logs", "rgw-1"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "logs", "rgw-1", "rgw-tiering-agent.stdout.log"), []byte(
		`2026-10-08T12:01:30.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyA","stats":{"queue":5},"tags":["t1","t2"]}`+"\n"+
			`this is a bad unparsable line without timestamp`+"\n"+
			`2026-10-08T12:01:40.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyB","stats":{"queue":2},"extra":"val"}`+"\n",
	), 0o644)
}

// U-17: export | Complete evidence fixture: each §4.9 file has its header in the right order;
// assert concrete values: t_s of one listing line and one prom line computed by hand;
// a class without objects gives count=0; the put phase comes from listing.json;
// prom series are sorted correctly; prom timestamp 1700000000.123 keeps .123;
// component CSV is flattened with the right set of columns; unparsable.csv has the right file/line of the broken line.
func TestU17_ExportOutputAndHeaders(t *testing.T) {
	tmpDir := t.TempDir()
	setupEvidenceFixture(t, tmpDir)

	// FIX_v3 U-17: add prometheus/buildinfo.json and a non-JSON file prometheus/zzz.json
	_ = os.WriteFile(filepath.Join(tmpDir, "prometheus", "buildinfo.json"), []byte(`{"version":"2.45.0"}`), 0o644)
	_ = os.WriteFile(filepath.Join(tmpDir, "prometheus", "zzz.json"), []byte(`not-json-content`), 0o644)

	outDir := filepath.Join(tmpDir, "graphs")
	if err := ExportRun(tmpDir, outDir); err != nil {
		t.Fatalf("ExportRun failed: %v", err)
	}

	// 1. Verify headers
	expectedHeaders := map[string][]string{
		"phases.csv":            {"ts", "t_s", "phase", "event", "status", "name"},
		"listing.csv":           {"ts_start", "ts_end", "t_s", "phase", "storage_class", "count"},
		"unparsable.csv":        {"file", "line_no"},
		"prom/_status.csv":      {"query_id", "status", "reason"},
		"prom/pool_objects.csv": {"ts", "t_s", "series", "value"},
	}

	for fileName, expHeader := range expectedHeaders {
		fPath := filepath.Join(outDir, fileName)
		f, err := os.Open(fPath)
		if err != nil {
			t.Fatalf("expected file %s not found: %v", fileName, err)
		}
		r := csv.NewReader(f)
		header, err := r.Read()
		_ = f.Close()
		if err != nil {
			t.Fatalf("failed to read header for %s: %v", fileName, err)
		}
		if strings.Join(header, ",") != strings.Join(expHeader, ",") {
			t.Errorf("%s header mismatch: got %v, want %v", fileName, header, expHeader)
		}
	}

	// 2. Listing checks: hand-calculated t_s, count=0 for classes without objects, phase put from listing.json
	fList, err := os.Open(filepath.Join(outDir, "listing.csv"))
	if err != nil {
		t.Fatal(err)
	}
	rList := csv.NewReader(fList)
	listRows, err := rList.ReadAll()
	_ = fList.Close()
	if err != nil {
		t.Fatal(err)
	}

	// Header is listRows[0]
	// listRows contains put rows and settle rows
	foundPut := false
	foundSettleHandCalculated := false
	foundZeroCountCold := false
	foundZeroCountStandardInSettle := false

	for _, row := range listRows[1:] {
		// ts_start, ts_end, t_s, phase, storage_class, count
		phase := row[3]
		sc := row[4]
		count := row[5]
		tsSec := row[2]

		if phase == "put" {
			foundPut = true
			if sc == "STANDARD" && count != "100" {
				t.Errorf("expected count 100 for STANDARD in put, got %s", count)
			}
			if sc == "GLACIER" && count != "0" {
				t.Errorf("expected count 0 for GLACIER in put, got %s", count)
			}
		}

		if phase == "settle" {
			// Hand-calculated t_s: 12:01:30 - 12:00:00 = 90.000s
			if tsSec == "90.000" {
				foundSettleHandCalculated = true
			}
			if sc == "COLD" && count == "0" {
				foundZeroCountCold = true
			}
			if sc == "STANDARD" && count == "0" {
				foundZeroCountStandardInSettle = true
			}
			if sc == "GLACIER" && count != "100" {
				t.Errorf("expected count 100 for GLACIER in settle, got %s", count)
			}
		}
	}

	if !foundPut {
		t.Errorf("phase put rows from listing.json not found in listing.csv")
	}
	if !foundSettleHandCalculated {
		t.Errorf("hand-calculated listing t_s 90.000 not found")
	}
	if !foundZeroCountCold || !foundZeroCountStandardInSettle {
		t.Errorf("storage classes without objects must have count=0, got coldZero=%v, stdZero=%v", foundZeroCountCold, foundZeroCountStandardInSettle)
	}

	// 3. Prometheus checks:
	// hand-calculated t_s (15.123), timestamp retains .123, series sorted (pool_id=1 before pool_id=2)
	fProm, err := os.Open(filepath.Join(outDir, "prom", "pool_objects.csv"))
	if err != nil {
		t.Fatal(err)
	}
	rProm := csv.NewReader(fProm)
	promRows, err := rProm.ReadAll()
	_ = fProm.Close()
	if err != nil {
		t.Fatal(err)
	}

	// Header: ts, t_s, series, value
	if len(promRows) < 3 {
		t.Fatalf("expected at least 2 data rows in prom csv, got %d", len(promRows))
	}
	row1 := promRows[1]
	row2 := promRows[2]

	// Check hand-calculated t_s = 15.123
	if row1[1] != "15.123" {
		t.Errorf("hand-calculated prom t_s expected 15.123, got %s", row1[1])
	}
	// Check timestamp retains .123
	if !strings.Contains(row1[0], ".123") {
		t.Errorf("prom ts expected to retain .123, got %s", row1[0])
	}
	// Check series sorted: pool_id=1 before pool_id=2
	if !strings.Contains(row1[2], "pool_id=1") || !strings.Contains(row2[2], "pool_id=2") {
		t.Errorf("prom series expected to be sorted, got row1=%s row2=%s", row1[2], row2[2])
	}

	// 4. Component CSV checks:
	compPath := filepath.Join(outDir, "components", "agent__rgw-1__job.csv")
	fComp, err := os.Open(compPath)
	if err != nil {
		t.Fatalf("component CSV not found: %v", err)
	}
	rComp := csv.NewReader(fComp)
	compHeader, _ := rComp.Read()
	compDataRows, _ := rComp.ReadAll()
	_ = fComp.Close()

	expCompHeader := []string{"ts", "t_s", "event", "extra", "key_hex", "result", "stats.queue", "tags", "target"}
	if strings.Join(compHeader, ",") != strings.Join(expCompHeader, ",") {
		t.Errorf("component header mismatch: got %v, want %v", compHeader, expCompHeader)
	}
	if len(compDataRows) != 2 {
		t.Errorf("expected 2 valid parsed component rows, got %d", len(compDataRows))
	}

	// 5. unparsable.csv checks:
	fUnp, err := os.Open(filepath.Join(outDir, "unparsable.csv"))
	if err != nil {
		t.Fatal(err)
	}
	rUnp := csv.NewReader(fUnp)
	unpRows, err := rUnp.ReadAll()
	_ = fUnp.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(unpRows) != 2 { // header + 1 bad line
		t.Fatalf("expected 1 unparsable entry in unparsable.csv, got %d rows", len(unpRows))
	}
	if unpRows[1][0] != "logs/rgw-1/rgw-tiering-agent.stdout.log" || unpRows[1][1] != "2" {
		t.Errorf("unparsable row mismatch: got %v, want [logs/rgw-1/rgw-tiering-agent.stdout.log, 2]", unpRows[1])
	}

	// 6. FIX_v3: verify no prom/buildinfo.csv and no prom/zzz.csv
	if _, err := os.Stat(filepath.Join(outDir, "prom", "buildinfo.csv")); !os.IsNotExist(err) {
		t.Errorf("prom/buildinfo.csv should NOT exist, but does")
	}
	if _, err := os.Stat(filepath.Join(outDir, "prom", "zzz.csv")); !os.IsNotExist(err) {
		t.Errorf("prom/zzz.csv should NOT exist, but does")
	}
	if _, err := os.Stat(filepath.Join(outDir, "prom", "pool_objects.csv")); err != nil {
		t.Errorf("prom/pool_objects.csv expected to exist: %v", err)
	}
}

// U-18: export | Run twice → every file is byte-identical;
// missing start put → exit 1;
// broken line in the middle of listing.jsonl → exit 1 with the file name and line number;
// a JSON log line > 64 KiB goes into the CSV in full;
// output directory is not writable → exit 1;
// missing wait/resettle/ → SCHEMA.md has MISSING: wait/resettle/listing.jsonl, exit 0.
func TestU18_ExportValidationAndErrors(t *testing.T) {
	// 1. Run twice → every file is byte-identical
	t.Run("byte_identical", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		out1 := filepath.Join(tmpDir, "graphs1")
		out2 := filepath.Join(tmpDir, "graphs2")

		if err := ExportRun(tmpDir, out1); err != nil {
			t.Fatalf("run 1 failed: %v", err)
		}
		if err := ExportRun(tmpDir, out2); err != nil {
			t.Fatalf("run 2 failed: %v", err)
		}

		err := filepath.Walk(out1, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() {
				return nil
			}
			rel, _ := filepath.Rel(out1, path)
			b1, _ := os.ReadFile(path)
			b2, err := os.ReadFile(filepath.Join(out2, rel))
			if err != nil {
				return fmt.Errorf("file %s missing in out2: %w", rel, err)
			}
			if !bytes.Equal(b1, b2) {
				return fmt.Errorf("file %s is not byte-identical", rel)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})

	// 2. Missing start put → exit 1
	t.Run("missing_put_start", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		// Overwrite phases.jsonl without put start
		_ = os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(
			`{"phase":"settle","event":"start","ts":"2026-10-08T12:01:00Z"}`+"\n",
		), 0o644)

		err := ExportRun(tmpDir, filepath.Join(tmpDir, "graphs"))
		if err == nil {
			t.Fatalf("expected error when phase 'put' start is missing")
		}
		if !strings.Contains(err.Error(), "missing start event for phase 'put'") {
			t.Errorf("expected error message to mention missing start event for put, got: %v", err)
		}
	})

	// 3. Broken line in the middle of listing.jsonl → exit 1 with the file name and line number
	t.Run("corrupt_listing_line", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		// Inject bad JSON on line 2
		_ = os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte(
			`{"ts_start":"2026-10-08T12:01:30Z","ts_end":"2026-10-08T12:01:32Z","total":100,"classes":{"GLACIER":100}}`+"\n"+
				`corrupt json line here`+"\n",
		), 0o644)

		err := ExportRun(tmpDir, filepath.Join(tmpDir, "graphs"))
		if err == nil {
			t.Fatalf("expected error on corrupt listing.jsonl line")
		}
		if !strings.Contains(err.Error(), "listing.jsonl:2") {
			t.Errorf("expected error message to contain filename and line number 'listing.jsonl:2', got: %v", err)
		}
	})

	// 4. A JSON log line > 64 KiB goes into the CSV in full
	t.Run("large_log_line", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		// Write a 70 KiB JSON log line
		largeVal := strings.Repeat("X", 70*1024)
		largeLog := fmt.Sprintf(`2026-10-08T12:01:50.000000000Z {"event":"job","result":"ok","big":"%s"}`+"\n", largeVal)
		_ = os.WriteFile(filepath.Join(tmpDir, "logs", "rgw-1", "rgw-tiering-agent.stdout.log"), []byte(largeLog), 0o644)

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun failed on >64 KiB line: %v", err)
		}

		compPath := filepath.Join(outDir, "components", "agent__rgw-1__job.csv")
		content, err := os.ReadFile(compPath)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(content), largeVal) {
			t.Errorf("large value of 70 KiB not found in exported component CSV")
		}
	})

	// 5. Output directory is not writable → exit 1
	t.Run("output_dir_unwritable", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		unwritableDir := filepath.Join(tmpDir, "unwritable")
		_ = os.MkdirAll(unwritableDir, 0o555) // Read-only dir

		err := ExportRun(tmpDir, filepath.Join(unwritableDir, "sub"))
		if err == nil {
			t.Fatalf("expected error when output directory cannot be written")
		}
	})

	// 6. Missing wait/resettle/ → SCHEMA.md has MISSING: wait/resettle/listing.jsonl, exit 0
	t.Run("missing_resettle", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		// Ensure wait/resettle does not exist
		_ = os.RemoveAll(filepath.Join(tmpDir, "wait", "resettle"))

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun should succeed with exit 0 when wait/resettle is missing, got: %v", err)
		}

		schemaBytes, err := os.ReadFile(filepath.Join(outDir, "SCHEMA.md"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(schemaBytes), "MISSING: wait/resettle/listing.jsonl") {
			t.Errorf("expected SCHEMA.md to contain 'MISSING: wait/resettle/listing.jsonl', got:\n%s", string(schemaBytes))
		}
	})

	// 7. warp/put/listing.json is a directory (read error) → exit 1, error names the path
	t.Run("warp_put_listing_is_dir", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		_ = os.Remove(filepath.Join(tmpDir, "warp", "put", "listing.json"))
		_ = os.Mkdir(filepath.Join(tmpDir, "warp", "put", "listing.json"), 0o755)

		err := ExportRun(tmpDir, filepath.Join(tmpDir, "graphs"))
		if err == nil {
			t.Fatalf("expected error when warp/put/listing.json is a directory")
		}
		if !strings.Contains(err.Error(), filepath.Join("warp", "put", "listing.json")) {
			t.Errorf("expected error to mention 'warp/put/listing.json', got: %v", err)
		}
	})

	// 8. prometheus/status.json is a directory → exit 1
	t.Run("prom_status_is_dir", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		_ = os.Remove(filepath.Join(tmpDir, "prometheus", "status.json"))
		_ = os.Mkdir(filepath.Join(tmpDir, "prometheus", "status.json"), 0o755)

		err := ExportRun(tmpDir, filepath.Join(tmpDir, "graphs"))
		if err == nil {
			t.Fatalf("expected error when prometheus/status.json is a directory")
		}
		if !strings.Contains(err.Error(), filepath.Join("prometheus", "status.json")) {
			t.Errorf("expected error to mention 'prometheus/status.json', got: %v", err)
		}
	})

	// 9. config/bench.json missing but bench.json exists at the root → exit 1
	t.Run("missing_config_bench_json_root_fallback", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		_ = os.RemoveAll(filepath.Join(tmpDir, "config"))
		_ = os.WriteFile(filepath.Join(tmpDir, "bench.json"), []byte(
			`{"storage_classes":["STANDARD","COLD","GLACIER"]}`+"\n",
		), 0o644)

		err := ExportRun(tmpDir, filepath.Join(tmpDir, "graphs"))
		if err == nil {
			t.Fatalf("expected error when config/bench.json is missing even if root bench.json exists")
		}
	})

	// 10. export OK, change one query's evidence to SKIPPED → export again → prom/<id>.csv is gone
	t.Run("stale_prom_query_removed", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("first export failed: %v", err)
		}

		poolObjCsv := filepath.Join(outDir, "prom", "pool_objects.csv")
		if _, err := os.Stat(poolObjCsv); err != nil {
			t.Fatalf("expected %s to exist after first export", poolObjCsv)
		}

		_ = os.WriteFile(filepath.Join(tmpDir, "prometheus", "pool_objects.json"), []byte(
			`{"status":"SKIPPED","reason":"query skipped"}`+"\n",
		), 0o644)

		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("second export failed: %v", err)
		}

		if _, err := os.Stat(poolObjCsv); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be removed after rerun with SKIPPED query, got stat err: %v", poolObjCsv, err)
		}
	})

	// 11. remove every line of an event group from the log → export again → that component CSV is gone
	t.Run("stale_component_event_removed", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("first export failed: %v", err)
		}

		compCsv := filepath.Join(outDir, "components", "agent__rgw-1__job.csv")
		if _, err := os.Stat(compCsv); err != nil {
			t.Fatalf("expected %s to exist after first export", compCsv)
		}

		// Delete all lines of job event group from log
		_ = os.WriteFile(filepath.Join(tmpDir, "logs", "rgw-1", "rgw-tiering-agent.stdout.log"), []byte(
			`2026-10-08T12:01:30.000000000Z {"event":"other","result":"committed"}`+"\n",
		), 0o644)

		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("second export failed: %v", err)
		}

		if _, err := os.Stat(compCsv); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be removed after rerun with event group deleted, got stat err: %v", compCsv, err)
		}
	})

	// 12. missing warp/put/listing.json → exit 0, SCHEMA.md has MISSING: warp/put/listing.json
	t.Run("missing_warp_put_listing", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		_ = os.Remove(filepath.Join(tmpDir, "warp", "put", "listing.json"))

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun should succeed with exit 0 when warp/put/listing.json is missing, got: %v", err)
		}

		schemaBytes, err := os.ReadFile(filepath.Join(outDir, "SCHEMA.md"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(schemaBytes), "MISSING: warp/put/listing.json") {
			t.Errorf("expected SCHEMA.md to contain 'MISSING: warp/put/listing.json', got:\n%s", string(schemaBytes))
		}
	})

	// 13. export fails midway → the old graphs/ directory is unchanged (compare sha256), no .tmp-* directory left
	t.Run("error_midway_preserves_old_output", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("first export failed: %v", err)
		}

		hashDir := func(dir string) map[string]string {
			hashes := make(map[string]string)
			_ = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
				if err != nil || info.IsDir() {
					return nil
				}
				rel, _ := filepath.Rel(dir, path)
				b, _ := os.ReadFile(path)
				h := sha256.Sum256(b)
				hashes[rel] = hex.EncodeToString(h[:])
				return nil
			})
			return hashes
		}

		hashesBefore := hashDir(outDir)

		// Inject an error midway (corrupt wait/settle/listing.jsonl)
		_ = os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte("corrupt-json\n"), 0o644)

		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected export error midway")
		}

		hashesAfter := hashDir(outDir)
		if len(hashesBefore) != len(hashesAfter) {
			t.Fatalf("file count mismatch before (%d) and after (%d)", len(hashesBefore), len(hashesAfter))
		}
		for f, h := range hashesBefore {
			if hashesAfter[f] != h {
				t.Fatalf("file %s sha256 changed after failed export", f)
			}
		}

		entries, err := os.ReadDir(tmpDir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.Contains(e.Name(), ".tmp-") {
				t.Fatalf("temporary directory %s was not cleaned up", e.Name())
			}
		}
	})

	// 14. FIX_v3: buildinfo.json is the HTML body of an HTTP 500 → exit 0
	t.Run("buildinfo_html_500_succeeds", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		_ = os.WriteFile(filepath.Join(tmpDir, "prometheus", "buildinfo.json"), []byte(`<html><body>500 Internal Server Error</body></html>`), 0o644)
		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun should succeed with HTML buildinfo, got: %v", err)
		}
	})

	// 15. FIX_v3: prometheus/ mode 0111 with a readable status.json and the registry query has a file → exit 0 and prom/<id>.csv of that query is generated (read by name, without listing the directory; non-root, root → t.Skip with a reason)
	t.Run("prometheus_dir_mode_0111", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("skipping mode 0111 test: running as root")
		}
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		promDir := filepath.Join(tmpDir, "prometheus")
		if err := os.Chmod(promDir, 0o111); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(promDir, 0o755)

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("ExportRun failed with mode 0111 prometheus dir: %v", err)
		}
		if _, err := os.Stat(filepath.Join(outDir, "prom", "pool_objects.csv")); err != nil {
			t.Errorf("expected prom/pool_objects.csv to be generated: %v", err)
		}
	})

	// 16. FIX_v3 Swap tests:
	hashDirHelper := func(dir string) map[string]string {
		hashes := make(map[string]string)
		_ = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() {
				return nil
			}
			rel, _ := filepath.Rel(dir, path)
			b, _ := os.ReadFile(path)
			h := sha256.Sum256(b)
			hashes[rel] = hex.EncodeToString(h[:])
			return nil
		})
		return hashes
	}

	checkNoTmpDirsHelper := func(t *testing.T, dir string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.Contains(e.Name(), ".tmp-") {
				t.Errorf("found leftover tmp directory: %s", e.Name())
			}
		}
	}

	t.Run("swap_error_rename_out_to_backup", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatal(err)
		}
		hashesBefore := hashDirHelper(outDir)

		oldRename := rename
		rename = func(oldPath, newPath string) error {
			if oldPath == outDir && strings.Contains(newPath, ".old-") {
				return errors.New("injected rename backup error")
			}
			return oldRename(oldPath, newPath)
		}
		t.Cleanup(func() { rename = oldRename })

		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected ExportRun to fail on backup rename error")
		}

		hashesAfter := hashDirHelper(outDir)
		for f, h := range hashesBefore {
			if hashesAfter[f] != h {
				t.Errorf("file %s changed after failed backup rename", f)
			}
		}
		checkNoTmpDirsHelper(t, tmpDir)
	})

	t.Run("swap_error_rename_tmp_to_out", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatal(err)
		}
		hashesBefore := hashDirHelper(outDir)

		oldRename := rename
		rename = func(oldPath, newPath string) error {
			if strings.Contains(oldPath, ".tmp-") && newPath == outDir {
				return errors.New("injected publish rename error")
			}
			return oldRename(oldPath, newPath)
		}
		t.Cleanup(func() { rename = oldRename })

		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected ExportRun to fail on publish rename error")
		}

		hashesAfter := hashDirHelper(outDir)
		for f, h := range hashesBefore {
			if hashesAfter[f] != h {
				t.Errorf("file %s changed after failed publish rename", f)
			}
		}
		checkNoTmpDirsHelper(t, tmpDir)
	})

	t.Run("swap_error_publish_and_restore_fails", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatal(err)
		}

		oldRename := rename
		rename = func(oldPath, newPath string) error {
			if strings.Contains(oldPath, ".tmp-") && newPath == outDir {
				return errors.New("injected publish rename error")
			}
			if strings.Contains(oldPath, ".old-") && newPath == outDir {
				return errors.New("injected restore backup error")
			}
			return oldRename(oldPath, newPath)
		}
		t.Cleanup(func() { rename = oldRename })

		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected ExportRun to fail when publish and restore both fail")
		}
		errStr := err.Error()
		if !strings.Contains(errStr, ".old-") || !strings.Contains(errStr, ".tmp-") {
			t.Errorf("expected error to mention both .old- and .tmp- paths, got: %s", errStr)
		}

		entries, _ := os.ReadDir(tmpDir)
		foundOld := false
		foundTmp := false
		for _, e := range entries {
			if strings.Contains(e.Name(), ".old-") {
				foundOld = true
			}
			if strings.Contains(e.Name(), ".tmp-") {
				foundTmp = true
			}
		}
		if !foundOld {
			t.Errorf("backup directory .old- was destroyed when restore failed!")
		}
		if !foundTmp {
			t.Errorf("tmp directory .tmp- was destroyed when restore failed!")
		}
	})

	t.Run("swap_error_clean_tmp_fails", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatal(err)
		}
		hashesBefore := hashDirHelper(outDir)

		// Cause a CSV export failure
		_ = os.WriteFile(filepath.Join(tmpDir, "wait", "settle", "listing.jsonl"), []byte("corrupt-json\n"), 0o644)

		calls := 0
		oldRemoveAll := removeAll
		removeAll = func(path string) error {
			if strings.Contains(path, ".tmp-") {
				calls++
				if calls > 1 {
					return errors.New("injected remove tmp error")
				}
			}
			return oldRemoveAll(path)
		}
		t.Cleanup(func() { removeAll = oldRemoveAll })

		err := ExportRun(tmpDir, outDir)
		if err == nil {
			t.Fatalf("expected ExportRun to fail")
		}
		if !strings.Contains(err.Error(), "failed to remove tmp directory") {
			t.Errorf("expected error to mention failed to remove tmp directory, got: %v", err)
		}
		hashesAfter := hashDirHelper(outDir)
		for f, h := range hashesBefore {
			if hashesAfter[f] != h {
				t.Errorf("old outDir modified on cleanTmp failure: %s", f)
			}
		}
	})

	t.Run("swap_cleanup_old_backup_fails_warns_and_exits_0", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)
		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatal(err)
		}

		oldRemoveAll := removeAll
		removeAll = func(path string) error {
			if strings.Contains(path, ".old-") {
				return errors.New("injected remove old error")
			}
			return oldRemoveAll(path)
		}
		t.Cleanup(func() { removeAll = oldRemoveAll })

		// Capture stderr
		origStderr := os.Stderr
		r, w, _ := os.Pipe()
		os.Stderr = w

		err := ExportRun(tmpDir, outDir)

		_ = w.Close()
		os.Stderr = origStderr
		var stderrBuf bytes.Buffer
		_, _ = io.Copy(&stderrBuf, r)
		_ = r.Close()

		if err != nil {
			t.Fatalf("expected exit 0 (nil error) when removing old backup fails after commit, got: %v", err)
		}

		stderrStr := strings.TrimSpace(stderrBuf.String())
		if !strings.HasPrefix(stderrStr, "warning: failed to remove") || !strings.Contains(stderrStr, ".old-") {
			t.Errorf("expected stderr to contain 'warning: failed to remove ... .old-', got:\n%s", stderrStr)
		}
	})
}

// U-L-13: export with empty logs/ directory: exit 0, no components/*.csv, unparsable.csv has only header.
func TestUL13_ExportEmptyLogs(t *testing.T) {
	tmpDir := t.TempDir()
	setupEvidenceFixture(t, tmpDir)

	// Clean out logs directory so it is completely empty
	logsDir := filepath.Join(tmpDir, "logs")
	if err := os.RemoveAll(logsDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(logsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	outDir := filepath.Join(tmpDir, "graphs")
	if err := ExportRun(tmpDir, outDir); err != nil {
		t.Fatalf("expected ExportRun to succeed with empty logs, got: %v", err)
	}

	// 1. Verify no components/*.csv files exist
	compMatches, err := filepath.Glob(filepath.Join(outDir, "components", "*.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if len(compMatches) != 0 {
		t.Errorf("expected 0 components/*.csv files, found: %v", compMatches)
	}

	// 2. Verify unparsable.csv exists and has only header
	unpData, err := os.ReadFile(filepath.Join(outDir, "unparsable.csv"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(unpData)), "\n")
	if len(lines) != 1 || lines[0] != "file,line_no" {
		t.Errorf("expected unparsable.csv to have only header 'file,line_no', got: %s", string(unpData))
	}
}

// U-L-20: export: Valid evidence, then in turn:
// each field of the §3.4 table missing (5 fields); list_interval_s is the string "10"; n_observed = 0; manifest missing system
// The first 7 cases: exit 1, stderr contains the field name and file path, the output directory is not created (and an existing --out keeps its sha256);
// missing system: exit 0, column system = unknown
func TestUL20_ExportMetadataValidation(t *testing.T) {
	fileSHA256 := func(t *testing.T, path string) string {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("failed to read %s: %v", path, err)
		}
		h := sha256.Sum256(data)
		return hex.EncodeToString(h[:])
	}

	type failureCase struct {
		name          string
		cfgJSON       string // non-empty overrides config/bench.json
		manifestJSON  string // non-empty overrides manifest.json
		expectedField string
		expectedPath  string // "config/bench.json" or "manifest.json"
	}

	failureCases := []failureCase{
		{
			name:          "missing_storage_classes",
			cfgJSON:       `{"system":"agent","target_storage_class":"GLACIER","list_interval_s":1}` + "\n",
			expectedField: "storage_classes",
			expectedPath:  filepath.Join("config", "bench.json"),
		},
		{
			name:          "missing_target_storage_class",
			cfgJSON:       `{"system":"agent","storage_classes":["STANDARD","COLD","GLACIER"],"list_interval_s":1}` + "\n",
			expectedField: "target_storage_class",
			expectedPath:  filepath.Join("config", "bench.json"),
		},
		{
			name:          "missing_list_interval_s",
			cfgJSON:       `{"system":"agent","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER"}` + "\n",
			expectedField: "list_interval_s",
			expectedPath:  filepath.Join("config", "bench.json"),
		},
		{
			name:          "missing_run_id",
			manifestJSON:  `{"system":"agent","n_observed":100}` + "\n",
			expectedField: "run_id",
			expectedPath:  "manifest.json",
		},
		{
			name:          "missing_n_observed",
			manifestJSON:  `{"run_id":"20261008T120000Z","system":"agent"}` + "\n",
			expectedField: "n_observed",
			expectedPath:  "manifest.json",
		},
		{
			name:          "list_interval_s_as_string",
			cfgJSON:       `{"system":"agent","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":"10"}` + "\n",
			expectedField: "list_interval_s",
			expectedPath:  filepath.Join("config", "bench.json"),
		},
		{
			name:          "n_observed_zero",
			manifestJSON:  `{"run_id":"20261008T120000Z","system":"agent","n_observed":0}` + "\n",
			expectedField: "n_observed",
			expectedPath:  "manifest.json",
		},
	}

	for _, tc := range failureCases {
		t.Run(tc.name, func(t *testing.T) {
			// Subtest A: outDir does not exist -> must not be created
			t.Run("out_not_created", func(t *testing.T) {
				tmpDir := t.TempDir()
				setupEvidenceFixture(t, tmpDir)

				if tc.cfgJSON != "" {
					if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(tc.cfgJSON), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				if tc.manifestJSON != "" {
					if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(tc.manifestJSON), 0o644); err != nil {
						t.Fatal(err)
					}
				}

				outDir := filepath.Join(tmpDir, "nonexistent-out")
				err := ExportRun(tmpDir, outDir)
				if err == nil {
					t.Fatalf("expected ExportRun to fail on %s, got nil", tc.name)
				}
				if !strings.Contains(err.Error(), tc.expectedField) {
					t.Errorf("expected error to contain field %q, got: %v", tc.expectedField, err)
				}
				if !strings.Contains(err.Error(), tc.expectedPath) {
					t.Errorf("expected error to contain path %q, got: %v", tc.expectedPath, err)
				}
				if _, statErr := os.Stat(outDir); statErr == nil {
					t.Errorf("output directory %s must NOT be created on failure", outDir)
				}
			})

			// Subtest B: outDir already exists -> content sha256 preserved
			t.Run("existing_out_preserved", func(t *testing.T) {
				tmpDir := t.TempDir()
				setupEvidenceFixture(t, tmpDir)

				if tc.cfgJSON != "" {
					if err := os.WriteFile(filepath.Join(tmpDir, "config", "bench.json"), []byte(tc.cfgJSON), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				if tc.manifestJSON != "" {
					if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(tc.manifestJSON), 0o644); err != nil {
						t.Fatal(err)
					}
				}

				outDir := filepath.Join(tmpDir, "existing-out")
				if err := os.MkdirAll(outDir, 0o755); err != nil {
					t.Fatal(err)
				}
				dummyFile := filepath.Join(outDir, "dummy.txt")
				if err := os.WriteFile(dummyFile, []byte("precious-data-do-not-delete"), 0o644); err != nil {
					t.Fatal(err)
				}
				shaBefore := fileSHA256(t, dummyFile)

				err := ExportRun(tmpDir, outDir)
				if err == nil {
					t.Fatalf("expected ExportRun to fail on %s, got nil", tc.name)
				}
				if !strings.Contains(err.Error(), tc.expectedField) {
					t.Errorf("expected error to contain field %q, got: %v", tc.expectedField, err)
				}
				if !strings.Contains(err.Error(), tc.expectedPath) {
					t.Errorf("expected error to contain path %q, got: %v", tc.expectedPath, err)
				}

				shaAfter := fileSHA256(t, dummyFile)
				if shaBefore != shaAfter {
					t.Errorf("pre-existing file sha256 modified: before=%s, after=%s", shaBefore, shaAfter)
				}
			})
		})
	}

	// 8. Manifest missing system -> exit 0, settle_summary.csv has system = unknown
	t.Run("missing_system_defaults_to_unknown", func(t *testing.T) {
		tmpDir := t.TempDir()
		setupEvidenceFixture(t, tmpDir)

		manifestJSON := `{"run_id":"RUN_SYS_OPT","n_observed":100}` + "\n"
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(manifestJSON), 0o644); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(tmpDir, "graphs")
		if err := ExportRun(tmpDir, outDir); err != nil {
			t.Fatalf("expected ExportRun to succeed with missing system, got: %v", err)
		}

		summaryCSVPath := filepath.Join(outDir, "settle_summary.csv")
		f, err := os.Open(summaryCSVPath)
		if err != nil {
			t.Fatalf("failed to open %s: %v", summaryCSVPath, err)
		}
		defer f.Close()

		rows, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatalf("failed to read %s: %v", summaryCSVPath, err)
		}
		if len(rows) < 2 {
			t.Fatalf("expected at least 2 rows in %s, got %d", summaryCSVPath, len(rows))
		}
		// header: run_id,system,n_observed,...
		// row 1: column index 1 is system
		if rows[1][1] != "unknown" {
			t.Errorf("expected system column to be 'unknown', got %q", rows[1][1])
		}
	})
}
