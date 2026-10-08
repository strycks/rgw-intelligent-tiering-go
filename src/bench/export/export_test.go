package export

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func setupEvidenceFixture(t *testing.T, baseDir string) {
	// 1. config/bench.json
	_ = os.MkdirAll(filepath.Join(baseDir, "config"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "config", "bench.json"), []byte(
		`{"storage_classes":["STANDARD","COLD","GLACIER"]}`+"\n",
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

	outDir := filepath.Join(tmpDir, "graphs")
	if err := ExportRun(tmpDir, outDir); err != nil {
		t.Fatalf("ExportRun failed: %v", err)
	}

	// 1. Verify headers
	expectedHeaders := map[string][]string{
		"phases.csv":        {"ts", "t_s", "phase", "event", "status", "name"},
		"listing.csv":       {"ts_start", "ts_end", "t_s", "phase", "storage_class", "count"},
		"unparsable.csv":    {"file", "line_no"},
		"prom/_status.csv":  {"query_id", "status", "reason"},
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
}
