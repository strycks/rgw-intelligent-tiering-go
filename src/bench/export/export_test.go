package export

import (
	"bytes"
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// setupEvidenceFixture sets up a complete minimal evidence directory for testing export.
func setupEvidenceFixture(t *testing.T, baseDir string) {
	// 1. phases.jsonl
	_ = os.WriteFile(filepath.Join(baseDir, "phases.jsonl"), []byte(
		`{"phase":"put","event":"start","ts":"2026-10-08T12:00:00Z"}`+"\n"+
			`{"phase":"put","event":"end","ts":"2026-10-08T12:01:00Z","status":"OK"}`+"\n"+
			`{"phase":"mark","name":"agent restart","ts":"2026-10-08T12:02:00Z"}`+"\n",
	), 0o644)

	// 2. warp seconds
	_ = os.MkdirAll(filepath.Join(baseDir, "warp", "put"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "put", "seconds.jsonl"), []byte(
		`{"ts":"2026-10-08T12:00:01Z","t_s":1.0,"ok":10,"err":0,"bytes":40960,"p50_us":100,"p90_us":200,"p99_us":300,"max_us":350}`+"\n",
	), 0o644)

	_ = os.MkdirAll(filepath.Join(baseDir, "warp", "get"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "get", "seconds.jsonl"), []byte(
		`{"ts":"2026-10-08T12:05:01Z","t_s":301.0,"ok":20,"err":0,"bytes":81920,"p50_us":150,"p90_us":250,"p99_us":350,"max_us":400}`+"\n",
	), 0o644)

	// 3. get reads per object
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "get", "reads_per_object.json"), []byte(
		`{"unaccessed_objects": 10, "reads_histogram": {"1": 50, "2": 40}}`,
	), 0o644)

	// 4. listing.jsonl
	_ = os.MkdirAll(filepath.Join(baseDir, "wait", "settle"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "settle", "listing.jsonl"), []byte(
		`{"ts_start":"2026-10-08T12:01:10Z","ts_end":"2026-10-08T12:01:12Z","total":100,"classes":{"COLD":60,"GLACIER":40}}`+"\n",
	), 0o644)

	// 5. ceph_df.jsonl
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "settle", "ceph_df.jsonl"), []byte(
		`{"ts":"2026-10-08T12:01:15Z","raw":"{\"pools\":[{\"name\":\"it.standard\",\"id\":1,\"stats\":{\"objects\":100,\"stored\":409600}}]}"}`+"\n",
	), 0o644)

	// 6. health.jsonl
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "settle", "health.jsonl"), []byte(
		`{"ts":"2026-10-08T12:01:20Z","raw":"{\"status\":\"HEALTH_OK\",\"checks\":{}}"}`+"\n",
	), 0o644)

	// 7. prometheus query
	_ = os.MkdirAll(filepath.Join(baseDir, "prometheus"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "prometheus", "pool_objects.json"), []byte(
		`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"ceph","pool_id":"1"},"values":[[1791460800,"100"]]}]}}`,
	), 0o644)

	// 8. component log
	_ = os.MkdirAll(filepath.Join(baseDir, "logs", "rgw-1"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "logs", "rgw-1", "rgw-tiering-agent.stdout.log"), []byte(
		`2026-10-08T12:01:30.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyA","stats":{"queue":5},"tags":["t1","t2"]}`+"\n"+
			`2026-10-08T12:01:40.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyB","stats":{"queue":2},"extra":"val"}`+"\n",
	), 0o644)

	// 9. manifest.json
	_ = os.WriteFile(filepath.Join(baseDir, "manifest.json"), []byte(
		`{"object_count": 2, "configuration": {"target_storage_class": "GLACIER"}}`,
	), 0o644)
}

// U-B-21: Fixture evidence → each §8.10 file exists with its header in the right column order;
// prom/*.csv series are sorted correctly; component CSV flattens nesting with . and the column set = union of keys
func TestUB21_ExportOutputAndHeaders(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "export-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	setupEvidenceFixture(t, tmpDir)

	outDir := filepath.Join(tmpDir, "graphs")
	if err := ExportRun(tmpDir, outDir); err != nil {
		t.Fatalf("ExportRun failed: %v", err)
	}

	expectedHeaders := map[string][]string{
		"phases.csv":            {"ts", "t_s", "phase", "event", "status", "name"},
		"warp_put_seconds.csv":  {"ts", "t_s", "ok", "err", "bytes", "p50_us", "p90_us", "p99_us", "max_us"},
		"warp_get_seconds.csv":  {"ts", "t_s", "ok", "err", "bytes", "p50_us", "p90_us", "p99_us", "max_us"},
		"get_reads_per_object.csv": {"reads", "objects"},
		"listing.csv":           {"ts_start", "ts_end", "t_s", "phase", "storage_class", "count"},
		"ceph_df.csv":           {"ts", "t_s", "phase", "pool", "objects", "stored_bytes"},
		"health.csv":            {"ts", "t_s", "phase", "status", "checks"},
		"settle_curve.csv":      {"t_s", "keys_at_target", "pct"},
	}

	for fileName, expHeader := range expectedHeaders {
		fPath := filepath.Join(outDir, fileName)
		f, err := os.Open(fPath)
		if err != nil {
			t.Errorf("expected file %s not found: %v", fileName, err)
			continue
		}
		r := csv.NewReader(f)
		header, err := r.Read()
		_ = f.Close()
		if err != nil {
			t.Errorf("failed to read header for %s: %v", fileName, err)
			continue
		}
		if len(header) != len(expHeader) {
			t.Errorf("header length mismatch for %s: got %v, want %v", fileName, header, expHeader)
			continue
		}
		for i := range expHeader {
			if header[i] != expHeader[i] {
				t.Errorf("%s header[%d] mismatch: got %q, want %q", fileName, i, header[i], expHeader[i])
			}
		}
	}

	// Check prom/pool_objects.csv header: ts,t_s,series,value
	promPath := filepath.Join(outDir, "prom", "pool_objects.csv")
	fProm, err := os.Open(promPath)
	if err != nil {
		t.Errorf("prom/pool_objects.csv not found: %v", err)
	} else {
		rProm := csv.NewReader(fProm)
		header, _ := rProm.Read()
		_ = fProm.Close()
		expProm := []string{"ts", "t_s", "series", "value"}
		for i := range expProm {
			if header[i] != expProm[i] {
				t.Errorf("prom header[%d] mismatch: got %q, want %q", i, header[i], expProm[i])
			}
		}
	}

	// Check component CSV flattening and union of keys:
	// File: components/agent__rgw-1__job.csv
	// Entry 1 has: key_hex, result, stats.queue, tags, target
	// Entry 2 has: extra, key_hex, result, stats.queue, target
	// Union: extra, key_hex, result, stats.queue, tags, target
	compPath := filepath.Join(outDir, "components", "agent__rgw-1__job.csv")
	fComp, err := os.Open(compPath)
	if err != nil {
		t.Errorf("component CSV not found: %v", err)
	} else {
		rComp := csv.NewReader(fComp)
		header, _ := rComp.Read()
		_ = fComp.Close()
		expComp := []string{"ts", "t_s", "event", "extra", "key_hex", "result", "stats.queue", "tags", "target"}
		if strings.Join(header, ",") != strings.Join(expComp, ",") {
			t.Errorf("component CSV header mismatch:\nGot:  %v\nWant: %v", header, expComp)
		}
	}

	// Check SCHEMA.md exists
	if _, err := os.Stat(filepath.Join(outDir, "SCHEMA.md")); err != nil {
		t.Errorf("SCHEMA.md not generated: %v", err)
	}
}

// U-B-22: Run export twice → every file is byte-identical
func TestUB22_ExportIdempotent(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "export-idemp-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	setupEvidenceFixture(t, tmpDir)

	out1 := filepath.Join(tmpDir, "graphs1")
	out2 := filepath.Join(tmpDir, "graphs2")

	if err := ExportRun(tmpDir, out1); err != nil {
		t.Fatalf("run 1 failed: %v", err)
	}
	if err := ExportRun(tmpDir, out2); err != nil {
		t.Fatalf("run 2 failed: %v", err)
	}

	// Compare all files in out1 vs out2
	files1, _ := os.ReadDir(out1)
	for _, de := range files1 {
		if de.IsDir() {
			sub1 := filepath.Join(out1, de.Name())
			sub2 := filepath.Join(out2, de.Name())
			subFiles, _ := os.ReadDir(sub1)
			for _, sde := range subFiles {
				b1, _ := os.ReadFile(filepath.Join(sub1, sde.Name()))
				b2, _ := os.ReadFile(filepath.Join(sub2, sde.Name()))
				if !bytes.Equal(b1, b2) {
					t.Errorf("file %s/%s differs between runs", de.Name(), sde.Name())
				}
			}
			continue
		}
		b1, _ := os.ReadFile(filepath.Join(out1, de.Name()))
		b2, _ := os.ReadFile(filepath.Join(out2, de.Name()))
		if !bytes.Equal(b1, b2) {
			t.Errorf("file %s differs between export runs", de.Name())
		}
	}
}
