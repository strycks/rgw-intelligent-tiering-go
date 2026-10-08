package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func setupReportFixture(t *testing.T, baseDir string) {
	// 1. manifest.json
	_ = os.WriteFile(filepath.Join(baseDir, "manifest.json"), []byte(
		`{"run_id":"RUN_20261008_120000","tool_version":"1.0.0","git_commit":"a5b0e13","day_seconds":60,"object_count":100,"put_concurrent":4,"get_concurrent":4,"hosts":["rgw-1"]}`), 0o644)

	// 2. verify/checks.json
	_ = os.MkdirAll(filepath.Join(baseDir, "verify"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "verify", "checks.json"), []byte(
		`[{"id":"V-01","name":"Provenance","status":"PASS","details":"diff empty"},{"id":"V-02","name":"PUT","status":"PASS","details":"N=100"}]`), 0o644)

	// 3. warp/put and warp/get
	_ = os.MkdirAll(filepath.Join(baseDir, "warp", "put"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "put", "analyze.json"), []byte(
		`{"throughput_mb_s": 50.5, "ops_per_sec": 100.0, "p50_latency_us": 1000, "total_requests": 100, "total_errors": 0}`), 0o644)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "put", "seconds.jsonl"), []byte(
		`{"ts":"2026-10-08T12:00:01Z","t_s":1.0,"ok":100,"err":0,"bytes":1048576,"p50_us":1000,"p90_us":2000,"p99_us":3000,"max_us":4000}`+"\n"), 0o644)

	_ = os.MkdirAll(filepath.Join(baseDir, "warp", "get"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "get", "analyze.json"), []byte(
		`{"throughput_mb_s": 60.5, "ops_per_sec": 120.0, "p50_latency_us": 800, "total_requests": 200, "total_errors": 0}`), 0o644)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "get", "seconds.jsonl"), []byte(
		`{"ts":"2026-10-08T12:05:01Z","t_s":301.0,"ok":200,"err":0,"bytes":2097152,"p50_us":800,"p90_us":1500,"p99_us":2500,"max_us":3500}`+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(baseDir, "warp", "get", "reads_per_object.json"), []byte(
		`{"unaccessed_objects": 10, "reads_histogram": {"1": 50, "2": 40}}`), 0o644)

	// 4. wait/settle and wait/quiet
	_ = os.MkdirAll(filepath.Join(baseDir, "wait", "settle"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "settle", "listing.jsonl"), []byte(
		`{"ts_start":"2026-10-08T12:01:10Z","ts_end":"2026-10-08T12:01:12Z","total":100,"classes":{"COLD":60,"GLACIER":40}}`+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "settle", "ceph_df.jsonl"), []byte(
		`{"ts":"2026-10-08T12:01:15Z","raw":"{\"pools\":[{\"name\":\"it.standard\",\"id\":1,\"stats\":{\"objects\":100,\"stored\":409600}}]}"}`+"\n"), 0o644)

	_ = os.MkdirAll(filepath.Join(baseDir, "wait", "quiet"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "wait", "quiet", "listing.jsonl"), []byte(
		`{"ts_start":"2026-10-08T12:10:10Z","ts_end":"2026-10-08T12:10:12Z","total":100,"classes":{"GLACIER":100}}`+"\n"), 0o644)

	// 5. logs
	_ = os.MkdirAll(filepath.Join(baseDir, "logs", "rgw-1"), 0o755)
	_ = os.WriteFile(filepath.Join(baseDir, "logs", "rgw-1", "rgw-tiering-agent.stdout.log"), []byte(
		`2026-10-08T12:01:30.000000000Z {"event":"job","result":"committed","target":"GLACIER","key_hex":"keyA","stats":{"queue":5},"duration_ms":12.5}`+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(baseDir, "logs", "rgw-1", "rgw-tiering-ingress.stdout.log"), []byte(
		`2026-10-08T12:00:30.000000000Z INGRESS_METRICS: {"valid_events": 100, "flush_errors": 0, "set_retry_exhausted": 0, "queue_full_drop": 0}`+"\n"), 0o644)

	// 6. phases.jsonl
	_ = os.WriteFile(filepath.Join(baseDir, "phases.jsonl"), []byte(
		`{"phase":"put","event":"start","ts":"2026-10-08T12:00:00Z"}`+"\n"+
			`{"phase":"put","event":"end","ts":"2026-10-08T12:01:00Z","status":"OK"}`+"\n"+
			`{"phase":"mark","name":"agent restarted","ts":"2026-10-08T12:02:00Z"}`+"\n"), 0o644)
}

// U-B-18: report | Fixture evidence → report contains every §13 section; missing file → line MISSING:
func TestUB18_ReportCompleteFixture(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "report-test-complete-*")
	if err != nil {
		t.Fatalf("MkdirTemp failed: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	setupReportFixture(t, tmpDir)

	repPath := filepath.Join(tmpDir, "report.md")
	if err := GenerateReport(tmpDir, repPath); err != nil {
		t.Fatalf("GenerateReport failed: %v", err)
	}

	content, err := os.ReadFile(repPath)
	if err != nil {
		t.Fatalf("failed to read generated report: %v", err)
	}
	s := string(content)

	// Verify all 10 sections exist
	expectedSections := []string{
		"## 1. Run Metadata",
		"## 2. Verification Checks",
		"## 3. Client Benchmark (Warp)",
		"## 4. Settle Progress and Transition Throughput",
		"## 5. Agent Performance",
		"## 6. Ingress Metrics",
		"## 7. Cluster Utilization and Ceph DF",
		"## 8. GET Phase and Promotion Evaluation",
		"## 9. Marks and Listing Intervals",
		"## 10. Missing and Empty Data",
	}

	for _, sec := range expectedSections {
		if !strings.Contains(s, sec) {
			t.Errorf("expected section %q not found in report", sec)
		}
	}
}

func TestUB18_ReportMissingFiles(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "report-test-missing-*")
	if err != nil {
		t.Fatalf("MkdirTemp failed: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// Empty dir: all files missing
	repPath := filepath.Join(tmpDir, "report.md")
	if err := GenerateReport(tmpDir, repPath); err != nil {
		t.Fatalf("GenerateReport should succeed even if files are missing, got: %v", err)
	}

	content, err := os.ReadFile(repPath)
	if err != nil {
		t.Fatalf("failed to read report: %v", err)
	}
	s := string(content)

	if !strings.Contains(s, "MISSING:") {
		t.Errorf("expected report to contain 'MISSING:' lines when files are absent")
	}

	// Specifically manifest.json should be missing
	if !strings.Contains(s, "MISSING: manifest.json") {
		t.Errorf("expected 'MISSING: manifest.json' in report")
	}
}
