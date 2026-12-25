// SPDX-License-Identifier: LGPL-2.1-or-later

package collect

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/runner"
)

// U-16: collect | Container ID post ≠ preflight → containers_check.ok=false, exit 1, logs of the other containers are still written;
// docker logs error in one container → exit 1, other containers still have logs;
// empty stdout log → exit 1;
// Prometheus returns 500 → status.json has ERROR + reason, exit 1;
// prometheus_url="" → every query is SKIPPED, no error;
// httptest has no series → EMPTY;
// post/collect_errors.json lists exactly the errors
// FIX_v2:
//   - In turn place a directory at post/containers_check.json, one prometheus/<id>.json, prometheus/status.json → collect exit 1,
//     collect_errors.json has the matching error, logs/inspect of the other containers are still there;
//   - Place a directory at post/collect_errors.json → returns a runtime error;
//   - Each phase bounds error case of §2.3 (missing file, missing put start, missing end, broken JSONL, end before put start) →
//     httptest receives no request (counter = 0), every status is ERROR with reason phase bounds unavailable, exit 1, container logs are still written;
//   - Valid case: httptest records start/end = putStart − 300 s and lastEnd + 300 s with the right values;
//   - Run collect successfully then run it again with docker logs of one container exiting 1 → that container's .stdout.log file is gone.
func TestU16_CollectErrorsAndChecks(t *testing.T) {
	ctx := context.Background()

	// Helper to create valid docker mock and manifest
	setupBasicRun := func(t *testing.T, tmpDir string, logAgentFail bool) *config.Config {
		t.Helper()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		agentLogsBlock := `  echo '2026-10-08T12:00:00Z {"event":"startup"}'
  exit 0`
		if logAgentFail {
			agentLogsBlock = `  echo 'logs failed' >&2
  exit 1`
		}

		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
  echo '[{"Id":"c_agent_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
  echo '[{"Id":"c_ingress_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-agent"; then
` + agentLogsBlock + `
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-ingress"; then
  echo '2026-10-08T12:00:00Z {"event":"ingress_ready"}'
  exit 0
fi
exit 0
`
		if err := os.WriteFile(scriptPath, []byte(scriptContent), 0o755); err != nil {
			t.Fatal(err)
		}

		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c_agent_1"},
				{"host": "h2", "component": "ingress", "container_id": "c_ingress_1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644); err != nil {
			t.Fatal(err)
		}

		// Write valid phases.jsonl
		phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:10:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644); err != nil {
			t.Fatal(err)
		}

		return &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: "",
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
				{Name: "h2", Address: "local", Components: []string{"ingress"}},
			},
		}
	}

	// 1. Container ID mismatch
	t.Run("container_id_mismatch", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupBasicRun(t, tmpDir, false)

		// Overwrite manifest with mismatched preflight ID for agent
		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c_agent_MISMATCH"},
				{"host": "h2", "component": "ingress", "container_id": "c_ingress_1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected collect error on container ID mismatch")
		}

		// Verify containers_check.json
		ccData, err := os.ReadFile(filepath.Join(tmpDir, "post", "containers_check.json"))
		if err != nil {
			t.Fatalf("failed to read containers_check.json: %v", err)
		}
		var ccList []ContainerCheckResult
		if err := json.Unmarshal(ccData, &ccList); err != nil {
			t.Fatal(err)
		}
		if len(ccList) != 2 {
			t.Fatalf("expected 2 container checks, got %d", len(ccList))
		}
		if ccList[0].OK != false || ccList[0].PreflightID != "c_agent_MISMATCH" || ccList[0].PostID != "c_agent_1" {
			t.Errorf("expected agent check to be false with mismatched IDs, got %+v", ccList[0])
		}
		if ccList[1].OK != true || ccList[1].PostID != "c_ingress_1" {
			t.Errorf("expected ingress check to be true, got %+v", ccList[1])
		}

		// Verify log of the other container was still written
		ingressLog := filepath.Join(tmpDir, "logs", "h2", "rgw-tiering-ingress.stdout.log")
		if _, statErr := os.Stat(ingressLog); statErr != nil {
			t.Errorf("expected ingress log to be written despite agent mismatch, got err: %v", statErr)
		}
	})

	// 2. Directory collision at post/containers_check.json
	t.Run("dir_at_containers_check_json", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupBasicRun(t, tmpDir, false)
		if err := os.MkdirAll(filepath.Join(tmpDir, "post", "containers_check.json"), 0o755); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected error when containers_check.json is a directory")
		}

		errData, err := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if err != nil {
			t.Fatalf("failed to read collect_errors.json: %v", err)
		}
		var errs []CollectError
		if err := json.Unmarshal(errData, &errs); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, e := range errs {
			if e.Step == "containers_check" {
				found = true
			}
		}
		if !found {
			t.Errorf("expected containers_check error in collect_errors.json, got: %s", string(errData))
		}
		// logs and inspect of other containers still written
		if _, err := os.Stat(filepath.Join(tmpDir, "logs", "h2", "rgw-tiering-ingress.stdout.log")); err != nil {
			t.Errorf("expected ingress log to be present: %v", err)
		}
	})

	// 3. Directory collision at a prometheus/<id>.json
	t.Run("dir_at_prom_query_json", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupBasicRun(t, tmpDir, false)
		if err := os.MkdirAll(filepath.Join(tmpDir, "prometheus", "rgw_get_lat.json"), 0o755); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected error when prometheus query json is a directory")
		}

		errData, err := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if err != nil {
			t.Fatalf("failed to read collect_errors.json: %v", err)
		}
		if !strings.Contains(string(errData), `"step": "prometheus"`) {
			t.Errorf("expected prometheus error in collect_errors.json: %s", string(errData))
		}
	})

	// 4. Directory collision at prometheus/status.json
	t.Run("dir_at_prom_status_json", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupBasicRun(t, tmpDir, false)
		if err := os.MkdirAll(filepath.Join(tmpDir, "prometheus", "status.json"), 0o755); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected error when status.json is a directory")
		}

		errData, err := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if err != nil {
			t.Fatalf("failed to read collect_errors.json: %v", err)
		}
		if !strings.Contains(string(errData), `"step": "prometheus"`) {
			t.Errorf("expected prometheus error in collect_errors.json: %s", string(errData))
		}
	})

	// 5. Directory collision at post/collect_errors.json → runtime error
	t.Run("dir_at_collect_errors_json", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupBasicRun(t, tmpDir, false)
		if err := os.MkdirAll(filepath.Join(tmpDir, "post", "collect_errors.json"), 0o755); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected runtime error when post/collect_errors.json is a directory")
		}
		if !strings.Contains(err.Error(), "collect_errors.json") {
			t.Errorf("expected error to mention collect_errors.json, got: %v", err)
		}
	})

	// 6. Phase bounds error cases: httptest receives NO requests, all status ERROR with reason phase bounds unavailable
	phaseErrorCases := []struct {
		name         string
		setupPhases  func(t *testing.T, dir string)
		expectReason string
	}{
		{
			name: "missing_phases_file",
			setupPhases: func(t *testing.T, dir string) {
				_ = os.Remove(filepath.Join(dir, "phases.jsonl"))
			},
			expectReason: "phase bounds unavailable: phases.jsonl does not exist",
		},
		{
			name: "missing_put_start",
			setupPhases: func(t *testing.T, dir string) {
				content := `{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}`
				_ = os.WriteFile(filepath.Join(dir, "phases.jsonl"), []byte(content), 0o644)
			},
			expectReason: "phase bounds unavailable: no put start found",
		},
		{
			name: "missing_end",
			setupPhases: func(t *testing.T, dir string) {
				content := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}`
				_ = os.WriteFile(filepath.Join(dir, "phases.jsonl"), []byte(content), 0o644)
			},
			expectReason: "phase bounds unavailable: no phase end found",
		},
		{
			name: "corrupted_jsonl",
			setupPhases: func(t *testing.T, dir string) {
				content := `{"phase":"put","event":"start" NOT VALID JSON`
				_ = os.WriteFile(filepath.Join(dir, "phases.jsonl"), []byte(content), 0o644)
			},
			expectReason: "phase bounds unavailable: failed to read phases.jsonl",
		},
		{
			name: "end_before_put_start",
			setupPhases: func(t *testing.T, dir string) {
				content := `{"phase":"put","event":"start","ts":"2026-10-08T10:30:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:10:00Z","status":"SETTLED"}
`
				_ = os.WriteFile(filepath.Join(dir, "phases.jsonl"), []byte(content), 0o644)
			},
			expectReason: "phase bounds unavailable: lastEnd",
		},
	}

	for _, tc := range phaseErrorCases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			var reqCount int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&reqCount, 1)
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			}))
			defer ts.Close()

			cfg := setupBasicRun(t, tmpDir, false)
			cfg.PrometheusURL = ts.URL
			tc.setupPhases(t, tmpDir)

			r := runner.NewRunner(tmpDir)
			err := RunCollect(ctx, cfg, tmpDir, r)
			if err == nil {
				t.Fatalf("expected collect error on %s, got nil", tc.name)
			}

			// httptest must receive 0 requests
			if count := atomic.LoadInt32(&reqCount); count != 0 {
				t.Errorf("expected 0 requests to Prometheus server, got %d", count)
			}

			// status.json must have all queries ERROR with reason containing phase bounds unavailable
			stData, err := os.ReadFile(filepath.Join(tmpDir, "prometheus", "status.json"))
			if err != nil {
				t.Fatalf("failed to read prometheus/status.json: %v", err)
			}
			var qStatuses []QueryStatus
			if err := json.Unmarshal(stData, &qStatuses); err != nil {
				t.Fatal(err)
			}
			if len(qStatuses) == 0 {
				t.Fatalf("expected query statuses in status.json")
			}
			for _, qs := range qStatuses {
				if qs.Status != "ERROR" || !strings.Contains(qs.Reason, "phase bounds unavailable") {
					t.Errorf("expected ERROR status with 'phase bounds unavailable', got %+v", qs)
				}
			}

			// Container logs must still be written
			if _, statErr := os.Stat(filepath.Join(tmpDir, "logs", "h1", "rgw-tiering-agent.stdout.log")); statErr != nil {
				t.Errorf("expected container logs to be written despite phase bounds error: %v", statErr)
			}
		})
	}

	// 7. Valid case: httptest records start/end = putStart − 300 s and lastEnd + 300 s with the right values
	t.Run("valid_phase_bounds_calculation", func(t *testing.T) {
		tmpDir := t.TempDir()

		putStart := time.Date(2026, 10, 8, 10, 0, 0, 0, time.UTC)
		lastEnd := time.Date(2026, 10, 8, 10, 30, 0, 0, time.UTC)
		expectedStartSec := putStart.Add(-5 * time.Minute).Unix() // 09:55:00 UTC
		expectedEndSec := lastEnd.Add(5 * time.Minute).Unix()     // 10:35:00 UTC

		var receivedStart, receivedEnd string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			receivedStart = r.URL.Query().Get("start")
			receivedEnd = r.URL.Query().Get("end")
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}))
		defer ts.Close()

		cfg := setupBasicRun(t, tmpDir, false)
		cfg.PrometheusURL = ts.URL

		// Set exact phase bounds
		phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:15:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:15:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:30:00Z","status":"SETTLED"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err != nil {
			t.Fatalf("unexpected error in valid collect: %v", err)
		}

		gotStartSec, err1 := strconv.ParseInt(strings.Split(receivedStart, ".")[0], 10, 64)
		gotEndSec, err2 := strconv.ParseInt(strings.Split(receivedEnd, ".")[0], 10, 64)
		if err1 != nil || err2 != nil {
			t.Fatalf("failed to parse received start/end: %s, %s", receivedStart, receivedEnd)
		}

		if gotStartSec != expectedStartSec {
			t.Errorf("expected query start %d, got %d (%s)", expectedStartSec, gotStartSec, receivedStart)
		}
		if gotEndSec != expectedEndSec {
			t.Errorf("expected query end %d, got %d (%s)", expectedEndSec, gotEndSec, receivedEnd)
		}

		// FIX_v3: assert that on result: [] all queries in status.json have status EMPTY
		stData, err := os.ReadFile(filepath.Join(tmpDir, "prometheus", "status.json"))
		if err != nil {
			t.Fatalf("failed to read prometheus/status.json: %v", err)
		}
		var qStatuses []QueryStatus
		if err := json.Unmarshal(stData, &qStatuses); err != nil {
			t.Fatal(err)
		}
		if len(qStatuses) == 0 {
			t.Fatalf("expected non-empty statuses in status.json")
		}
		for _, qs := range qStatuses {
			if qs.Status != "EMPTY" {
				t.Errorf("expected query status EMPTY on empty result matrix, got %+v", qs)
			}
		}
	})

	// 8. Run collect successfully then run it again with docker logs of one container exiting 1 → that container's .stdout.log file is gone
	t.Run("cleanup_stale_log_on_subsequent_failure", func(t *testing.T) {
		tmpDir := t.TempDir()

		// Run 1: success
		cfg1 := setupBasicRun(t, tmpDir, false)
		r1 := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg1, tmpDir, r1)
		if err != nil {
			t.Fatalf("first collect failed: %v", err)
		}

		agentLog := filepath.Join(tmpDir, "logs", "h1", "rgw-tiering-agent.stdout.log")
		if _, err := os.Stat(agentLog); err != nil {
			t.Fatalf("expected agent stdout log to exist after first run: %v", err)
		}

		// Run 2: docker logs for agent fails
		cfg2 := setupBasicRun(t, tmpDir, true) // logAgentFail = true
		r2 := runner.NewRunner(tmpDir)
		err = RunCollect(ctx, cfg2, tmpDir, r2)
		if err == nil {
			t.Fatalf("expected second collect to fail")
		}

		// agent stdout log MUST NOT exist
		if _, err := os.Stat(agentLog); !os.IsNotExist(err) {
			t.Errorf("expected stale agent stdout log to be removed after failed logs command, but still exists")
		}
	})

	// 9. FIX_v3: bounds error + Prometheus off + directory at prometheus/<id>.json → that query is ERROR, reason starts with failed to write response:, the other queries are SKIPPED, exit 1
	t.Run("phase_bounds_err_prom_disabled_query_dest_is_dir", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupBasicRun(t, tmpDir, false)
		cfg.PrometheusURL = ""
		// Break phase bounds by deleting phases.jsonl
		_ = os.Remove(filepath.Join(tmpDir, "phases.jsonl"))

		// Create directory at prometheus/pool_objects.json
		promDir := filepath.Join(tmpDir, "prometheus")
		_ = os.MkdirAll(promDir, 0o755)
		dirQuery := filepath.Join(promDir, "pool_objects.json")
		if err := os.Mkdir(dirQuery, 0o755); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected collect error when destination is dir and bounds error, got nil")
		}

		// Read status.json
		stData, err := os.ReadFile(filepath.Join(promDir, "status.json"))
		if err != nil {
			t.Fatalf("failed to read status.json: %v", err)
		}
		var qStatuses []QueryStatus
		if err := json.Unmarshal(stData, &qStatuses); err != nil {
			t.Fatal(err)
		}
		foundDirQuery := false
		for _, qs := range qStatuses {
			if qs.ID == "pool_objects" {
				foundDirQuery = true
				if qs.Status != "ERROR" || !strings.HasPrefix(qs.Reason, "failed to write response:") {
					t.Errorf("expected ERROR status with reason starting with 'failed to write response:', got %+v", qs)
				}
			} else {
				if qs.Status != "SKIPPED" {
					t.Errorf("expected SKIPPED for other query %s, got %+v", qs.ID, qs)
				}
			}
		}
		if !foundDirQuery {
			t.Errorf("query pool_objects not found in status.json")
		}
	})

	// 10. FIX_v3: empty docker logs stdout in one container → exit 1, collect_errors has step logs with the right host/container, other containers still have logs
	t.Run("empty_stdout_log_at_one_container", func(t *testing.T) {
		tmpDir := t.TempDir()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
  echo '[{"Id":"c_agent_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
  echo '[{"Id":"c_ingress_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-agent"; then
  # Empty stdout for agent!
  exit 0
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-ingress"; then
  echo '2026-10-08T12:00:00Z {"event":"ingress_ready"}'
  exit 0
fi
exit 0
`
		if err := os.WriteFile(scriptPath, []byte(scriptContent), 0o755); err != nil {
			t.Fatal(err)
		}

		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c_agent_1"},
				{"host": "h2", "component": "ingress", "container_id": "c_ingress_1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:10:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}
`
		_ = os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644)

		cfg := &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: "",
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
				{Name: "h2", Address: "local", Components: []string{"ingress"}},
			},
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected collect error when container stdout log is empty, got nil")
		}

		// collect_errors.json must contain step "logs", host "h1", container "rgw-tiering-agent"
		errData, err := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if err != nil {
			t.Fatalf("failed to read collect_errors.json: %v", err)
		}
		var colErrors []CollectError
		if err := json.Unmarshal(errData, &colErrors); err != nil {
			t.Fatal(err)
		}
		foundLogErr := false
		for _, ce := range colErrors {
			if ce.Step == "logs" && ce.Host == "h1" && ce.Container == "rgw-tiering-agent" {
				foundLogErr = true
			}
		}
		if !foundLogErr {
			t.Errorf("expected collect error with step=logs host=h1 container=rgw-tiering-agent, got: %+v", colErrors)
		}

		// Other container (ingress) MUST still have log file
		ingressLog := filepath.Join(tmpDir, "logs", "h2", "rgw-tiering-ingress.stdout.log")
		if b, err := os.ReadFile(ingressLog); err != nil || len(b) == 0 {
			t.Errorf("expected ingress stdout log to exist and be non-empty, err: %v", err)
		}
	})

	// 11. FIX_v3: query_range returns HTTP 500 → that query is ERROR, reason contains 500, exit 1
	t.Run("query_range_http_500", func(t *testing.T) {
		tmpDir := t.TempDir()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "internal server error 500", http.StatusInternalServerError)
		}))
		defer ts.Close()

		cfg := setupBasicRun(t, tmpDir, false)
		cfg.PrometheusURL = ts.URL

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected collect to fail when query_range returns 500, got nil")
		}

		stData, err := os.ReadFile(filepath.Join(tmpDir, "prometheus", "status.json"))
		if err != nil {
			t.Fatalf("failed to read prometheus/status.json: %v", err)
		}
		var qStatuses []QueryStatus
		if err := json.Unmarshal(stData, &qStatuses); err != nil {
			t.Fatal(err)
		}
		if len(qStatuses) == 0 {
			t.Fatalf("expected non-empty statuses in status.json")
		}
		for _, qs := range qStatuses {
			if qs.Status != "ERROR" || !strings.Contains(qs.Reason, "500") {
				t.Errorf("expected query status ERROR with reason containing '500', got %+v", qs)
			}
		}
	})
}

// B-AB-03: Collect reports error if agent log head is lost (first entry Event != "startup")
func TestAB_B03_CollectAgentLogHead(t *testing.T) {
	ctx := context.Background()

	runCollectWithLogs := func(t *testing.T, comp, logContent string) []CollectError {
		t.Helper()
		tmpDir := t.TempDir()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		cName := "rgw-tiering-" + comp
		scriptContent := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "inspect %s"; then
  echo '[{"Id":"c_test_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs --timestamps %s"; then
  echo '%s'
  exit 0
fi
exit 0
`, cName, cName, logContent)
		if err := os.WriteFile(scriptPath, []byte(scriptContent), 0o755); err != nil {
			t.Fatal(err)
		}

		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": comp, "container_id": "c_test_1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:10:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}
`
		_ = os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644)

		cfg := &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: "",
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{comp}},
			},
		}
		r := runner.NewRunner(tmpDir)
		_ = RunCollect(ctx, cfg, tmpDir, r)

		errFile := filepath.Join(tmpDir, "post", "collect_errors.json")
		var errs []CollectError
		if data, err := os.ReadFile(errFile); err == nil {
			_ = json.Unmarshal(data, &errs)
		}
		return errs
	}

	t.Run("agent_starts_with_job", func(t *testing.T) {
		errs := runCollectWithLogs(t, "agent", `2026-10-08T12:00:00Z {"event":"job","job_id":"j1"}`)
		found := false
		for _, e := range errs {
			if strings.Contains(e.Error, "agent log head lost") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected 'agent log head lost' error, got errors: %+v", errs)
		}
	})

	t.Run("agent_starts_with_startup", func(t *testing.T) {
		errs := runCollectWithLogs(t, "agent", `2026-10-08T12:00:00Z {"event":"startup"}`)
		for _, e := range errs {
			if strings.Contains(e.Error, "agent log head lost") {
				t.Fatalf("unexpected 'agent log head lost' error: %+v", e)
			}
		}
	})

	t.Run("transitiond_without_startup", func(t *testing.T) {
		errs := runCollectWithLogs(t, "transitiond", `2026-10-08T12:00:00Z {"event":"ready"}`)
		for _, e := range errs {
			if strings.Contains(e.Error, "agent log head lost") {
				t.Fatalf("unexpected 'agent log head lost' error for transitiond: %+v", e)
			}
		}
	})
}

// TestCollectStaleLogCleanup tests that stale component logs and orphan artifacts are cleaned up.
func TestCollectStaleLogCleanup(t *testing.T) {
	ctx := context.Background()

	setupRunForStaleLogCleanup := func(t *testing.T, tmpDir string) *config.Config {
		t.Helper()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
  echo '[{"Id":"c_agent_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-agent"; then
  echo '2026-10-08T12:00:00Z {"event":"startup"}'
  echo '2026-10-08T12:00:00Z {"event":"heartbeat"}'
  exit 0
fi
exit 0
`
		if err := os.WriteFile(scriptPath, []byte(scriptContent), 0o755); err != nil {
			t.Fatal(err)
		}

		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c_agent_1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644); err != nil {
			t.Fatal(err)
		}

		phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:10:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}
`
		if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644); err != nil {
			t.Fatal(err)
		}

		return &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: "",
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
			},
		}
	}

	t.Run("stale_orphan_files_cleaned", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := setupRunForStaleLogCleanup(t, tmpDir)

		hostLogsDir := filepath.Join(tmpDir, "logs", "h1")
		if err := os.MkdirAll(hostLogsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		logsOldPath := filepath.Join(hostLogsDir, "old.json")
		if err := os.WriteFile(logsOldPath, []byte(`{"orphan":true}`), 0o644); err != nil {
			t.Fatal(err)
		}

		topLogsOldPath := filepath.Join(tmpDir, "logs", "old.json")
		if err := os.WriteFile(topLogsOldPath, []byte(`{"orphan":true}`), 0o644); err != nil {
			t.Fatal(err)
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err != nil {
			t.Fatalf("expected RunCollect to succeed, got: %v", err)
		}

		// Verify old.json files are gone
		if _, err := os.Stat(logsOldPath); !os.IsNotExist(err) {
			t.Errorf("expected logs/h1/old.json to be deleted, got err: %v", err)
		}
		if _, err := os.Stat(topLogsOldPath); !os.IsNotExist(err) {
			t.Errorf("expected logs/old.json to be deleted, got err: %v", err)
		}

		// Verify only expected new outputs exist
		if _, err := os.Stat(filepath.Join(tmpDir, "prometheus", "status.json")); err != nil {
			t.Errorf("expected prometheus/status.json to exist, got: %v", err)
		}
		if _, err := os.Stat(filepath.Join(hostLogsDir, "rgw-tiering-agent.stdout.log")); err != nil {
			t.Errorf("expected agent stdout log to exist, got: %v", err)
		}
	})
}

// U-L-25: Collect keeps preflight prometheus files
func TestUL25_CollectKeepsPreflightPrometheusFiles(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	fileHash := func(p string) string {
		t.Helper()
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("failed to read %s: %v", p, err)
		}
		h := sha256.Sum256(data)
		return hex.EncodeToString(h[:])
	}

	promDir := filepath.Join(tmpDir, "prometheus")
	if err := os.MkdirAll(promDir, 0o755); err != nil {
		t.Fatal(err)
	}
	availPath := filepath.Join(promDir, "availability.json")
	if err := os.WriteFile(availPath, []byte(`{"fixture":"availability"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	buildPath := filepath.Join(promDir, "buildinfo.json")
	if err := os.WriteFile(buildPath, []byte(`{"fixture":"buildinfo"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	orphanPath := filepath.Join(promDir, "orphan.txt")
	if err := os.WriteFile(orphanPath, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	availHash0 := fileHash(availPath)
	buildHash0 := fileHash(buildPath)
	orphanHash0 := fileHash(orphanPath)

	manifest := map[string]any{
		"system": "agent",
		"images": []map[string]any{
			{"host": "h1", "component": "agent", "container_id": "c_agent_1"},
		},
	}
	mData, _ := json.Marshal(manifest)
	if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644); err != nil {
		t.Fatal(err)
	}

	phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:10:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644); err != nil {
		t.Fatal(err)
	}

	scriptSuccess := filepath.Join(tmpDir, "docker_mock_success.sh")
	scriptSuccessContent := `#!/bin/sh
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
  echo '[{"Id":"c_agent_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-agent"; then
  echo '2026-10-08T12:00:00Z {"event":"startup"}'
  echo '2026-10-08T12:00:00Z {"event":"heartbeat"}'
  exit 0
fi
exit 0
`
	if err := os.WriteFile(scriptSuccess, []byte(scriptSuccessContent), 0o755); err != nil {
		t.Fatal(err)
	}

	scriptFail := filepath.Join(tmpDir, "docker_mock_fail.sh")
	if err := os.WriteFile(scriptFail, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cfgA := &config.Config{
		System:        "agent",
		DockerCmd:     []string{scriptSuccess},
		PrometheusURL: "",
		Hosts: []config.HostConfig{
			{Name: "h1", Address: "local", Components: []string{"agent"}},
		},
	}

	rA := runner.NewRunner(tmpDir)
	_ = RunCollect(ctx, cfgA, tmpDir, rA)

	if h := fileHash(availPath); h != availHash0 {
		t.Errorf("availability.json sha256 changed after (a): got %s, want %s", h, availHash0)
	}
	if h := fileHash(buildPath); h != buildHash0 {
		t.Errorf("buildinfo.json sha256 changed after (a): got %s, want %s", h, buildHash0)
	}
	if h := fileHash(orphanPath); h != orphanHash0 {
		t.Errorf("orphan.txt sha256 changed after (a): got %s, want %s", h, orphanHash0)
	}

	cfgB := &config.Config{
		System:        "agent",
		DockerCmd:     []string{scriptFail},
		PrometheusURL: "",
		Hosts: []config.HostConfig{
			{Name: "h1", Address: "local", Components: []string{"agent"}},
		},
	}

	rB := runner.NewRunner(tmpDir)
	_ = RunCollect(ctx, cfgB, tmpDir, rB)

	if h := fileHash(availPath); h != availHash0 {
		t.Errorf("availability.json sha256 changed after (b): got %s, want %s", h, availHash0)
	}
	if h := fileHash(buildPath); h != buildHash0 {
		t.Errorf("buildinfo.json sha256 changed after (b): got %s, want %s", h, buildHash0)
	}
	if h := fileHash(orphanPath); h != orphanHash0 {
		t.Errorf("orphan.txt sha256 changed after (b): got %s, want %s", h, orphanHash0)
	}
}

// U-L-26: Collect continues after directory error
func TestUL26_CollectContinuesAfterDirectoryError(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	cephScript := filepath.Join(tmpDir, "ceph_mock.sh")
	scriptContent := `#!/bin/sh
cmd="$*"
if echo "$cmd" | grep -q "lc list"; then
  echo '[]'
  exit 0
fi
if echo "$cmd" | grep -q "lc get"; then
  echo '{"rule":"rule1"}'
  exit 0
fi
if echo "$cmd" | grep -q "bucket stats"; then
  echo '{"usage":{"rgw.main":{"size":1024}}}'
  exit 0
fi
if echo "$cmd" | grep -q "ceph -s"; then
  echo '{"health":{"status":"HEALTH_OK"}}'
  exit 0
fi
if echo "$cmd" | grep -q "ceph health"; then
  echo '{"status":"HEALTH_OK"}'
  exit 0
fi
echo "{}"
exit 0
`
	if err := os.WriteFile(cephScript, []byte(scriptContent), 0o755); err != nil {
		t.Fatal(err)
	}

	dockerScript := filepath.Join(tmpDir, "docker_mock.sh")
	if err := os.WriteFile(dockerScript, []byte("#!/bin/sh\necho docker called >&2\nexit 99\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	manifest := map[string]any{
		"system": "lifecycle",
	}
	mData, _ := json.Marshal(manifest)
	if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644); err != nil {
		t.Fatal(err)
	}

	phasesContent := `{"phase":"put","event":"start","ts":"2026-10-08T10:00:00Z"}
{"phase":"put","event":"end","ts":"2026-10-08T10:10:00Z","status":"OK"}
{"phase":"settle","event":"start","ts":"2026-10-08T10:10:00Z"}
{"phase":"settle","event":"end","ts":"2026-10-08T10:20:00Z","status":"SETTLED"}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(phasesContent), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create logs as a regular file so MkdirAll fails
	logsFilePath := filepath.Join(tmpDir, "logs")
	if err := os.WriteFile(logsFilePath, []byte("regular file"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create post/collect_errors.json with OLD entry
	postDir := filepath.Join(tmpDir, "post")
	if err := os.MkdirAll(postDir, 0o755); err != nil {
		t.Fatal(err)
	}
	oldErrors := `[{"step":"OLD","host":"","container":"","error":"old"}]`
	if err := os.WriteFile(filepath.Join(postDir, "collect_errors.json"), []byte(oldErrors), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		System:        "lifecycle",
		EvidenceRoot:  tmpDir,
		Bucket:        "test-bucket",
		S3Endpoints:   []string{"http://127.0.0.1:8000"},
		CephCmd:       []string{cephScript},
		DockerCmd:     []string{dockerScript},
		PrometheusURL: "",
		Hosts: []config.HostConfig{
			{Name: "host1", Address: "127.0.0.1", Components: []string{}},
		},
	}

	r := runner.NewRunner(tmpDir)
	err := RunCollect(ctx, cfg, tmpDir, r)
	if err == nil {
		t.Fatalf("expected RunCollect to return error, got nil")
	}

	// 5 post/ files must exist
	postFiles := []string{
		"rgw_lc_list.json",
		"rgw_lc_get.json",
		"bucket_stats.json",
		"ceph_status.json",
		"ceph_health.json",
	}
	for _, pf := range postFiles {
		if _, err := os.Stat(filepath.Join(postDir, pf)); err != nil {
			t.Errorf("expected post/%s to exist, got: %v", pf, err)
		}
	}

	// post/collect_errors.json must parse, have at least one step="mkdir" containing logs path, no step="OLD"
	ceData, err := os.ReadFile(filepath.Join(postDir, "collect_errors.json"))
	if err != nil {
		t.Fatalf("failed to read collect_errors.json: %v", err)
	}
	var ceList []CollectError
	if err := json.Unmarshal(ceData, &ceList); err != nil {
		t.Fatalf("failed to unmarshal collect_errors.json: %v", err)
	}

	hasMkdir := false
	hasOld := false
	for _, ce := range ceList {
		if ce.Step == "OLD" {
			hasOld = true
		}
		if ce.Step == "mkdir" && strings.Contains(ce.Error, logsFilePath) {
			hasMkdir = true
		}
	}
	if hasOld {
		t.Errorf("collect_errors.json still contains step=OLD: %+v", ceList)
	}
	if !hasMkdir {
		t.Errorf("collect_errors.json does not contain step=mkdir for %s: %+v", logsFilePath, ceList)
	}

	// prometheus/status.json must exist
	if _, err := os.Stat(filepath.Join(tmpDir, "prometheus", "status.json")); err != nil {
		t.Errorf("expected prometheus/status.json to exist, got: %v", err)
	}
}
