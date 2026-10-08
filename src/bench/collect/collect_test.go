package collect

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
func TestU16_CollectErrorsAndChecks(t *testing.T) {
	ctx := context.Background()

	t.Run("container_id_mismatch", func(t *testing.T) {
		tmpDir := t.TempDir()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
  echo '[{"Id":"c_agent_NEW_ID","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
  echo '[{"Id":"c_ingress_OK","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs"; then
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
				{"host": "h1", "component": "agent", "container_id": "c_agent_ORIGINAL"},
				{"host": "h2", "component": "ingress", "container_id": "c_ingress_OK"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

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
		if ccList[0].OK != false || ccList[0].PreflightID != "c_agent_ORIGINAL" || ccList[0].PostID != "c_agent_NEW_ID" {
			t.Errorf("expected agent check to be false with mismatched IDs, got %+v", ccList[0])
		}
		if ccList[1].OK != true || ccList[1].PostID != "c_ingress_OK" {
			t.Errorf("expected ingress check to be true, got %+v", ccList[1])
		}

		// Verify log of the other container was still written
		ingressLog := filepath.Join(tmpDir, "logs", "h2", "rgw-tiering-ingress.stdout.log")
		if _, statErr := os.Stat(ingressLog); statErr != nil {
			t.Errorf("expected ingress log to be written despite agent mismatch, got err: %v", statErr)
		}

		// Verify collect_errors.json
		errData, err := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if err != nil {
			t.Fatal(err)
		}
		var errs []CollectError
		_ = json.Unmarshal(errData, &errs)
		foundCCError := false
		for _, e := range errs {
			if e.Step == "containers_check" && e.Container == "rgw-tiering-agent" {
				foundCCError = true
			}
		}
		if !foundCCError {
			t.Errorf("expected containers_check error in collect_errors.json, got: %s", string(errData))
		}
	})

	t.Run("docker_logs_error", func(t *testing.T) {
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
  echo 'docker daemon log failure' >&2
  exit 1
fi
if echo "$@" | grep -q "logs --timestamps rgw-tiering-ingress"; then
  echo '2026-10-08T12:00:00Z ingress ready'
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
			t.Fatalf("expected collect error when docker logs fails")
		}

		// Verify ingress log was still written
		ingressLog := filepath.Join(tmpDir, "logs", "h2", "rgw-tiering-ingress.stdout.log")
		content, statErr := os.ReadFile(ingressLog)
		if statErr != nil || !strings.Contains(string(content), "ingress ready") {
			t.Errorf("expected ingress log to be written, statErr: %v, content: %s", statErr, string(content))
		}

		// Verify collect_errors.json
		errData, _ := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		var errs []CollectError
		_ = json.Unmarshal(errData, &errs)
		foundLogError := false
		for _, e := range errs {
			if e.Step == "logs" && e.Container == "rgw-tiering-agent" {
				foundLogError = true
			}
		}
		if !foundLogError {
			t.Errorf("expected logs error in collect_errors.json, got: %s", string(errData))
		}
	})

	t.Run("stdout_log_empty", func(t *testing.T) {
		tmpDir := t.TempDir()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect"; then
  echo '[{"Id":"c_agent_1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs"; then
  exit 0
fi
exit 0
`
		_ = os.WriteFile(scriptPath, []byte(scriptContent), 0o755)

		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c_agent_1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		cfg := &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: "",
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
			},
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected error when stdout log is empty")
		}

		errData, _ := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if !strings.Contains(string(errData), "stdout log is empty") {
			t.Errorf("expected 'stdout log is empty' in collect_errors.json, got: %s", string(errData))
		}
	})

	t.Run("prometheus_500", func(t *testing.T) {
		tmpDir := t.TempDir()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "internal server error", http.StatusInternalServerError)
		}))
		defer ts.Close()

		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect"; then
  echo '[{"Id":"c1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs"; then
  echo '2026-10-08T12:00:00Z valid'
  exit 0
fi
exit 0
`
		_ = os.WriteFile(scriptPath, []byte(scriptContent), 0o755)
		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		cfg := &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: ts.URL,
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
			},
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err == nil {
			t.Fatalf("expected error when Prometheus returns 500")
		}

		// Verify status.json has ERROR + reason
		statusData, err := os.ReadFile(filepath.Join(tmpDir, "prometheus", "status.json"))
		if err != nil {
			t.Fatal(err)
		}
		var qStatuses []QueryStatus
		if err := json.Unmarshal(statusData, &qStatuses); err != nil {
			t.Fatal(err)
		}
		if len(qStatuses) == 0 {
			t.Fatalf("expected query statuses in status.json")
		}
		for _, qs := range qStatuses {
			if qs.Status != "ERROR" || !strings.Contains(qs.Reason, "500") {
				t.Errorf("expected ERROR status with 500 reason, got %+v", qs)
			}
		}

		// Verify collect_errors.json
		errData, _ := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		if !strings.Contains(string(errData), `"step": "prometheus"`) {
			t.Errorf("expected prometheus step error in collect_errors.json, got: %s", string(errData))
		}
	})

	t.Run("prometheus_empty_url", func(t *testing.T) {
		tmpDir := t.TempDir()
		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect"; then
  echo '[{"Id":"c1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs"; then
  echo '2026-10-08T12:00:00Z valid'
  exit 0
fi
exit 0
`
		_ = os.WriteFile(scriptPath, []byte(scriptContent), 0o755)
		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		cfg := &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: "", // empty URL
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
			},
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err != nil {
			t.Fatalf("expected nil error when prometheus_url is empty, got: %v", err)
		}

		// Verify status.json has all SKIPPED
		statusData, _ := os.ReadFile(filepath.Join(tmpDir, "prometheus", "status.json"))
		var qStatuses []QueryStatus
		_ = json.Unmarshal(statusData, &qStatuses)
		if len(qStatuses) == 0 {
			t.Fatalf("expected query statuses in status.json")
		}
		for _, qs := range qStatuses {
			if qs.Status != "SKIPPED" {
				t.Errorf("expected SKIPPED status, got %+v", qs)
			}
		}

		// Verify collect_errors.json is empty array
		errData, _ := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		var errs []CollectError
		_ = json.Unmarshal(errData, &errs)
		if len(errs) != 0 {
			t.Errorf("expected 0 errors in collect_errors.json, got: %s", string(errData))
		}
	})

	t.Run("httptest_empty_series", func(t *testing.T) {
		tmpDir := t.TempDir()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}))
		defer ts.Close()

		scriptPath := filepath.Join(tmpDir, "docker_mock.sh")
		scriptContent := `#!/bin/sh
if echo "$@" | grep -q "inspect"; then
  echo '[{"Id":"c1","RestartCount":0,"State":{"Running":true}}]'
  exit 0
fi
if echo "$@" | grep -q "logs"; then
  echo '2026-10-08T12:00:00Z valid'
  exit 0
fi
exit 0
`
		_ = os.WriteFile(scriptPath, []byte(scriptContent), 0o755)
		manifest := map[string]any{
			"images": []map[string]any{
				{"host": "h1", "component": "agent", "container_id": "c1"},
			},
		}
		mData, _ := json.Marshal(manifest)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mData, 0o644)

		cfg := &config.Config{
			DockerCmd:     []string{scriptPath},
			PrometheusURL: ts.URL,
			Hosts: []config.HostConfig{
				{Name: "h1", Address: "local", Components: []string{"agent"}},
			},
		}

		r := runner.NewRunner(tmpDir)
		err := RunCollect(ctx, cfg, tmpDir, r)
		if err != nil {
			t.Fatalf("expected nil error when Prometheus returns empty series, got: %v", err)
		}

		// Verify status.json has all EMPTY
		statusData, _ := os.ReadFile(filepath.Join(tmpDir, "prometheus", "status.json"))
		var qStatuses []QueryStatus
		_ = json.Unmarshal(statusData, &qStatuses)
		if len(qStatuses) == 0 {
			t.Fatalf("expected query statuses in status.json")
		}
		for _, qs := range qStatuses {
			if qs.Status != "EMPTY" {
				t.Errorf("expected EMPTY status, got %+v", qs)
			}
		}

		// Verify collect_errors.json is empty array
		errData, _ := os.ReadFile(filepath.Join(tmpDir, "post", "collect_errors.json"))
		var errs []CollectError
		_ = json.Unmarshal(errData, &errs)
		if len(errs) != 0 {
			t.Errorf("expected 0 errors in collect_errors.json, got: %s", string(errData))
		}
	})
}
