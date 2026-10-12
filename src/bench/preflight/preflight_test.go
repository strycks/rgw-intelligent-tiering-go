package preflight

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/runner"
)

type mockBucketChecker struct {
	empty bool
	err   error
}

func (m *mockBucketChecker) IsBucketEmpty(ctx context.Context, bucket string) (bool, error) {
	return m.empty, m.err
}

// U-14: Fake commands through ExecutePreflight:
// ceph versions exit 1, {}, {"overall":{}}, has version 18.2.4 → exit 1;
// mode get error/bad JSON/day_seconds=0 → exit 1;
// cat config fails or is empty → exit 1;
// custom agent_config_in_container appears in argv of mode get and cat;
// bucket does not exist, wrong placement, not empty → exit 1;
// warp version mismatch → exit 1;
// run directory already exists → exit 1;
// target preflight/ceph_versions.json is a directory → exit 1
func TestU14_PreflightFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	makeConfig := func(testDir, scriptPath string) *config.Config {
		provFile := filepath.Join(testDir, "prov.json")
		_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"img-agent"}}}`), 0o644)
		return &config.Config{
			EvidenceRoot:           testDir,
			S3Endpoints:            []string{"http://127.0.0.1:8080"},
			S3Region:               "default",
			Bucket:                 "bench-it",
			CephCmd:                []string{scriptPath},
			DockerCmd:              []string{scriptPath},
			WarpCmd:                []string{scriptPath, "warp-version"},
			WarpVersion:            "v1.6.1",
			ProvenanceFile:         provFile,
			AgentConfigInContainer: "/etc/rgw-tiering/agent.json",
			Hosts: []config.HostConfig{
				{Name: "host-1", Address: "local", Components: []string{"agent"}},
			},
		}
	}

	// 1. ceph versions exit 1
	t.Run("ceph_versions_exit_1", func(t *testing.T) {
		testDir := t.TempDir()
		script := filepath.Join(testDir, "script.sh")
		_ = os.WriteFile(script, []byte("#!/bin/sh\nexit 1\n"), 0o755)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R1"))
		if err := ExecutePreflight(ctx, cfg, r, "R1", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when ceph versions exits 1")
		}
	})

	// 2. ceph versions returns empty json {}
	t.Run("ceph_versions_empty_json", func(t *testing.T) {
		testDir := t.TempDir()
		script := filepath.Join(testDir, "script.sh")
		_ = os.WriteFile(script, []byte("#!/bin/sh\necho {}\nexit 0\n"), 0o755)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R2"))
		if err := ExecutePreflight(ctx, cfg, r, "R2", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when ceph versions returns {}")
		}
	})

	// 3. ceph versions returns empty overall map {"overall":{}}
	t.Run("ceph_versions_empty_overall", func(t *testing.T) {
		testDir := t.TempDir()
		script := filepath.Join(testDir, "script.sh")
		_ = os.WriteFile(script, []byte("#!/bin/sh\necho '{\"overall\":{}}'\nexit 0\n"), 0o755)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R3"))
		if err := ExecutePreflight(ctx, cfg, r, "R3", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when ceph versions overall is empty")
		}
	})

	// 4. ceph versions has version 18.2.4
	t.Run("ceph_versions_wrong_version", func(t *testing.T) {
		testDir := t.TempDir()
		script := filepath.Join(testDir, "script.sh")
		_ = os.WriteFile(script, []byte("#!/bin/sh\necho '{\"mon\":{\"18.2.4\":1},\"overall\":{\"18.2.4\":1}}'\nexit 0\n"), 0o755)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R4"))
		if err := ExecutePreflight(ctx, cfg, r, "R4", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when ceph versions has 18.2.4")
		}
	})

	// Helper for valid dispatcher except specified behavior
	makeDispatcher := func(testDir, modeGetBody, catConfigBody, bucketStatsBody, warpVerBody string, exitOnModeGet, exitOnCat bool) string {
		script := filepath.Join(testDir, "disp.sh")
		var modeGetLogic string
		if exitOnModeGet {
			modeGetLogic = "exit 1"
		} else {
			modeGetLogic = fmt.Sprintf("echo '%s'\nexit 0", modeGetBody)
		}
		var catLogic string
		if exitOnCat {
			catLogic = "exit 1"
		} else {
			catLogic = fmt.Sprintf("echo '%s'\nexit 0", catConfigBody)
		}

				code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.123'
    exit 0
fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    %s
fi
if echo "$@" | grep -q "cat"; then
    %s
fi
if echo "$@" | grep -q "bucket stats"; then
    echo '%s'
    exit 0
fi
if echo "$@" | grep -q "warp-version"; then
    echo '%s'
    exit 0
fi
exit 0
`, modeGetLogic, catLogic, bucketStatsBody, warpVerBody)
		_ = os.WriteFile(script, []byte(code), 0o755)
		return script
	}

	// 5. mode get exit 1
	t.Run("mode_get_exit_1", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", true, false)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R5"))
		if err := ExecutePreflight(ctx, cfg, r, "R5", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when mode get exits 1")
		}
	})

	// 6. mode get with broken JSON
	t.Run("mode_get_corrupt_json", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "corrupt json", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R6"))
		if err := ExecutePreflight(ctx, cfg, r, "R6", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when mode get returns corrupt json")
		}
	})

	// 7. mode get day_seconds=0
	t.Run("mode_get_day_seconds_zero", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "{\"day_seconds\":0}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R7"))
		if err := ExecutePreflight(ctx, cfg, r, "R7", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when mode get returns day_seconds=0")
		}
	})

	// 8. cat config exit 1
	t.Run("cat_config_exit_1", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "{\"day_seconds\":60}", "", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, true)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R8"))
		if err := ExecutePreflight(ctx, cfg, r, "R8", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when cat config exits 1")
		}
	})

	// 9. cat config empty
	t.Run("cat_config_empty", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "{\"day_seconds\":60}", "", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R9"))
		if err := ExecutePreflight(ctx, cfg, r, "R9", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when cat config is empty")
		}
	})

	// 10. custom agent_config_in_container appears in the transcript argv of mode get AND cat agent
	t.Run("custom_agent_config_transcripts", func(t *testing.T) {
		testDir := t.TempDir()
		customCfg := "/custom/agent/config.json"
		script := makeDispatcher(testDir, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg := makeConfig(testDir, script)
		cfg.AgentConfigInContainer = customCfg

		runID := "R10"
		runDir := filepath.Join(testDir, runID)
		r := runner.NewRunner(runDir)
		if err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		cmdsDir := filepath.Join(runDir, "commands")
		entries, err := os.ReadDir(cmdsDir)
		if err != nil {
			t.Fatal(err)
		}

		var modeGetTranscript, catTranscript *runner.CommandTranscript
		for _, e := range entries {
			if strings.Contains(e.Name(), "agent-mode-get") {
				b, _ := os.ReadFile(filepath.Join(cmdsDir, e.Name()))
				var tr runner.CommandTranscript
				if err := json.Unmarshal(b, &tr); err == nil {
					modeGetTranscript = &tr
				}
			}
			if strings.Contains(e.Name(), "cat-config-host-1-agent") {
				b, _ := os.ReadFile(filepath.Join(cmdsDir, e.Name()))
				var tr runner.CommandTranscript
				if err := json.Unmarshal(b, &tr); err == nil {
					catTranscript = &tr
				}
			}
		}

		if modeGetTranscript == nil {
			t.Fatalf("agent-mode-get transcript not found in commands/")
		}
		modeGetArgvStr := strings.Join(modeGetTranscript.Argv, " ")
		if !strings.Contains(modeGetArgvStr, customCfg) {
			t.Errorf("expected custom config %q in mode get transcript argv, got: %s", customCfg, modeGetArgvStr)
		}

		if catTranscript == nil {
			t.Fatalf("cat-config-host-1-agent transcript not found in commands/")
		}
		catArgvStr := strings.Join(catTranscript.Argv, " ")
		if !strings.Contains(catArgvStr, customCfg) {
			t.Errorf("expected custom config %q in cat transcript argv, got: %s", customCfg, catArgvStr)
		}
	})

	// 11. bucket does not exist, wrong placement, not empty
	t.Run("bucket_checks", func(t *testing.T) {
		// Missing bucket stats
		testDir1 := t.TempDir()
		s1 := makeDispatcher(testDir1, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "", "warp version v1.6.1", false, false)
		cfg1 := makeConfig(testDir1, s1)
		r1 := runner.NewRunner(filepath.Join(testDir1, "R11_1"))
		if err := ExecutePreflight(ctx, cfg1, r1, "R11_1", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when bucket stats is empty")
		}

		// Wrong placement
		testDir2 := t.TempDir()
		s2 := makeDispatcher(testDir2, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"default\"}", "warp version v1.6.1", false, false)
		cfg2 := makeConfig(testDir2, s2)
		r2 := runner.NewRunner(filepath.Join(testDir2, "R11_2"))
		if err := ExecutePreflight(ctx, cfg2, r2, "R11_2", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when bucket placement is wrong")
		}

		// Non-empty bucket
		testDir3 := t.TempDir()
		s3 := makeDispatcher(testDir3, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg3 := makeConfig(testDir3, s3)
		r3 := runner.NewRunner(filepath.Join(testDir3, "R11_3"))
		if err := ExecutePreflight(ctx, cfg3, r3, "R11_3", &mockBucketChecker{empty: false}); err == nil {
			t.Errorf("expected error when bucket is not empty")
		}
	})

	// 12. warp version mismatch
	t.Run("warp_version_mismatch", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.5.0", false, false)
		cfg := makeConfig(testDir, script)
		r := runner.NewRunner(filepath.Join(testDir, "R12"))
		if err := ExecutePreflight(ctx, cfg, r, "R12", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error on warp version mismatch")
		}
	})

	// 13. run directory already exists
	t.Run("run_dir_already_exists", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeDispatcher(testDir, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg := makeConfig(testDir, script)
		runID := "R13"
		_ = os.MkdirAll(filepath.Join(testDir, runID), 0o755)
		r := runner.NewRunner(filepath.Join(testDir, runID))
		if err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when run directory already exists")
		}
	})

	// 14. Target preflight/ceph_versions.json is a directory → exit 1
	t.Run("ceph_versions_dest_is_dir", func(t *testing.T) {
		testDir := t.TempDir()
		runID := "R14"
		runDir := filepath.Join(testDir, runID)

		// Create a dispatcher script that creates the directory preflight/ceph_versions.json during execution
		scriptPath := filepath.Join(testDir, "make_dir.sh")
		code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    mkdir -p "%s/preflight/ceph_versions.json"
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
exit 0
`, runDir)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)

		cfg := makeConfig(testDir, scriptPath)
		r := runner.NewRunner(runDir)
		err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true})
		if err == nil {
			t.Fatalf("expected error when preflight/ceph_versions.json is a directory")
		}
		if !strings.Contains(err.Error(), "ceph_versions.json") {
			t.Errorf("expected error message to contain 'ceph_versions.json', got: %v", err)
		}
	})

	// 15. FIX_v3: Target preflight/bucket_stats.json is a directory → exit 1, error names the path
	t.Run("bucket_stats_dest_is_dir", func(t *testing.T) {
		testDir := t.TempDir()
		runID := "R15_bucket_dir"
		runDir := filepath.Join(testDir, runID)

		scriptPath := filepath.Join(testDir, "make_bucket_dir.sh")
		code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.123'
    exit 0
fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    echo '{"valid":"cfg"}'
    exit 0
fi
if echo "$@" | grep -q "bucket stats"; then
    mkdir -p "%s/preflight/bucket_stats.json"
    echo '{"placement_rule":"intelligent-tiering"}'
    exit 0
fi
if echo "$@" | grep -q "warp-version"; then
    echo 'warp version v1.6.1'
    exit 0
fi
exit 0
`, runDir)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)

		cfg := makeConfig(testDir, scriptPath)
		r := runner.NewRunner(runDir)
		err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true})
		if err == nil {
			t.Fatalf("expected error when preflight/bucket_stats.json is a directory")
		}
		if !strings.Contains(err.Error(), "bucket_stats.json") {
			t.Errorf("expected error message to contain 'bucket_stats.json', got: %v", err)
		}
	})

	// 16. FIX_v3: Mock Prometheus through ExecutePreflight: label API returns 500 → preflight returns nil; target prometheus/availability.json is a directory → preflight returns an error naming the path
	t.Run("mock_prom_label_500_preflight_succeeds", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				http.Error(w, "internal prometheus error", http.StatusInternalServerError)
				return
			}
			http.NotFound(w, r)
		}))
		defer ts.Close()

		testDir := t.TempDir()
		s := makeDispatcher(testDir, "{\"day_seconds\":60}", "{\"valid\":\"cfg\"}", "{\"placement_rule\":\"intelligent-tiering\"}", "warp version v1.6.1", false, false)
		cfg := makeConfig(testDir, s)
		cfg.PrometheusURL = ts.URL
		runID := "R16_prom_500"
		r := runner.NewRunner(filepath.Join(testDir, runID))
		err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true})
		if err != nil {
			t.Fatalf("expected ExecutePreflight to succeed (return nil) when label API returns 500, got: %v", err)
		}
	})

	t.Run("mock_prom_availability_dest_is_dir", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":[]}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer ts.Close()

		testDir := t.TempDir()
		runID := "R16_prom_dir"
		runDir := filepath.Join(testDir, runID)

		scriptPath := filepath.Join(testDir, "make_prom_dir.sh")
		code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.123'
    exit 0
fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    echo '{"valid":"cfg"}'
    exit 0
fi
if echo "$@" | grep -q "bucket stats"; then
    echo '{"placement_rule":"intelligent-tiering"}'
    exit 0
fi
if echo "$@" | grep -q "warp-version"; then
    mkdir -p "%s/prometheus/availability.json"
    echo 'warp version v1.6.1'
    exit 0
fi
exit 0
`, runDir)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)

		cfg := makeConfig(testDir, scriptPath)
		cfg.PrometheusURL = ts.URL
		r := runner.NewRunner(runDir)
		err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true})
		if err == nil {
			t.Fatalf("expected ExecutePreflight to fail when prometheus/availability.json is a directory")
		}
		if !strings.Contains(err.Error(), "availability.json") {
			t.Errorf("expected error to mention 'availability.json', got: %v", err)
		}
	})
}

// B-AB-02: Preflight rejects json-file log driver without max-size or max-file
func TestAB_B02_PreflightRejectsUnboundedLog(t *testing.T) {
	ctx := context.Background()
	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	testCases := []struct {
		name          string
		inspectJSON   string
		expectErrPart string
	}{
		{
			name:          "missing_max_size",
			inspectJSON:   `[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-file":"4"}}}}]`,
			expectErrPart: "unbounded log",
		},
		{
			name:          "missing_max_file",
			inspectJSON:   `[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m"}}}}]`,
			expectErrPart: "unbounded log",
		},
		{
			name:          "both_present",
			inspectJSON:   `[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]`,
			expectErrPart: "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testDir := t.TempDir()
			script := filepath.Join(testDir, "mock.sh")
			code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "ceph -s"; then
    echo '{"health":{"status":"HEALTH_OK"}}'
    exit 0
fi
if echo "$@" | grep -q "ceph health"; then
    echo '{"status":"HEALTH_OK"}'
    exit 0
fi
if echo "$@" | grep -q "ceph df"; then
    echo '{"pools":[]}'
    exit 0
fi
if echo "$@" | grep -q "osd df"; then
    echo '{"nodes":[]}'
    exit 0
fi
if echo "$@" | grep -q "osd perf"; then
    echo '{"osd_perf_infos":[]}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.123'
    exit 0
fi
if echo "$@" | grep -q "inspect"; then
    echo '%s'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    echo '{"valid":"cfg"}'
    exit 0
fi
if echo "$@" | grep -q "bucket stats"; then
    echo '{"placement_rule":"intelligent-tiering"}'
    exit 0
fi
if echo "$@" | grep -q "warp-version"; then
    echo 'warp version v1.6.1 - commit123'
    exit 0
fi
exit 0
`, tc.inspectJSON)
			_ = os.WriteFile(script, []byte(code), 0o755)

			provFile := filepath.Join(testDir, "prov.json")
			_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"img-agent"}}}`), 0o644)
			cfg := &config.Config{
				EvidenceRoot:           testDir,
				S3Endpoints:            []string{"http://127.0.0.1:8080"},
				S3Region:               "default",
				Bucket:                 "bench-it",
				CephCmd:                []string{script},
				DockerCmd:              []string{script},
				WarpCmd:                []string{script, "warp-version"},
				WarpVersion:            "v1.6.1",
				ProvenanceFile:         provFile,
				AgentConfigInContainer: "/etc/rgw-tiering/agent.json",
				Hosts: []config.HostConfig{
					{Name: "host-1", Address: "local", Components: []string{"agent"}},
				},
			}
			r := runner.NewRunner(testDir)
			checker := &mockBucketChecker{empty: true, err: nil}
			err := ExecutePreflight(ctx, cfg, r, "run-test", checker)
			if tc.expectErrPart != "" {
				if err == nil || !strings.Contains(err.Error(), tc.expectErrPart) {
					t.Fatalf("expected error containing %q, got: %v", tc.expectErrPart, err)
				}
			} else {
				if err != nil && strings.Contains(err.Error(), "unbounded log") {
					t.Fatalf("unexpected unbounded log error: %v", err)
				}
			}
		})
	}
}
