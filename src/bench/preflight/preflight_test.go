// SPDX-License-Identifier: LGPL-2.1-or-later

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
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/runner"
)

type mockBucketChecker struct {
	empty            bool
	err              error
	lifecyclePresent bool
	lifecycleConfig  *config.LifecycleConfig
	lifecycleErr     error
}

func (m *mockBucketChecker) IsBucketEmpty(ctx context.Context, bucket string) (bool, error) {
	return m.empty, m.err
}

func (m *mockBucketChecker) GetBucketLifecycle(ctx context.Context, bucket string) (*config.LifecycleConfig, bool, error) {
	if m.lifecycleErr != nil {
		return nil, false, m.lifecycleErr
	}
	if m.lifecyclePresent {
		return m.lifecycleConfig, true, nil
	}
	return nil, false, nil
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
			System:                 "agent",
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

// U-L-07: agent: bucket has a lifecycle → exit 1, no manifest; NoSuchLifecycleConfiguration → continues and the manifest has system = "agent", day_seconds_source = "agent_mode_get"; other S3 error → exit 1 and bucket_lifecycle.json has present = null
func TestUL07_AgentBucketLifecyclePreflight(t *testing.T) {
	ctx := context.Background()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	makeValidScript := func(testDir string) string {
		scriptPath := filepath.Join(testDir, "script.sh")
		validStartedAt := time.Now().UTC().Add(-60 * time.Second).Format(time.RFC3339)
		code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "ceph versions"; then
    echo '{"overall":{"ceph version 18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "ceph -s"; then
    echo '{"health":{"status":"HEALTH_OK"}}'
    exit 0
fi
if echo "$@" | grep -q "ceph health detail"; then
    echo '{"status":"HEALTH_OK"}'
    exit 0
fi
if echo "$@" | grep -q "ceph df"; then
    echo '{"pools":[]}'
    exit 0
fi
if echo "$@" | grep -q "osd pool ls detail"; then
    echo '[]'
    exit 0
fi
if echo "$@" | grep -q "zonegroup placement list"; then
    echo '[]'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    date +%%s.%%N
    exit 0
fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"sha256:img-agent","Image":"sha256:img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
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
    echo 'warp version v1.6.1'
    exit 0
fi
exit 0
`, validStartedAt)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)
		return scriptPath
	}

	makeCfg := func(testDir, scriptPath string) *config.Config {
		provFile := filepath.Join(testDir, "prov.json")
		_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"sha256:img-agent"}}}`), 0o644)
		return &config.Config{
			System:                 "agent",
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

	// 1. Bucket has a lifecycle → exit 1, no manifest, bucket_lifecycle.json has present = true
	t.Run("bucket_has_lifecycle", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeValidScript(testDir)
		cfg := makeCfg(testDir, script)
		runID := "RUN_LC_PRESENT"
		r := runner.NewRunner(filepath.Join(testDir, runID))
		checker := &mockBucketChecker{
			empty:            true,
			lifecyclePresent: true,
			lifecycleConfig: &config.LifecycleConfig{
				ID:     "rule1",
				Status: "Enabled",
				Prefix: "",
				Transitions: []config.LifecycleTransition{
					{Days: 1, StorageClass: "COLD"},
				},
			},
		}

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatalf("expected error when bucket has lifecycle, got nil")
		}

		// manifest.json must NOT exist
		mPath := filepath.Join(testDir, runID, "manifest.json")
		if _, err := os.Stat(mPath); err == nil {
			t.Errorf("manifest.json should not exist on failure")
		}

		// bucket_lifecycle.json must exist with present = true
		blPath := filepath.Join(testDir, runID, "preflight", "bucket_lifecycle.json")
		blData, err := os.ReadFile(blPath)
		if err != nil {
			t.Fatalf("failed to read bucket_lifecycle.json: %v", err)
		}
		var blOut BucketLifecycleOutput
		if err := json.Unmarshal(blData, &blOut); err != nil {
			t.Fatalf("failed to parse bucket_lifecycle.json: %v", err)
		}
		if blOut.Present == nil || *blOut.Present != true {
			t.Errorf("expected present=true, got %v", blOut.Present)
		}
		if blOut.Configuration == nil || blOut.Configuration.ID != "rule1" {
			t.Errorf("expected configuration ID='rule1', got %+v", blOut.Configuration)
		}
	})

	// 2. NoSuchLifecycleConfiguration → continues, manifest has system="agent", day_seconds_source="agent_mode_get"
	t.Run("no_lifecycle_configuration", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeValidScript(testDir)
		cfg := makeCfg(testDir, script)
		runID := "RUN_LC_ABSENT"
		r := runner.NewRunner(filepath.Join(testDir, runID))
		checker := &mockBucketChecker{
			empty:            true,
			lifecyclePresent: false,
		}

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err != nil {
			t.Fatalf("expected success when bucket has no lifecycle, got: %v", err)
		}

		// manifest.json must exist
		mPath := filepath.Join(testDir, runID, "manifest.json")
		mData, err := os.ReadFile(mPath)
		if err != nil {
			t.Fatalf("failed to read manifest.json: %v", err)
		}
		var manifest map[string]any
		if err := json.Unmarshal(mData, &manifest); err != nil {
			t.Fatalf("failed to parse manifest.json: %v", err)
		}
		if manifest["system"] != "agent" {
			t.Errorf("expected system='agent', got %v", manifest["system"])
		}
		if manifest["day_seconds_source"] != "agent_mode_get" {
			t.Errorf("expected day_seconds_source='agent_mode_get', got %v", manifest["day_seconds_source"])
		}

		// bucket_lifecycle.json must exist with present = false
		blPath := filepath.Join(testDir, runID, "preflight", "bucket_lifecycle.json")
		blData, err := os.ReadFile(blPath)
		if err != nil {
			t.Fatalf("failed to read bucket_lifecycle.json: %v", err)
		}
		var blOut BucketLifecycleOutput
		if err := json.Unmarshal(blData, &blOut); err != nil {
			t.Fatalf("failed to parse bucket_lifecycle.json: %v", err)
		}
		if blOut.Present == nil || *blOut.Present != false {
			t.Errorf("expected present=false, got %v", blOut.Present)
		}
	})

	// 3. Other S3 error → exit 1 and bucket_lifecycle.json has present = null
	t.Run("other_s3_error", func(t *testing.T) {
		testDir := t.TempDir()
		script := makeValidScript(testDir)
		cfg := makeCfg(testDir, script)
		runID := "RUN_LC_ERROR"
		r := runner.NewRunner(filepath.Join(testDir, runID))
		checker := &mockBucketChecker{
			empty:        true,
			lifecycleErr: fmt.Errorf("network connection error to S3 endpoint"),
		}

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatalf("expected error on S3 lifecycle error, got nil")
		}

		// manifest.json must NOT exist
		mPath := filepath.Join(testDir, runID, "manifest.json")
		if _, err := os.Stat(mPath); err == nil {
			t.Errorf("manifest.json should not exist on failure")
		}

		// bucket_lifecycle.json must exist with present = null
		blPath := filepath.Join(testDir, runID, "preflight", "bucket_lifecycle.json")
		blData, err := os.ReadFile(blPath)
		if err != nil {
			t.Fatalf("failed to read bucket_lifecycle.json: %v", err)
		}
		var blOut BucketLifecycleOutput
		if err := json.Unmarshal(blData, &blOut); err != nil {
			t.Fatalf("failed to parse bucket_lifecycle.json: %v", err)
		}
		if blOut.Present != nil {
			t.Errorf("expected present=null, got %v", *blOut.Present)
		}
		if !strings.Contains(blOut.Error, "network connection error") {
			t.Errorf("expected error to contain 'network connection error', got %q", blOut.Error)
		}
	})
}

// U-L-19: DefaultS3BucketChecker with a real S3 client pointed at httptest.Server:
// (a) 404 XML Code=NoSuchLifecycleConfiguration;
// (b) 403 XML Code=AccessDenied, Message contains NoSuchLifecycleConfiguration;
// (c) server already closed (transport error).
// Run through agent preflight with a fake runner:
// (a) continues, bucket_lifecycle.json present = false;
// (b), (c) exit 1, file has present = null and a non-empty error, no manifest.json.
func TestUL19_S3BucketCheckerErrorCodes(t *testing.T) {
	ctx := context.Background()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	makeValidScript := func(testDir string) string {
		scriptPath := filepath.Join(testDir, "script.sh")
		validStartedAt := time.Now().UTC().Add(-60 * time.Second).Format(time.RFC3339)
		code := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "ceph versions"; then echo '{"overall":{"ceph version 18.2.5":1}}'; exit 0; fi
if echo "$@" | grep -q "ceph -s"; then echo '{"health":{"status":"HEALTH_OK"}}'; exit 0; fi
if echo "$@" | grep -q "ceph health detail"; then echo '{"status":"HEALTH_OK"}'; exit 0; fi
if echo "$@" | grep -q "ceph df"; then echo '{"pools":[]}'; exit 0; fi
if echo "$@" | grep -q "osd pool ls detail"; then echo '[]'; exit 0; fi
if echo "$@" | grep -q "zonegroup placement list"; then echo '[]'; exit 0; fi
if echo "$@" | grep -q "date"; then date +%%%%s.%%%%N; exit 0; fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"sha256:img-agent","Image":"sha256:img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then echo '{"day_seconds":60}'; exit 0; fi
if echo "$@" | grep -q "cat"; then echo '{"valid":"cfg"}'; exit 0; fi
if echo "$@" | grep -q "bucket stats"; then echo '{"placement_rule":"intelligent-tiering"}'; exit 0; fi
if echo "$@" | grep -q "warp-version"; then echo 'warp version v1.6.1'; exit 0; fi
exit 0
`, validStartedAt)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)
		return scriptPath
	}

	makeCfg := func(testDir, scriptPath, endpoint string) *config.Config {
		provFile := filepath.Join(testDir, "prov.json")
		_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"sha256:img-agent"}}}`), 0o644)
		return &config.Config{
			System:                 "agent",
			EvidenceRoot:           testDir,
			S3Endpoints:            []string{endpoint},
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

	const emptyBucketXML = `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Name>bench-it</Name>
    <MaxKeys>1</MaxKeys>
    <IsTruncated>false</IsTruncated>
</ListBucketResult>`

	// (a) 404 XML Code=NoSuchLifecycleConfiguration
	t.Run("404_NoSuchLifecycleConfiguration", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("lifecycle") {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<Error>
    <Code>NoSuchLifecycleConfiguration</Code>
    <Message>The lifecycle configuration does not exist</Message>
    <BucketName>bench-it</BucketName>
    <RequestId>req-1</RequestId>
    <HostId>host-1</HostId>
</Error>`))
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(emptyBucketXML))
		}))
		defer ts.Close()

		testDir := t.TempDir()
		script := makeValidScript(testDir)
		cfg := makeCfg(testDir, script, ts.URL)
		runID := "RUN_U19_A"
		r := runner.NewRunner(filepath.Join(testDir, runID))

		s3Client := DefaultS3Client(ts.URL, "default", "dummy_ak", "dummy_sk")
		checker := NewDefaultS3BucketChecker(s3Client)

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err != nil {
			t.Fatalf("expected preflight to continue (exit 0), got err: %v", err)
		}

		// bucket_lifecycle.json present = false
		blPath := filepath.Join(testDir, runID, "preflight", "bucket_lifecycle.json")
		blData, err := os.ReadFile(blPath)
		if err != nil {
			t.Fatalf("failed to read bucket_lifecycle.json: %v", err)
		}
		var blOut BucketLifecycleOutput
		if err := json.Unmarshal(blData, &blOut); err != nil {
			t.Fatalf("failed to parse bucket_lifecycle.json: %v", err)
		}
		if blOut.Present == nil || *blOut.Present != false {
			t.Errorf("expected present=false, got %v", blOut.Present)
		}
		if blOut.Error != "" {
			t.Errorf("expected empty error, got %q", blOut.Error)
		}

		// manifest.json must exist
		mPath := filepath.Join(testDir, runID, "manifest.json")
		if _, err := os.Stat(mPath); err != nil {
			t.Errorf("manifest.json must exist for successful preflight")
		}
	})

	// (b) 403 XML Code=AccessDenied, Message contains NoSuchLifecycleConfiguration
	t.Run("403_AccessDenied_With_NoSuchLifecycleConfiguration_Message", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("lifecycle") {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<Error>
    <Code>AccessDenied</Code>
    <Message>Access Denied NoSuchLifecycleConfiguration</Message>
    <BucketName>bench-it</BucketName>
    <RequestId>req-2</RequestId>
    <HostId>host-2</HostId>
</Error>`))
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(emptyBucketXML))
		}))
		defer ts.Close()

		testDir := t.TempDir()
		script := makeValidScript(testDir)
		cfg := makeCfg(testDir, script, ts.URL)
		runID := "RUN_U19_B"
		r := runner.NewRunner(filepath.Join(testDir, runID))

		s3Client := DefaultS3Client(ts.URL, "default", "dummy_ak", "dummy_sk")
		checker := NewDefaultS3BucketChecker(s3Client)

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatalf("expected preflight to fail (exit 1), got nil")
		}

		// bucket_lifecycle.json present = null, error not empty
		blPath := filepath.Join(testDir, runID, "preflight", "bucket_lifecycle.json")
		blData, err := os.ReadFile(blPath)
		if err != nil {
			t.Fatalf("failed to read bucket_lifecycle.json: %v", err)
		}
		var blOut BucketLifecycleOutput
		if err := json.Unmarshal(blData, &blOut); err != nil {
			t.Fatalf("failed to parse bucket_lifecycle.json: %v", err)
		}
		if blOut.Present != nil {
			t.Errorf("expected present=null, got %v", *blOut.Present)
		}
		if blOut.Error == "" {
			t.Errorf("expected error not empty in bucket_lifecycle.json")
		}

		// manifest.json must NOT exist
		mPath := filepath.Join(testDir, runID, "manifest.json")
		if _, err := os.Stat(mPath); err == nil {
			t.Errorf("manifest.json must NOT exist on failure")
		}
	})

	// (c) server already closed (transport error)
	t.Run("transport_error_server_closed", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("lifecycle") {
				hj, ok := w.(http.Hijacker)
				if ok {
					conn, _, _ := hj.Hijack()
					_ = conn.Close()
					return
				}
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(emptyBucketXML))
		}))
		defer ts.Close()

		testDir := t.TempDir()
		script := makeValidScript(testDir)
		cfg := makeCfg(testDir, script, ts.URL)
		runID := "RUN_U19_C"
		r := runner.NewRunner(filepath.Join(testDir, runID))

		s3Client := DefaultS3Client(ts.URL, "default", "dummy_ak", "dummy_sk")
		checker := NewDefaultS3BucketChecker(s3Client)

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatalf("expected preflight to fail (exit 1), got nil")
		}

		// bucket_lifecycle.json present = null, error not empty
		blPath := filepath.Join(testDir, runID, "preflight", "bucket_lifecycle.json")
		blData, err := os.ReadFile(blPath)
		if err != nil {
			t.Fatalf("failed to read bucket_lifecycle.json: %v", err)
		}
		var blOut BucketLifecycleOutput
		if err := json.Unmarshal(blData, &blOut); err != nil {
			t.Fatalf("failed to parse bucket_lifecycle.json: %v", err)
		}
		if blOut.Present != nil {
			t.Errorf("expected present=null, got %v", *blOut.Present)
		}
		if blOut.Error == "" {
			t.Errorf("expected error not empty in bucket_lifecycle.json")
		}

		// manifest.json must NOT exist
		mPath := filepath.Join(testDir, runID, "manifest.json")
		if _, err := os.Stat(mPath); err == nil {
			t.Errorf("manifest.json must NOT exist on failure")
		}
	})
}

// B-SS-02: 2 agent hosts: mock runner receives label agent-mode-get-<host> for both;
// same day_seconds -> passes step 7; different -> error contains agents disagree on day_seconds and both host=value.
func TestSS_B02_ModeGetPerAgent(t *testing.T) {
	ctx := context.Background()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	make2AgentEnv := func(testDir string, daySec1, daySec2 int64) (*config.Config, *runner.Runner, string) {
		provFile := filepath.Join(testDir, "prov.json")
		_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"sha256:img-agent"},"transitiond":{"image_id":"sha256:img-agent"},"ingress":{"image_id":"sha256:img-agent"}}}`), 0o644)

		_ = os.WriteFile(filepath.Join(testDir, "mode_1.json"), []byte(fmt.Sprintf(`{"day_seconds":%d}`, daySec1)), 0o644)
		_ = os.WriteFile(filepath.Join(testDir, "mode_2.json"), []byte(fmt.Sprintf(`{"day_seconds":%d}`, daySec2)), 0o644)
		_ = os.WriteFile(filepath.Join(testDir, "cat_1.json"), []byte(`{"agent_shard_count":2,"agent_shard_index":0}`), 0o644)
		_ = os.WriteFile(filepath.Join(testDir, "cat_2.json"), []byte(`{"agent_shard_count":2,"agent_shard_index":1}`), 0o644)

		validStartedAt := time.Now().UTC().Add(-60 * time.Second).Format(time.RFC3339)
		scriptPath := filepath.Join(testDir, "script.sh")
		code := fmt.Sprintf(`#!/bin/sh
DIR="%s"
if echo "$@" | grep -q "ceph versions"; then echo '{"overall":{"ceph version 18.2.5":1}}'; exit 0; fi
if echo "$@" | grep -q "ceph -s"; then echo '{"health":{"status":"HEALTH_OK"}}'; exit 0; fi
if echo "$@" | grep -q "ceph health detail"; then echo '{"status":"HEALTH_OK"}'; exit 0; fi
if echo "$@" | grep -q "ceph df"; then echo '{"pools":[]}'; exit 0; fi
if echo "$@" | grep -q "osd pool ls detail"; then echo '[]'; exit 0; fi
if echo "$@" | grep -q "zonegroup placement list"; then echo '[]'; exit 0; fi
if echo "$@" | grep -q "date"; then date +%%%%s.%%%%N; exit 0; fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"sha256:img-agent","Image":"sha256:img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    if [ ! -f "$DIR/mode_called" ]; then
        touch "$DIR/mode_called"
        cat "$DIR/mode_1.json"
    else
        cat "$DIR/mode_2.json"
    fi
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    if echo "$@" | grep -q "rgw-tiering-agent"; then
        if [ ! -f "$DIR/cat_agent_called" ]; then
            touch "$DIR/cat_agent_called"
            cat "$DIR/cat_1.json"
        else
            cat "$DIR/cat_2.json"
        fi
        exit 0
    fi
    echo '{"status":"ok"}'
    exit 0
fi
if echo "$@" | grep -q "bucket stats"; then echo '{"placement_rule":"intelligent-tiering"}'; exit 0; fi
if echo "$@" | grep -q "warp-version"; then echo 'warp version v1.6.1'; exit 0; fi
exit 0
`, testDir, validStartedAt)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)

		cfg := &config.Config{
			System:                 "agent",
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
				{Name: "agent-1", Address: "local", Components: []string{"agent", "transitiond"}},
				{Name: "agent-2", Address: "local", Components: []string{"agent", "transitiond"}},
				{Name: "ingress-1", Address: "local", Components: []string{"ingress"}},
			},
		}
		runID := "RUN_B02"
		r := runner.NewRunner(filepath.Join(testDir, runID))
		return cfg, r, runID
	}

	t.Run("same day_seconds", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := make2AgentEnv(testDir, 60, 60)
		checker := &mockBucketChecker{empty: true}

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err != nil {
			t.Fatalf("expected preflight to succeed, got: %v", err)
		}

		cmdsDir := filepath.Join(testDir, runID, "commands")
		entries, err := os.ReadDir(cmdsDir)
		if err != nil {
			t.Fatalf("failed to read commands dir: %v", err)
		}
		found1 := false
		found2 := false
		for _, e := range entries {
			if strings.Contains(e.Name(), "agent-mode-get-agent-1") {
				found1 = true
			}
			if strings.Contains(e.Name(), "agent-mode-get-agent-2") {
				found2 = true
			}
		}
		if !found1 {
			t.Errorf("missing command transcript for agent-mode-get-agent-1 in %s", cmdsDir)
		}
		if !found2 {
			t.Errorf("missing command transcript for agent-mode-get-agent-2 in %s", cmdsDir)
		}
	})

	t.Run("different day_seconds", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := make2AgentEnv(testDir, 60, 120)
		checker := &mockBucketChecker{empty: true}

		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatalf("expected preflight error for differing day_seconds, got nil")
		}

		if !strings.Contains(err.Error(), "agents disagree on day_seconds") {
			t.Errorf("error does not contain 'agents disagree on day_seconds': %v", err)
		}
		if !strings.Contains(err.Error(), "agent-1=60") || !strings.Contains(err.Error(), "agent-2=120") {
			t.Errorf("error does not contain both host=value (agent-1=60, agent-2=120): %v", err)
		}

		cmdsDir := filepath.Join(testDir, runID, "commands")
		entries, err := os.ReadDir(cmdsDir)
		if err != nil {
			t.Fatalf("failed to read commands dir: %v", err)
		}
		found1 := false
		found2 := false
		for _, e := range entries {
			if strings.Contains(e.Name(), "agent-mode-get-agent-1") {
				found1 = true
			}
			if strings.Contains(e.Name(), "agent-mode-get-agent-2") {
				found2 = true
			}
		}
		if !found1 {
			t.Errorf("missing command transcript for agent-mode-get-agent-1 in %s", cmdsDir)
		}
		if !found2 {
			t.Errorf("missing command transcript for agent-mode-get-agent-2 in %s", cmdsDir)
		}
	})
}

// B-SS-03: 2 agent hosts: index 0/1 count 2 -> valid agent_shards.json;
// count 1 at one host -> expected 2 error; same index -> share error; index 2 -> outside error;
// missing both keys on both hosts -> expected 2 error; 1 agent host missing keys -> valid (count 1, index 0).
func TestSS_B03_AgentShardCheck(t *testing.T) {
	ctx := context.Background()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	setupEnv := func(testDir, cat1, cat2 string, singleAgent bool) (*config.Config, *runner.Runner, string) {
		provFile := filepath.Join(testDir, "prov.json")
		_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"sha256:img-agent"},"transitiond":{"image_id":"sha256:img-agent"},"ingress":{"image_id":"sha256:img-agent"}}}`), 0o644)

		_ = os.WriteFile(filepath.Join(testDir, "mode.json"), []byte(`{"day_seconds":60}`), 0o644)
		_ = os.WriteFile(filepath.Join(testDir, "cat_1.json"), []byte(cat1), 0o644)
		_ = os.WriteFile(filepath.Join(testDir, "cat_2.json"), []byte(cat2), 0o644)

		validStartedAt := time.Now().UTC().Add(-60 * time.Second).Format(time.RFC3339)
		scriptPath := filepath.Join(testDir, "script.sh")
		code := fmt.Sprintf(`#!/bin/sh
DIR="%s"
if echo "$@" | grep -q "ceph versions"; then echo '{"overall":{"ceph version 18.2.5":1}}'; exit 0; fi
if echo "$@" | grep -q "ceph -s"; then echo '{"health":{"status":"HEALTH_OK"}}'; exit 0; fi
if echo "$@" | grep -q "ceph health detail"; then echo '{"status":"HEALTH_OK"}'; exit 0; fi
if echo "$@" | grep -q "ceph df"; then echo '{"pools":[]}'; exit 0; fi
if echo "$@" | grep -q "osd pool ls detail"; then echo '[]'; exit 0; fi
if echo "$@" | grep -q "zonegroup placement list"; then echo '[]'; exit 0; fi
if echo "$@" | grep -q "date"; then date +%%%%s.%%%%N; exit 0; fi
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"sha256:img-agent","Image":"sha256:img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    cat "$DIR/mode.json"
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    if echo "$@" | grep -q "rgw-tiering-agent"; then
        if [ ! -f "$DIR/cat_agent_called" ]; then
            touch "$DIR/cat_agent_called"
            cat "$DIR/cat_1.json"
        else
            cat "$DIR/cat_2.json"
        fi
        exit 0
    fi
    echo '{"status":"ok"}'
    exit 0
fi
if echo "$@" | grep -q "bucket stats"; then echo '{"placement_rule":"intelligent-tiering"}'; exit 0; fi
if echo "$@" | grep -q "warp-version"; then echo 'warp version v1.6.1'; exit 0; fi
exit 0
`, testDir, validStartedAt)
		_ = os.WriteFile(scriptPath, []byte(code), 0o755)

		var hosts []config.HostConfig
		if singleAgent {
			hosts = []config.HostConfig{
				{Name: "agent-1", Address: "local", Components: []string{"agent", "transitiond"}},
				{Name: "ingress-1", Address: "local", Components: []string{"ingress"}},
			}
		} else {
			hosts = []config.HostConfig{
				{Name: "agent-1", Address: "local", Components: []string{"agent", "transitiond"}},
				{Name: "agent-2", Address: "local", Components: []string{"agent", "transitiond"}},
				{Name: "ingress-1", Address: "local", Components: []string{"ingress"}},
			}
		}

		cfg := &config.Config{
			System:                 "agent",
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
			Hosts:                  hosts,
		}
		runID := "RUN_B03"
		r := runner.NewRunner(filepath.Join(testDir, runID))
		return cfg, r, runID
	}

	checker := &mockBucketChecker{empty: true}

	t.Run("index 0/1 count 2 valid", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := setupEnv(testDir, `{"agent_shard_count":2,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":1}`, false)
		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err != nil {
			t.Fatalf("expected preflight to succeed, got: %v", err)
		}
		shardsPath := filepath.Join(testDir, runID, "preflight", "agent_shards.json")
		data, err := os.ReadFile(shardsPath)
		if err != nil {
			t.Fatalf("failed to read agent_shards.json: %v", err)
		}
		var records []struct {
			Host       string `json:"host"`
			ShardCount int    `json:"shard_count"`
			ShardIndex int    `json:"shard_index"`
		}
		if err := json.Unmarshal(data, &records); err != nil {
			t.Fatalf("failed to parse agent_shards.json: %v", err)
		}
		if len(records) != 2 {
			t.Fatalf("expected 2 records, got %d", len(records))
		}
		if records[0].Host != "agent-1" || records[0].ShardCount != 2 || records[0].ShardIndex != 0 {
			t.Errorf("unexpected record 0: %+v", records[0])
		}
		if records[1].Host != "agent-2" || records[1].ShardCount != 2 || records[1].ShardIndex != 1 {
			t.Errorf("unexpected record 1: %+v", records[1])
		}
	})

	t.Run("count 1 at one host", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := setupEnv(testDir, `{"agent_shard_count":1,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":1}`, false)
		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "agent agent-1 has agent_shard_count 1, expected 2 (number of agent hosts)"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got: %v", expectedErr, err)
		}
	})

	t.Run("same index", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := setupEnv(testDir, `{"agent_shard_count":2,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":0}`, false)
		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "agents agent-1 and agent-2 share agent_shard_index 0"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got: %v", expectedErr, err)
		}
	})

	t.Run("index 2 outside", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := setupEnv(testDir, `{"agent_shard_count":2,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":2}`, false)
		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "agent agent-2 has agent_shard_index 2 outside [0,2)"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got: %v", expectedErr, err)
		}
	})

	t.Run("missing both keys on both hosts", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := setupEnv(testDir, `{}`, `{}`, false)
		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "agent agent-1 has agent_shard_count 1, expected 2 (number of agent hosts)"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got: %v", expectedErr, err)
		}
	})

	t.Run("1 agent host missing keys valid", func(t *testing.T) {
		testDir := t.TempDir()
		cfg, r, runID := setupEnv(testDir, `{}`, ``, true)
		err := ExecutePreflight(ctx, cfg, r, runID, checker)
		if err != nil {
			t.Fatalf("expected preflight to succeed, got: %v", err)
		}
		shardsPath := filepath.Join(testDir, runID, "preflight", "agent_shards.json")
		data, err := os.ReadFile(shardsPath)
		if err != nil {
			t.Fatalf("failed to read agent_shards.json: %v", err)
		}
		var records []struct {
			Host       string `json:"host"`
			ShardCount int    `json:"shard_count"`
			ShardIndex int    `json:"shard_index"`
		}
		if err := json.Unmarshal(data, &records); err != nil {
			t.Fatalf("failed to parse agent_shards.json: %v", err)
		}
		if len(records) != 1 {
			t.Fatalf("expected 1 record, got %d", len(records))
		}
		if records[0].Host != "agent-1" || records[0].ShardCount != 1 || records[0].ShardIndex != 0 {
			t.Errorf("unexpected record 0: %+v", records[0])
		}
	})

	t.Run("null and non-integer shard fields rejected", func(t *testing.T) {
		// host 1 with "agent_shard_count": null -> error contains "has invalid agent_shard_count: must be a JSON integer"
		testDir1 := t.TempDir()
		cfg1, r1, runID1 := setupEnv(testDir1, `{"agent_shard_count":null,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":1}`, false)
		err1 := ExecutePreflight(ctx, cfg1, r1, runID1, checker)
		if err1 == nil {
			t.Fatal("expected error for null agent_shard_count, got nil")
		}
		if !strings.Contains(err1.Error(), "has invalid agent_shard_count: must be a JSON integer") {
			t.Errorf("expected error containing 'has invalid agent_shard_count: must be a JSON integer', got: %v", err1)
		}

		// host 2 with "agent_shard_index": "1" -> error contains "has invalid agent_shard_index: must be a JSON integer"
		testDir2 := t.TempDir()
		cfg2, r2, runID2 := setupEnv(testDir2, `{"agent_shard_count":2,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":"1"}`, false)
		err2 := ExecutePreflight(ctx, cfg2, r2, runID2, checker)
		if err2 == nil {
			t.Fatal("expected error for string agent_shard_index, got nil")
		}
		if !strings.Contains(err2.Error(), "has invalid agent_shard_index: must be a JSON integer") {
			t.Errorf("expected error containing 'has invalid agent_shard_index: must be a JSON integer', got: %v", err2)
		}

		// "agent_shard_index": 1.5 -> error contains "has invalid agent_shard_index: must be a JSON integer"
		testDir3 := t.TempDir()
		cfg3, r3, runID3 := setupEnv(testDir3, `{"agent_shard_count":2,"agent_shard_index":0}`, `{"agent_shard_count":2,"agent_shard_index":1.5}`, false)
		err3 := ExecutePreflight(ctx, cfg3, r3, runID3, checker)
		if err3 == nil {
			t.Fatal("expected error for float agent_shard_index, got nil")
		}
		if !strings.Contains(err3.Error(), "has invalid agent_shard_index: must be a JSON integer") {
			t.Errorf("expected error containing 'has invalid agent_shard_index: must be a JSON integer', got: %v", err3)
		}
	})
}
