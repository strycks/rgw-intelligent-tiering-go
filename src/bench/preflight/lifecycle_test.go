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

func makeLifecycleConfig(testDir, scriptPath, lcFilePath string, daemons []string) *config.Config {
	provFile := filepath.Join(testDir, "prov.json")
	_ = os.WriteFile(provFile, []byte(`{"provenance":{"commit":"abc"}}`), 0o644)
	if len(daemons) == 0 {
		daemons = []string{"client.rgw"}
	}
	return &config.Config{
		System:              "lifecycle",
		EvidenceRoot:        testDir,
		S3Endpoints:         []string{"http://127.0.0.1:8080"},
		S3Region:            "default",
		Bucket:              "bench-lc",
		StorageClasses:      []string{"STANDARD", "COLD", "GLACIER"},
		TargetStorageClass:  "GLACIER",
		LifecycleConfigFile: lcFilePath,
		RgwDaemons:          daemons,
		CephCmd:             []string{scriptPath},
		DockerCmd:           []string{scriptPath},
		WarpCmd:             []string{scriptPath, "warp-version"},
		WarpVersion:         "v1.6.1",
		ProvenanceFile:      provFile,
		Hosts: []config.HostConfig{
			{Name: "host-1", Address: "local", Components: []string{}},
		},
	}
}

func makeLifecycleDispatcher(
	t *testing.T,
	testDir string,
	dockerPsOutput string,
	scriptGetExit int,
	scriptGetOutput string,
	lcIntervals map[string]string,
	cfgGetFail bool,
) string {
	script := filepath.Join(testDir, "dispatcher.sh")

	var casesBuilder strings.Builder
	defaultInterval := "60"
	for who, val := range lcIntervals {
		casesBuilder.WriteString(fmt.Sprintf("            %s) echo %q ;;\n", who, val))
		defaultInterval = val
	}

	code := fmt.Sprintf(`#!/usr/bin/env bash
cmd="$*"
if echo "$cmd" | grep -q "ceph versions"; then
    echo '{"overall":{"ceph version 18.2.5":1}}'
    exit 0
fi
if echo "$cmd" | grep -q "ceph -s"; then
    echo '{"health":{"status":"HEALTH_OK"}}'
    exit 0
fi
if echo "$cmd" | grep -q "ceph health detail"; then
    echo '{}'
    exit 0
fi
if echo "$cmd" | grep -q "ceph df"; then
    echo '{}'
    exit 0
fi
if echo "$cmd" | grep -q "ceph osd pool ls"; then
    echo '[]'
    exit 0
fi
if echo "$cmd" | grep -q "zonegroup placement list"; then
    echo '[]'
    exit 0
fi
if echo "$cmd" | grep -q "date +%%s.%%N"; then
    echo "1728000000.000000000"
    exit 0
fi
if echo "$cmd" | grep -E -q "docker ps|\bps\b"; then
    echo "%s"
    exit 0
fi
if echo "$cmd" | grep -q "radosgw-admin script get"; then
    echo "%s"
    exit %d
fi
if echo "$cmd" | grep -q "ceph config get"; then
    if [ "%t" = "true" ]; then
        exit 1
    fi
    if echo "$cmd" | grep -q "rgw_lc_debug_interval"; then
        who="$(echo "$cmd" | awk '{print $(NF-1)}')"
        case "$who" in
%s
            *) echo "%s" ;;
        esac
        exit 0
    fi
    echo "val"
    exit 0
fi
if echo "$cmd" | grep -q "radosgw-admin bucket stats"; then
    echo '{"placement_rule":"intelligent-tiering"}'
    exit 0
fi
if echo "$cmd" | grep -q "radosgw-admin lc get"; then
    echo '{"bucket":"bench-lc"}'
    exit 0
fi
if echo "$cmd" | grep -q "radosgw-admin lc list"; then
    echo '[]'
    exit 0
fi
if echo "$cmd" | grep -q "warp-version"; then
    echo "warp version v1.6.1"
    exit 0
fi
exit 0
`, dockerPsOutput, scriptGetOutput, scriptGetExit, cfgGetFail, casesBuilder.String(), defaultInterval)

	if err := os.WriteFile(script, []byte(code), 0o755); err != nil {
		t.Fatalf("failed to write dispatcher script: %v", err)
	}
	return script
}

const standardLCJSON = `{
  "Rules": [
    {
      "ID": "rule1",
      "Status": "Enabled",
      "Filter": {"Prefix": ""},
      "Transitions": [
        {"Days": 1, "StorageClass": "COLD"},
        {"Days": 3, "StorageClass": "GLACIER"}
      ]
    }
  ]
}`

// U-L-05: lifecycle with a fake runner: transcript order matches §5.3;
// rgw_lc_config.json, bucket_lifecycle.json, rgw_script_postrequest.json have the right content;
// manifest system, day_seconds = 60, day_seconds_source, images = []
func TestU_L_05_LifecyclePreflightSuccess(t *testing.T) {
	ctx := context.Background()
	testDir := t.TempDir()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	lcFilePath := filepath.Join(testDir, "lc.json")
	if err := os.WriteFile(lcFilePath, []byte(standardLCJSON), 0o644); err != nil {
		t.Fatalf("failed to write lc.json: %v", err)
	}

	scriptPath := makeLifecycleDispatcher(t, testDir, "", 0, "no script exists for context: postrequest\n", map[string]string{"client.rgw": "60"}, false)
	cfg := makeLifecycleConfig(testDir, scriptPath, lcFilePath, []string{"client.rgw"})

	// Setup fake Prometheus server
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1728000000,"1"]}]}}`))
	}))
	defer ts.Close()
	cfg.PrometheusURL = ts.URL

	runID := "RUN_L05"
	r := runner.NewRunner(filepath.Join(testDir, runID))

	expectedLC := &config.LifecycleConfig{
		ID:     "rule1",
		Status: "Enabled",
		Prefix: "",
		Transitions: []config.LifecycleTransition{
			{Days: 1, StorageClass: "COLD"},
			{Days: 3, StorageClass: "GLACIER"},
		},
	}
	checker := &mockBucketChecker{
		empty:            true,
		lifecyclePresent: true,
		lifecycleConfig:  expectedLC,
	}

	err := ExecutePreflight(ctx, cfg, r, runID, checker)
	if err != nil {
		t.Fatalf("ExecutePreflight failed: %v", err)
	}

	runDir := filepath.Join(testDir, runID)

	// 1. Check transcripts sequence & order
	cmdsDir := filepath.Join(runDir, "commands")
	entries, err := os.ReadDir(cmdsDir)
	if err != nil {
		t.Fatalf("failed to read commands dir: %v", err)
	}
	expectedOrder := []string{
		"ceph-versions",
		"ceph-status",
		"ceph-health",
		"ceph-df",
		"ceph-pools",
		"rgw-placement",
		"date-host-1",
		"docker-ps-host-1",
		"rgw-script-get",
		"rgw-config-client.rgw-rgw_lc_debug_interval",
		"rgw-config-client.rgw-rgw_lc_max_worker",
		"rgw-config-client.rgw-rgw_lc_max_wp_worker",
		"rgw-config-client.rgw-rgw_lc_max_objs",
		"rgw-config-client.rgw-rgw_lifecycle_work_time",
		"rgw-config-client.rgw-rgw_lc_lock_max_time",
		"bucket-stats",
		"rgw-lc-get",
		"rgw-lc-list",
		"warp-version",
	}
	if len(entries) < len(expectedOrder) {
		t.Fatalf("too few transcripts: got %d, expected at least %d", len(entries), len(expectedOrder))
	}
	for i, exp := range expectedOrder {
		if !strings.Contains(entries[i].Name(), exp) {
			t.Errorf("transcript %d mismatch: got %s, expected to contain %s", i, entries[i].Name(), exp)
		}
	}

	// 2. Check rgw_script_postrequest.json
	scriptPathJSON := filepath.Join(runDir, "preflight", "rgw_script_postrequest.json")
	sData, err := os.ReadFile(scriptPathJSON)
	if err != nil {
		t.Fatalf("missing rgw_script_postrequest.json: %v", err)
	}
	var sObj struct {
		ExitCode int    `json:"exit_code"`
		Stdout   string `json:"stdout"`
	}
	if err := json.Unmarshal(sData, &sObj); err != nil {
		t.Fatalf("invalid rgw_script_postrequest.json: %v", err)
	}
	if sObj.ExitCode != 0 || strings.TrimSpace(sObj.Stdout) != "no script exists for context: postrequest" {
		t.Errorf("unexpected script get record: %+v", sObj)
	}

	// 3. Check rgw_lc_config.json
	lcCfgPath := filepath.Join(runDir, "preflight", "rgw_lc_config.json")
	lcData, err := os.ReadFile(lcCfgPath)
	if err != nil {
		t.Fatalf("missing rgw_lc_config.json: %v", err)
	}
	var lcCfgMap map[string]map[string]string
	if err := json.Unmarshal(lcData, &lcCfgMap); err != nil {
		t.Fatalf("invalid rgw_lc_config.json: %v", err)
	}
	if lcCfgMap["client.rgw"]["rgw_lc_debug_interval"] != "60" {
		t.Errorf("expected rgw_lc_debug_interval=60, got %q", lcCfgMap["client.rgw"]["rgw_lc_debug_interval"])
	}

	// 4. Check bucket_lifecycle.json
	blcPath := filepath.Join(runDir, "preflight", "bucket_lifecycle.json")
	blcData, err := os.ReadFile(blcPath)
	if err != nil {
		t.Fatalf("missing bucket_lifecycle.json: %v", err)
	}
	var blcObj struct {
		Present       *bool                  `json:"present"`
		Configuration *config.LifecycleConfig `json:"configuration"`
	}
	if err := json.Unmarshal(blcData, &blcObj); err != nil {
		t.Fatalf("invalid bucket_lifecycle.json: %v", err)
	}
	if blcObj.Present == nil || !*blcObj.Present {
		t.Errorf("expected present=true in bucket_lifecycle.json")
	}
	if blcObj.Configuration == nil || len(blcObj.Configuration.Transitions) != 2 {
		t.Errorf("unexpected lifecycle configuration: %+v", blcObj.Configuration)
	}

	// 5. Check config/lifecycle.json was copied verbatim
	copiedLC, err := os.ReadFile(filepath.Join(runDir, "config", "lifecycle.json"))
	if err != nil {
		t.Fatalf("missing config/lifecycle.json: %v", err)
	}
	if string(copiedLC) != standardLCJSON {
		t.Errorf("config/lifecycle.json was not copied verbatim")
	}

	// 6. Check manifest.json
	mPath := filepath.Join(runDir, "manifest.json")
	mData, err := os.ReadFile(mPath)
	if err != nil {
		t.Fatalf("missing manifest.json: %v", err)
	}
	var manifest struct {
		System           string         `json:"system"`
		DaySeconds       int64          `json:"day_seconds"`
		DaySecondsSource string         `json:"day_seconds_source"`
		Images           []any          `json:"images"`
		Provenance       map[string]any `json:"provenance"`
	}
	if err := json.Unmarshal(mData, &manifest); err != nil {
		t.Fatalf("invalid manifest.json: %v", err)
	}
	if manifest.System != "lifecycle" {
		t.Errorf("expected system=lifecycle, got %q", manifest.System)
	}
	if manifest.DaySeconds != 60 {
		t.Errorf("expected day_seconds=60, got %d", manifest.DaySeconds)
	}
	if manifest.DaySecondsSource != "rgw_lc_debug_interval" {
		t.Errorf("expected day_seconds_source=rgw_lc_debug_interval, got %q", manifest.DaySecondsSource)
	}
	if manifest.Images == nil || len(manifest.Images) != 0 {
		t.Errorf("expected images=[] (empty slice), got %v", manifest.Images)
	}
}

// U-L-06: lifecycle: docker ps has rgw-tiering-agent; script get differs from the absent fixture;
// rgw_lc_debug_interval differs between 2 daemons / 0 / not a number;
// ceph config get error; bucket lifecycle differs from the file (one Days changed);
// NoSuchLifecycleConfiguration -> each case exits 1, no manifest.json.
func TestU_L_06_LifecyclePreflightFailures(t *testing.T) {
	ctx := context.Background()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	runTestFailure := func(t *testing.T, name string,
		dockerPs string,
		scriptExit int,
		scriptOut string,
		lcIntervals map[string]string,
		cfgGetFail bool,
		daemons []string,
		checker *mockBucketChecker,
	) {
		t.Run(name, func(t *testing.T) {
			testDir := t.TempDir()
			lcFilePath := filepath.Join(testDir, "lc.json")
			_ = os.WriteFile(lcFilePath, []byte(standardLCJSON), 0o644)

			scriptPath := makeLifecycleDispatcher(t, testDir, dockerPs, scriptExit, scriptOut, lcIntervals, cfgGetFail)
			cfg := makeLifecycleConfig(testDir, scriptPath, lcFilePath, daemons)

			runID := "RUN_FAIL"
			r := runner.NewRunner(filepath.Join(testDir, runID))

			err := ExecutePreflight(ctx, cfg, r, runID, checker)
			if err == nil {
				t.Fatalf("expected ExecutePreflight to fail, but it succeeded")
			}

			manifestPath := filepath.Join(testDir, runID, "manifest.json")
			if _, statErr := os.Stat(manifestPath); statErr == nil {
				t.Errorf("manifest.json must NOT exist on preflight failure")
			}
		})
	}

	goodLC := &config.LifecycleConfig{
		ID:     "rule1",
		Status: "Enabled",
		Prefix: "",
		Transitions: []config.LifecycleTransition{
			{Days: 1, StorageClass: "COLD"},
			{Days: 3, StorageClass: "GLACIER"},
		},
	}
	goodChecker := &mockBucketChecker{
		empty:            true,
		lifecyclePresent: true,
		lifecycleConfig:  goodLC,
	}

	// 1. docker ps has tiering container running
	runTestFailure(t, "docker_ps_container_running",
		"rgw-tiering-agent\n",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw": "60"}, false, []string{"client.rgw"},
		goodChecker)

	// 2. script get returns Lua script instead of absent
	runTestFailure(t, "script_get_returns_script",
		"",
		0, "-- Lua script content\nfunction handle()\nend\n",
		map[string]string{"client.rgw": "60"}, false, []string{"client.rgw"},
		goodChecker)

	// 3. script get exits with non-zero code
	runTestFailure(t, "script_get_non_zero_exit",
		"",
		1, "error getting script\n",
		map[string]string{"client.rgw": "60"}, false, []string{"client.rgw"},
		goodChecker)

	// 4. rgw_lc_debug_interval mismatch between 2 daemons
	runTestFailure(t, "rgw_lc_debug_interval_mismatch",
		"",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw.1": "60", "client.rgw.2": "120"}, false, []string{"client.rgw.1", "client.rgw.2"},
		goodChecker)

	// 5. rgw_lc_debug_interval is zero
	runTestFailure(t, "rgw_lc_debug_interval_zero",
		"",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw": "0"}, false, []string{"client.rgw"},
		goodChecker)

	// 6. rgw_lc_debug_interval is not an integer
	runTestFailure(t, "rgw_lc_debug_interval_not_a_number",
		"",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw": "sixty"}, false, []string{"client.rgw"},
		goodChecker)

	// 7. ceph config get fails
	runTestFailure(t, "ceph_config_get_fails",
		"",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw": "60"}, true, []string{"client.rgw"},
		goodChecker)

	// 8. bucket lifecycle days mismatch (Days = 2 instead of Days = 1)
	mismatchedLC := &config.LifecycleConfig{
		ID:     "rule1",
		Status: "Enabled",
		Prefix: "",
		Transitions: []config.LifecycleTransition{
			{Days: 2, StorageClass: "COLD"},
			{Days: 3, StorageClass: "GLACIER"},
		},
	}
	mismatchedChecker := &mockBucketChecker{
		empty:            true,
		lifecyclePresent: true,
		lifecycleConfig:  mismatchedLC,
	}
	runTestFailure(t, "lifecycle_days_mismatch",
		"",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw": "60"}, false, []string{"client.rgw"},
		mismatchedChecker)

	// 9. NoSuchLifecycleConfiguration (lifecyclePresent: false)
	noLCChecker := &mockBucketChecker{
		empty:            true,
		lifecyclePresent: false,
	}
	runTestFailure(t, "no_lifecycle_configuration",
		"",
		0, "no script exists for context: postrequest\n",
		map[string]string{"client.rgw": "60"}, false, []string{"client.rgw"},
		noLCChecker)
}
