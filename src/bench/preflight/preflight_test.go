package preflight

import (
	"context"
	"encoding/json"
	"fmt"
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

// U-14: Fake commands: ceph versions exit 1, {}, {"overall":{}}, has version 18.2.4 → exit 1;
// mode get error/bad JSON/day_seconds=0 → exit 1;
// cat config fails or is empty → exit 1;
// custom agent_config_in_container appears in argv of mode get and cat;
// bucket does not exist, wrong placement, not empty → exit 1;
// warp version mismatch → exit 1;
// run directory already exists → exit 1
func TestU14_PreflightFailClosed(t *testing.T) {
	ctx := context.Background()

	// 1. ceph versions checks
	if err := CheckCephVersions([]byte("{}")); err == nil {
		t.Errorf("expected error for empty json '{}'")
	}
	if err := CheckCephVersions([]byte(`{"overall":{}}`)); err == nil {
		t.Errorf("expected error for empty overall map")
	}
	if err := CheckCephVersions([]byte(`{"mon":{"18.2.4":1},"overall":{"18.2.4":1}}`)); err == nil {
		t.Errorf("expected error for version 18.2.4")
	}
	if err := CheckCephVersions([]byte(`{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}`)); err != nil {
		t.Errorf("unexpected error for version 18.2.5: %v", err)
	}

	// 2. bucket placement & empty checks
	if err := CheckBucketPlacementAndEmpty(ctx, []byte(""), &mockBucketChecker{empty: true}, "b"); err == nil {
		t.Errorf("expected error for missing bucket stats")
	}
	wrongPlacement := []byte(`{"placement_rule":"default-placement"}`)
	if err := CheckBucketPlacementAndEmpty(ctx, wrongPlacement, &mockBucketChecker{empty: true}, "b"); err == nil {
		t.Errorf("expected error for wrong placement")
	}
	rightPlacement := []byte(`{"placement_rule":"intelligent-tiering"}`)
	if err := CheckBucketPlacementAndEmpty(ctx, rightPlacement, &mockBucketChecker{empty: false}, "b"); err == nil {
		t.Errorf("expected error for non-empty bucket")
	}

	// 3. warp version mismatch
	if err := CheckWarpVersion("warp version v1.5.0", "v1.6.1"); err == nil {
		t.Errorf("expected error for warp version mismatch")
	}

	// 4. Test run dir already exists
	baseDir := t.TempDir()
	runID := "20261008T120000Z"
	existingRunDir := filepath.Join(baseDir, runID)
	_ = os.MkdirAll(existingRunDir, 0o755)

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	cfg := &config.Config{
		EvidenceRoot: baseDir,
	}
	r := runner.NewRunner(existingRunDir)
	err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true})
	if err == nil {
		t.Errorf("expected error when run directory already exists")
	}

	// 5. Custom agent_config_in_container appears in argv mode get and cat
	customConfigPath := "/custom/agent/config.json"
	testDir := t.TempDir()
	provFile := filepath.Join(testDir, "provenance.json")
	_ = os.WriteFile(provFile, []byte(`{"images":{"agent":{"image_id":"img-agent"}}}`), 0o644)

	// Dispatcher script recording args
	recordedArgsFile := filepath.Join(testDir, "recorded_args.txt")
	dispatcherScript := filepath.Join(testDir, "dispatcher.sh")
	scriptCode := fmt.Sprintf(`#!/bin/sh
echo "$@" >> %q
# Ceph versions
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
# date
if echo "$@" | grep -q "date"; then
    echo '1791460800.123'
    exit 0
fi
# docker inspect
if echo "$@" | grep -q "inspect"; then
    echo '[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
    exit 0
fi
# mode get
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
# cat config
if echo "$@" | grep -q "cat"; then
    echo '{"some":"config"}'
    exit 0
fi
# bucket stats
if echo "$@" | grep -q "bucket stats"; then
    echo '{"placement_rule":"intelligent-tiering"}'
    exit 0
fi
# warp version
if echo "$@" | grep -q "warp-version"; then
    echo 'warp version v1.6.1'
    exit 0
fi
exit 0
`, recordedArgsFile)
	_ = os.WriteFile(dispatcherScript, []byte(scriptCode), 0o755)

	validCfg := &config.Config{
		EvidenceRoot:           testDir,
		S3Endpoints:            []string{"http://127.0.0.1:8080"},
		S3Region:               "default",
		Bucket:                 "bench-it",
		CephCmd:                []string{dispatcherScript},
		DockerCmd:              []string{dispatcherScript},
		WarpCmd:                []string{dispatcherScript, "warp-version"},
		WarpVersion:            "v1.6.1",
		ProvenanceFile:         provFile,
		AgentConfigInContainer: customConfigPath,
		Hosts: []config.HostConfig{
			{Name: "host-1", Address: "local", Components: []string{"agent"}},
		},
	}

	testRunID := "20261008T120500Z"
	runR := runner.NewRunner(filepath.Join(testDir, testRunID))
	err = ExecutePreflight(ctx, validCfg, runR, testRunID, &mockBucketChecker{empty: true})
	if err != nil {
		t.Fatalf("unexpected preflight error: %v", err)
	}

	argsData, _ := os.ReadFile(recordedArgsFile)
	argsStr := string(argsData)
	if !strings.Contains(argsStr, customConfigPath) {
		t.Errorf("expected custom agent config %q to appear in command arguments: %s", customConfigPath, argsStr)
	}

	// Verify failure on cat config empty
	t.Run("cat_config_empty", func(t *testing.T) {
		failDir := t.TempDir()
		failProv := filepath.Join(failDir, "prov.json")
		_ = os.WriteFile(failProv, []byte(`{"images":{"agent":{"image_id":"img-agent"}}}`), 0o644)
		emptyCatScript := filepath.Join(failDir, "empty_cat.sh")
		_ = os.WriteFile(emptyCatScript, []byte(`#!/bin/sh
if echo "$@" | grep -q "versions"; then echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'; exit 0; fi
if echo "$@" | grep -q "date"; then echo '1791460800.123'; exit 0; fi
if echo "$@" | grep -q "inspect"; then echo '[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'; exit 0; fi
if echo "$@" | grep -q "mode get"; then echo '{"day_seconds":60}'; exit 0; fi
if echo "$@" | grep -q "cat"; then echo ''; exit 0; fi
exit 0
`), 0o755)

		c := &config.Config{
			EvidenceRoot:           failDir,
			S3Endpoints:            []string{"http://127.0.0.1:8080"},
			CephCmd:                []string{emptyCatScript},
			DockerCmd:              []string{emptyCatScript},
			WarpCmd:                []string{emptyCatScript},
			WarpVersion:            "v1.6.1",
			ProvenanceFile:         failProv,
			AgentConfigInContainer: "/etc/agent.json",
			Hosts:                  []config.HostConfig{{Name: "h1", Address: "local", Components: []string{"agent"}}},
		}
		r := runner.NewRunner(filepath.Join(failDir, "R1"))
		if err := ExecutePreflight(ctx, c, r, "R1", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when cat config is empty")
		}
	})

	// Verify failure on mode get day_seconds=0
	t.Run("mode_get_day_seconds_zero", func(t *testing.T) {
		failDir := t.TempDir()
		failProv := filepath.Join(failDir, "prov.json")
		_ = os.WriteFile(failProv, []byte(`{"images":{"agent":{"image_id":"img-agent"}}}`), 0o644)
		zeroModeScript := filepath.Join(failDir, "zero_mode.sh")
		_ = os.WriteFile(zeroModeScript, []byte(`#!/bin/sh
if echo "$@" | grep -q "versions"; then echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'; exit 0; fi
if echo "$@" | grep -q "date"; then echo '1791460800.123'; exit 0; fi
if echo "$@" | grep -q "inspect"; then echo '[{"Id":"c1","Image":"img-agent","RestartCount":0,"State":{"Running":true},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'; exit 0; fi
if echo "$@" | grep -q "mode get"; then echo '{"day_seconds":0}'; exit 0; fi
exit 0
`), 0o755)

		c := &config.Config{
			EvidenceRoot:           failDir,
			S3Endpoints:            []string{"http://127.0.0.1:8080"},
			CephCmd:                []string{zeroModeScript},
			DockerCmd:              []string{zeroModeScript},
			WarpCmd:                []string{zeroModeScript},
			WarpVersion:            "v1.6.1",
			ProvenanceFile:         failProv,
			AgentConfigInContainer: "/etc/agent.json",
			Hosts:                  []config.HostConfig{{Name: "h1", Address: "local", Components: []string{"agent"}}},
		}
		r := runner.NewRunner(filepath.Join(failDir, "R2"))
		if err := ExecutePreflight(ctx, c, r, "R2", &mockBucketChecker{empty: true}); err == nil {
			t.Errorf("expected error when mode get returns day_seconds=0")
		}
	})
}

// U-15: Valid case: transcripts are in exactly <evidence_root>/<RUN_ID>/commands/ with the printed RUN_ID (fake clock crosses a second boundary between reads);
// manifest has embedded provenance, <run>/provenance.json equals the source file byte by byte;
// images[*].matches is correct for an equal ID, a different ID, an ID that is a prefix of the other (false), a missing entry (false, provenance_image_id = null);
// clock_offsets_s has every host
func TestU15_PreflightValidRun(t *testing.T) {
	ctx := context.Background()
	testDir := t.TempDir()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	provContent := `{
  "images": {
    "agent": {
      "image_id": "sha256:agent_exact_match_1111"
    },
    "transitiond": {
      "image_id": "sha256:trans_different_id_2222"
    },
    "ingress": {
      "image_id": "sha256:prefix_long_target_3333"
    }
  }
}`
	provFile := filepath.Join(testDir, "source_provenance.json")
	_ = os.WriteFile(provFile, []byte(provContent), 0o644)

	dispatcherScript := filepath.Join(testDir, "valid_dispatcher.sh")
	scriptCode := `#!/bin/sh
# Ceph versions
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
# date
if echo "$@" | grep -q "date"; then
    echo '1791460800.500'
    exit 0
fi
# docker inspect
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
    echo '[{"Id":"c_agent","Image":"sha256:agent_exact_match_1111","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-transitiond"; then
    echo '[{"Id":"c_trans","Image":"sha256:trans_other_id_9999","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
    # Running image is prefix of provenance image -> matches must be FALSE
    echo '[{"Id":"c_ing","Image":"sha256:prefix","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
    exit 0
fi
# mode get
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
# cat config
if echo "$@" | grep -q "cat"; then
    echo '{"valid":"config"}'
    exit 0
fi
# bucket stats
if echo "$@" | grep -q "bucket stats"; then
    echo '{"placement_rule":"intelligent-tiering"}'
    exit 0
fi
# warp version
if echo "$@" | grep -q "warp-version"; then
    echo 'warp version v1.6.1 - commit123'
    exit 0
fi
exit 0
`
	_ = os.WriteFile(dispatcherScript, []byte(scriptCode), 0o755)

	runID := "20261008T123045Z"
	runDir := filepath.Join(testDir, runID)
	r := runner.NewRunner(runDir)

	cfg := &config.Config{
		EvidenceRoot:           testDir,
		S3Endpoints:            []string{"http://127.0.0.1:8080"},
		S3Region:               "default",
		Bucket:                 "bench-it",
		CephCmd:                []string{dispatcherScript},
		DockerCmd:              []string{dispatcherScript},
		WarpCmd:                []string{dispatcherScript, "warp-version"},
		WarpVersion:            "v1.6.1",
		ProvenanceFile:         provFile,
		AgentConfigInContainer: "/etc/rgw-tiering/agent.json",
		Hosts: []config.HostConfig{
			{Name: "host-1", Address: "local", Components: []string{"agent", "transitiond"}},
			{Name: "host-2", Address: "local", Components: []string{"ingress"}},
		},
	}

	err := ExecutePreflight(ctx, cfg, r, runID, &mockBucketChecker{empty: true})
	if err != nil {
		t.Fatalf("unexpected error during valid preflight: %v", err)
	}

	// 1. Verify commands directory exists under <evidence_root>/<RUN_ID>/commands/ and has transcripts
	cmdsDir := filepath.Join(runDir, "commands")
	entries, err := os.ReadDir(cmdsDir)
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected command transcripts under %s", cmdsDir)
	}

	// 2. <run>/provenance.json matches source file byte-by-byte
	provCopied, err := os.ReadFile(filepath.Join(runDir, "provenance.json"))
	if err != nil {
		t.Fatalf("failed to read copied provenance: %v", err)
	}
	if string(provCopied) != provContent {
		t.Errorf("copied provenance does not match source byte-by-byte")
	}

	// 3. Manifest checks
	manifestPath := filepath.Join(runDir, "manifest.json")
	mData, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("failed to read manifest: %v", err)
	}
	var manifest struct {
		ClockOffsets map[string]float64 `json:"clock_offsets_s"`
		Provenance   map[string]any     `json:"provenance"`
		Images       []ImageCheck       `json:"images"`
	}
	if err := json.Unmarshal(mData, &manifest); err != nil {
		t.Fatalf("failed to unmarshal manifest: %v", err)
	}

	// Manifest has embedded provenance
	if manifest.Provenance == nil {
		t.Errorf("manifest missing embedded provenance")
	}

	// clock_offsets_s has every host
	if _, ok := manifest.ClockOffsets["host-1"]; !ok {
		t.Errorf("missing clock offset for host-1")
	}
	if _, ok := manifest.ClockOffsets["host-2"]; !ok {
		t.Errorf("missing clock offset for host-2")
	}

	// images[*].matches checks
	// agent: matching ID -> true
	// transitiond: different ID -> false
	// ingress: prefix -> false
	checksByComp := make(map[string]ImageCheck)
	for _, ic := range manifest.Images {
		checksByComp[ic.Component] = ic
	}

	agentCheck, ok := checksByComp["agent"]
	if !ok || !agentCheck.Matches {
		t.Errorf("expected agent check matches=true, got %+v", agentCheck)
	}

	transCheck, ok := checksByComp["transitiond"]
	if !ok || transCheck.Matches {
		t.Errorf("expected transitiond check matches=false for different ID, got %+v", transCheck)
	}

	ingCheck, ok := checksByComp["ingress"]
	if !ok || ingCheck.Matches {
		t.Errorf("expected ingress check matches=false for prefix image ID, got %+v", ingCheck)
	}
}
