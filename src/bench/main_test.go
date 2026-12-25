// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/preflight"
)

func TestCLI_UsageAndValidation(t *testing.T) {
	ctx := context.Background()

	// 1. Empty args -> ExitUsage (2)
	if code := runCLI(ctx, []string{}); code != config.ExitUsage {
		t.Errorf("empty args expected %d, got %d", config.ExitUsage, code)
	}

	// 2. Unknown subcommand -> ExitUsage (2)
	if code := runCLI(ctx, []string{"unknown_command"}); code != config.ExitUsage {
		t.Errorf("unknown command expected %d, got %d", config.ExitUsage, code)
	}

	// 3. Preflight on missing config -> ExitUsage (2)
	if code := runCLI(ctx, []string{"preflight", "--config", "nonexistent.json"}); code != config.ExitUsage {
		t.Errorf("preflight missing config expected %d, got %d", config.ExitUsage, code)
	}

	// 4. Wait missing --run -> ExitUsage (2)
	if code := runCLI(ctx, []string{"wait", "--config", "bench.json", "--until", "settled"}); code != config.ExitUsage {
		t.Errorf("wait missing --run expected %d, got %d", config.ExitUsage, code)
	}

	// 5. Wait invalid --until -> ExitUsage (2)
	if code := runCLI(ctx, []string{"wait", "--config", "bench.json", "--run", "RUN_1", "--until", "invalid"}); code != config.ExitUsage {
		t.Errorf("wait invalid --until expected %d, got %d", config.ExitUsage, code)
	}

	// 6. Export missing --evidence -> ExitUsage (2)
	if code := runCLI(ctx, []string{"export"}); code != config.ExitUsage {
		t.Errorf("export missing --evidence expected %d, got %d", config.ExitUsage, code)
	}

	// 7. Mark missing --name -> ExitUsage (2)
	if code := runCLI(ctx, []string{"mark", "--config", "bench.json", "--run", "RUN_1"}); code != config.ExitUsage {
		t.Errorf("mark missing --name expected %d, got %d", config.ExitUsage, code)
	}

	// 8. Compare missing args -> ExitUsage (2)
	if code := runCLI(ctx, []string{"compare"}); code != config.ExitUsage {
		t.Errorf("compare missing args expected %d, got %d", config.ExitUsage, code)
	}
}

// U-15: Call runCLI preflight with a fake clock returning in turn …T120000.999Z, …T120001.001Z, … (across a second boundary):
// exactly one run directory under evidence_root, name = last line of stdout, every transcript is under <it>/commands/.
// Add a case where provenance lacks the entry of one component → provenance_image_id = null, matches = false, stderr has a warning.
// Need to inject a clock into GenerateRunID (default time.Now)
func TestU15_PreflightValidRun(t *testing.T) {
	ctx := context.Background()
	testDir := t.TempDir()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	// 1. Inject fake clock advancing across second boundaries
	var clockCalls int32
	baseTime := time.Date(2026, 10, 8, 12, 0, 0, 999000000, time.UTC)
	preflight.SetNowFunc(func() time.Time {
		idx := atomic.AddInt32(&clockCalls, 1) - 1
		if idx == 0 {
			return baseTime
		}
		return baseTime.Add(time.Duration(idx)*100*time.Millisecond + time.Second)
	})
	defer preflight.ResetNowFunc()

	// 2. Fake S3 server for bucket check
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if strings.Contains(r.URL.RawQuery, "lifecycle") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<Error>
    <Code>NoSuchLifecycleConfiguration</Code>
    <Message>The lifecycle configuration does not exist</Message>
    <BucketName>bench-it</BucketName>
</Error>`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Name>bench-it</Name>
    <KeyCount>0</KeyCount>
    <MaxKeys>1</MaxKeys>
    <IsTruncated>false</IsTruncated>
</ListBucketResult>`))
	}))
	defer s3Srv.Close()

	// 3. Source provenance has agent and ingress, but MISSES transitiond
	provContent := `{
  "images": {
    "agent": {
      "image_id": "sha256:agent_exact_match_1111"
    },
    "ingress": {
      "image_id": "sha256:prefix_long_target_3333"
    }
  }
}`
	provFile := filepath.Join(testDir, "source_provenance.json")
	if err := os.WriteFile(provFile, []byte(provContent), 0o644); err != nil {
		t.Fatal(err)
	}

	dispatcherScript := filepath.Join(testDir, "valid_dispatcher.sh")
	validStartedAt := baseTime.Add(-60 * time.Second).Format(time.RFC3339)
	scriptCode := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.500'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
    echo '[{"Id":"c_agent","Image":"sha256:agent_exact_match_1111","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-transitiond"; then
    echo '[{"Id":"c_trans","Image":"sha256:trans_other_id_9999","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
    echo '[{"Id":"c_ing","Image":"sha256:prefix","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    echo '{"valid":"config"}'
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
`, validStartedAt, validStartedAt, validStartedAt)
	if err := os.WriteFile(dispatcherScript, []byte(scriptCode), 0o755); err != nil {
		t.Fatal(err)
	}

	evidenceRoot := filepath.Join(testDir, "evidence")
	cfg := config.Config{
		System:             "agent",
		EvidenceRoot:       evidenceRoot,
		S3Endpoints:        []string{s3Srv.URL},
		S3Region:           "default",
		Bucket:             "bench-it",
		TargetStorageClass: "GLACIER",
		StorageClasses:     []string{"STANDARD", "COLD", "GLACIER"},
		WarpCmd:            []string{dispatcherScript, "warp-version"},
		WarpVersion:        "v1.6.1",
		ObjectSize:         "4KiB",
		ObjectCount:        100,
		PutConcurrent:      1,
		PutTailDuration:    "1s",
		GetDuration:        "1s",
		GetConcurrent:      1,
		ListIntervalS:      10,
		SettleTimeoutS:     60,
		StallWindowS:       60,
		ResettleTimeoutS:   60,
		MaxContainerAgeS:   3600,
		CephCmd:            []string{dispatcherScript},
		DockerCmd:          []string{dispatcherScript},
		SSH:                config.SSHConfig{User: "root", Options: []string{}},
		Hosts: []config.HostConfig{
			{Name: "host-1", Address: "local", Components: []string{"agent", "transitiond"}},
			{Name: "host-2", Address: "local", Components: []string{"ingress"}},
		},
		AgentConfigInContainer: "/etc/rgw-tiering/agent.json",
		PrometheusURL:          "",
		PrometheusStepS:        15,
		ProvenanceFile:         provFile,
	}
	cfgData, _ := json.MarshalIndent(cfg, "", "  ")
	cfgPath := filepath.Join(testDir, "bench.json")
	if err := os.WriteFile(cfgPath, cfgData, 0o644); err != nil {
		t.Fatal(err)
	}

	// Capture stdout and stderr
	oldStdout := os.Stdout
	oldStderr := os.Stderr
	rOut, wOut, _ := os.Pipe()
	rErr, wErr, _ := os.Pipe()
	os.Stdout = wOut
	os.Stderr = wErr

	code := runCLI(ctx, []string{"preflight", "--config", cfgPath})

	_ = wOut.Close()
	_ = wErr.Close()
	os.Stdout = oldStdout
	os.Stderr = oldStderr

	var bufOut, bufErr bytes.Buffer
	_, _ = io.Copy(&bufOut, rOut)
	_, _ = io.Copy(&bufErr, rErr)

	if code != config.ExitOK {
		t.Fatalf("runCLI preflight returned code %d, stderr: %s", code, bufErr.String())
	}

	outStr := strings.TrimSpace(bufOut.String())
	lines := strings.Split(outStr, "\n")
	lastLine := strings.TrimSpace(lines[len(lines)-1])
	if lastLine == "" {
		t.Fatalf("expected last line of stdout to be run ID, got empty output")
	}

	// 1. Verify exactly one directory under evidence_root, named = lastLine
	entries, err := os.ReadDir(evidenceRoot)
	if err != nil {
		t.Fatalf("failed to read evidence_root: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected exactly one run directory under evidence_root, got %d", len(entries))
	}
	if entries[0].Name() != lastLine {
		t.Errorf("run directory name %s does not match last line of stdout %s", entries[0].Name(), lastLine)
	}

	runDir := filepath.Join(evidenceRoot, lastLine)

	// 2. All command transcripts are located under <runDir>/commands/
	cmdsDir := filepath.Join(runDir, "commands")
	cmdEntries, err := os.ReadDir(cmdsDir)
	if err != nil || len(cmdEntries) == 0 {
		t.Fatalf("expected command transcripts under %s", cmdsDir)
	}

	// 3. <run>/provenance.json matches source file byte-by-byte
	provCopied, err := os.ReadFile(filepath.Join(runDir, "provenance.json"))
	if err != nil {
		t.Fatalf("failed to read copied provenance: %v", err)
	}
	if string(provCopied) != provContent {
		t.Errorf("copied provenance does not match source byte-by-byte")
	}

	// 4. Manifest checks
	mData, err := os.ReadFile(filepath.Join(runDir, "manifest.json"))
	if err != nil {
		t.Fatalf("failed to read manifest.json: %v", err)
	}
	var manifest struct {
		ClockOffsets map[string]float64     `json:"clock_offsets_s"`
		Provenance   map[string]any         `json:"provenance"`
		Images       []preflight.ImageCheck `json:"images"`
	}
	if err := json.Unmarshal(mData, &manifest); err != nil {
		t.Fatalf("failed to unmarshal manifest.json: %v", err)
	}

	if manifest.Provenance == nil {
		t.Errorf("manifest missing embedded provenance")
	}
	if _, ok := manifest.ClockOffsets["host-1"]; !ok {
		t.Errorf("missing clock offset for host-1")
	}
	if _, ok := manifest.ClockOffsets["host-2"]; !ok {
		t.Errorf("missing clock offset for host-2")
	}

	checksByComp := make(map[string]preflight.ImageCheck)
	for _, ic := range manifest.Images {
		checksByComp[ic.Component] = ic
	}

	// agent: match
	if agentCheck, ok := checksByComp["agent"]; !ok || !agentCheck.Matches {
		t.Errorf("expected agent matches=true, got %+v", agentCheck)
	}
	// ingress: prefix -> false
	if ingCheck, ok := checksByComp["ingress"]; !ok || ingCheck.Matches {
		t.Errorf("expected ingress matches=false, got %+v", ingCheck)
	}
	// transitiond: missing from provenance -> provenance_image_id == nil, matches == false
	transCheck, ok := checksByComp["transitiond"]
	if !ok {
		t.Fatalf("missing transitiond image check")
	}
	if transCheck.ProvenanceImageID != nil {
		t.Errorf("expected transitiond provenance_image_id = nil, got %v", *transCheck.ProvenanceImageID)
	}
	if transCheck.Matches {
		t.Errorf("expected transitiond matches = false")
	}

	// Stderr has warning for transitiond
	if !strings.Contains(bufErr.String(), "WARNING: image ID mismatch for transitiond") {
		t.Errorf("expected stderr warning for transitiond image ID mismatch, got:\n%s", bufErr.String())
	}

	// FIX_v3 U-15: case StartedAt = fake_clock - (max_container_age_s + 1) -> exit 1, error "too old"
	t.Run("container_too_old", func(t *testing.T) {
		tooOldStartedAt := baseTime.Add(-time.Duration(cfg.MaxContainerAgeS+1) * time.Second).Format(time.RFC3339)
		tooOldScript := filepath.Join(testDir, "too_old_dispatcher.sh")
		tooOldCode := fmt.Sprintf(`#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.500'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
    echo '[{"Id":"c_agent","Image":"sha256:agent_exact_match_1111","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-transitiond"; then
    echo '[{"Id":"c_trans","Image":"sha256:trans_other_id_9999","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
    echo '[{"Id":"c_ing","Image":"sha256:prefix","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "mode get"; then
    echo '{"day_seconds":60}'
    exit 0
fi
if echo "$@" | grep -q "cat"; then
    echo '{"valid":"config"}'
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
`, tooOldStartedAt, tooOldStartedAt, tooOldStartedAt)
		if err := os.WriteFile(tooOldScript, []byte(tooOldCode), 0o755); err != nil {
			t.Fatal(err)
		}

		cfgOld := cfg
		cfgOld.EvidenceRoot = filepath.Join(testDir, "evidence_old")
		cfgOld.CephCmd = []string{tooOldScript}
		cfgOld.DockerCmd = []string{tooOldScript}
		cfgOld.WarpCmd = []string{tooOldScript, "warp-version"}
		cfgOldData, _ := json.MarshalIndent(cfgOld, "", "  ")
		cfgOldPath := filepath.Join(testDir, "bench_old.json")
		if err := os.WriteFile(cfgOldPath, cfgOldData, 0o644); err != nil {
			t.Fatal(err)
		}

		oldStdout := os.Stdout
		oldStderr := os.Stderr
		_, wOut, _ := os.Pipe()
		rErr, wErr, _ := os.Pipe()
		os.Stdout = wOut
		os.Stderr = wErr

		codeOld := runCLI(ctx, []string{"preflight", "--config", cfgOldPath})

		_ = wOut.Close()
		_ = wErr.Close()
		os.Stdout = oldStdout
		os.Stderr = oldStderr

		var bufErrOld bytes.Buffer
		_, _ = io.Copy(&bufErrOld, rErr)

		if codeOld != 1 {
			t.Fatalf("expected preflight to fail with code 1 on too old container, got %d, stderr: %s", codeOld, bufErrOld.String())
		}
		if !strings.Contains(bufErrOld.String(), "too old") {
			t.Fatalf("expected stderr to contain 'too old', got: %s", bufErrOld.String())
		}
	})
}

// U-04: Replace the current "missing credential" branch: for each subcommand preflight, warp put, warp get, wait --phase settle,
// call runCLI (the function main uses) with each AWS variable empty → returns 2; compare before/after: the run's phases.jsonl (created beforehand with
// manifest.json for warp/wait) is identical byte by byte, no new file in commands/; for preflight there is no
// new run directory under evidence_root.
func TestU04_CredentialsThroughCLI(t *testing.T) {
	ctx := context.Background()
	evidenceRoot := t.TempDir()

	cfgPath := filepath.Join(evidenceRoot, "bench.json")
	benchCfg := map[string]any{
		"system":               "agent",
		"run_id_prefix":        "bench",
		"evidence_root":        evidenceRoot,
		"bucket":               "test-bucket",
		"target_storage_class": "GLACIER",
		"storage_classes":      []string{"STANDARD", "GLACIER"},
		"s3_endpoints":         []string{"http://127.0.0.1:8000"},
		"s3_region":            "us-east-1",
		"warp_cmd":             []string{"warp"},
		"warp_version":         "v1.6.1",
		"object_size":          "4KiB",
		"object_count":         10,
		"put_concurrent":       1,
		"put_tail_duration":    "1s",
		"get_duration":         "1s",
		"get_concurrent":       1,
		"list_interval_s":      1,
		"settle_timeout_s":     10,
		"stall_window_s":       5,
		"resettle_timeout_s":   10,
		"max_container_age_s":  3600,
		"ceph_cmd":             []string{"ceph"},
		"docker_cmd":           []string{"docker"},
		"hosts": []map[string]any{
			{"name": "rgw-1", "address": "127.0.0.1", "components": []string{"ingress"}},
			{"name": "agent-1", "address": "127.0.0.1", "components": []string{"agent", "transitiond"}},
		},
		"agent_config_in_container": "/etc/rgw-tiering/agent.json",
		"prometheus_url":            "",
		"provenance_file":           filepath.Join(evidenceRoot, "prov.json"),
	}
	cfgBytes, err := json.MarshalIndent(benchCfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	subcommands := []struct {
		name        string
		args        []string
		requiresRun bool
	}{
		{name: "preflight", args: []string{"preflight", "--config", cfgPath}, requiresRun: false},
		{name: "warp_put", args: []string{"warp", "put", "--config", cfgPath, "--run", "RUN_U04"}, requiresRun: true},
		{name: "warp_get", args: []string{"warp", "get", "--config", cfgPath, "--run", "RUN_U04"}, requiresRun: true},
		{name: "wait_settle", args: []string{"wait", "--config", cfgPath, "--run", "RUN_U04", "--phase", "settle"}, requiresRun: true},
	}

	for _, sc := range subcommands {
		for _, unsetVar := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
			t.Run(sc.name+"_missing_"+unsetVar, func(t *testing.T) {
				t.Setenv("AWS_ACCESS_KEY_ID", "valid_key")
				t.Setenv("AWS_SECRET_ACCESS_KEY", "valid_secret")
				t.Setenv(unsetVar, "")

				var runDir string
				var initialPhases []byte
				var initialCommands []string

				if sc.requiresRun {
					runDir = filepath.Join(evidenceRoot, "RUN_U04")
					_ = os.RemoveAll(runDir)
					if err := os.MkdirAll(runDir, 0o755); err != nil {
						t.Fatal(err)
					}
					// Write manifest.json
					mPath := filepath.Join(runDir, "manifest.json")
					if err := os.WriteFile(mPath, []byte(`{"run_id":"RUN_U04","day_seconds":60}`), 0o644); err != nil {
						t.Fatal(err)
					}
					// Write phases.jsonl
					pPath := filepath.Join(runDir, "phases.jsonl")
					initialPhases = []byte(`{"seq":1,"phase":"init","event":"start","time":"2026-10-08T00:00:00Z"}` + "\n")
					if err := os.WriteFile(pPath, initialPhases, 0o644); err != nil {
						t.Fatal(err)
					}
					// Create commands/
					cDir := filepath.Join(runDir, "commands")
					if err := os.MkdirAll(cDir, 0o755); err != nil {
						t.Fatal(err)
					}
					initialCommands = []string{}
				}

				entriesBefore, err := os.ReadDir(evidenceRoot)
				if err != nil {
					t.Fatal(err)
				}

				code := runCLI(ctx, sc.args)
				if code != config.ExitUsage {
					t.Errorf("expected exit code %d (ExitUsage), got %d", config.ExitUsage, code)
				}

				if !sc.requiresRun {
					// preflight: no new run directory under evidence_root
					entriesAfter, err := os.ReadDir(evidenceRoot)
					if err != nil {
						t.Fatal(err)
					}
					if len(entriesAfter) != len(entriesBefore) {
						t.Errorf("preflight created new entry under evidence_root: before=%d after=%d", len(entriesBefore), len(entriesAfter))
					}
				} else {
					// warp/wait: phases.jsonl byte-by-byte identical
					pPath := filepath.Join(runDir, "phases.jsonl")
					afterPhases, err := os.ReadFile(pPath)
					if err != nil {
						t.Fatalf("failed to read phases.jsonl: %v", err)
					}
					if !bytes.Equal(afterPhases, initialPhases) {
						t.Errorf("phases.jsonl was modified: before=%q after=%q", string(initialPhases), string(afterPhases))
					}

					// commands/: no new files
					cDir := filepath.Join(runDir, "commands")
					cmdEntries, err := os.ReadDir(cDir)
					if err != nil {
						t.Fatalf("failed to read commands dir: %v", err)
					}
					if len(cmdEntries) != len(initialCommands) {
						t.Errorf("new files created in commands/: found %d", len(cmdEntries))
					}
				}
			})
		}
	}
}

// U-L-08: warp get and wait --phase resettle with lifecycle run:
// exit 2, stderr matches "<subcommand> is not supported for system lifecycle (settle-only)",
// phases.jsonl sha256 unchanged.
func TestUL08_LifecycleRejectsGetAndResettle(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	lcRulesPath := filepath.Join(tmpDir, "lc_rules.json")
	lcRulesContent := `{
  "Rules": [
    {
      "ID": "rule1",
      "Status": "Enabled",
      "Filter": {"Prefix": ""},
      "Transitions": [
        {"Days": 1, "StorageClass": "COLD"}
      ]
    }
  ]
}`
	if err := os.WriteFile(lcRulesPath, []byte(lcRulesContent), 0o644); err != nil {
		t.Fatal(err)
	}

	cfgPath := filepath.Join(tmpDir, "lifecycle.json")
	lcCfg := map[string]any{
		"system":               "lifecycle",
		"evidence_root":        tmpDir,
		"bucket":               "bench-lc",
		"target_storage_class": "COLD",
		"storage_classes":      []string{"STANDARD", "COLD"},
		"s3_endpoints":         []string{"http://127.0.0.1:8000"},
		"s3_region":            "us-east-1",
		"warp_cmd":             []string{"warp"},
		"warp_version":         "v1.6.1",
		"object_size":          "4KiB",
		"object_count":         10,
		"put_concurrent":       1,
		"put_tail_duration":    "1s",
		"get_duration":         "1s",
		"get_concurrent":       1,
		"list_interval_s":      1,
		"settle_timeout_s":     10,
		"stall_window_s":       5,
		"resettle_timeout_s":   10,
		"max_container_age_s":  3600,
		"ceph_cmd":             []string{"ceph"},
		"docker_cmd":           []string{"docker"},
		"ssh": map[string]any{
			"user": "ceph",
		},
		"hosts": []map[string]any{
			{"name": "host1", "address": "127.0.0.1", "components": []string{}},
		},
		"rgw_daemons":           []string{"client.rgw.rgw-1"},
		"provenance_file":       filepath.Join(tmpDir, "prov.json"),
		"prometheus_step_s":     10,
		"lifecycle_config_file": lcRulesPath,
	}
	cfgBytes, err := json.MarshalIndent(lcCfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	runID := "RUN_LC_08"
	runDir := filepath.Join(tmpDir, runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Create initial phases.jsonl
	pPath := filepath.Join(runDir, "phases.jsonl")
	initialContent := []byte(`{"phase":"init","event":"start","ts":"2026-10-08T12:00:00Z"}` + "\n")
	if err := os.WriteFile(pPath, initialContent, 0o644); err != nil {
		t.Fatal(err)
	}
	hBefore := sha256.Sum256(initialContent)

	cases := []struct {
		name        string
		args        []string
		expectedErr string
	}{
		{
			name:        "warp_get",
			args:        []string{"warp", "get", "--config", cfgPath, "--run", runID},
			expectedErr: "warp get is not supported for system lifecycle (settle-only)",
		},
		{
			name:        "wait_resettle",
			args:        []string{"wait", "--config", cfgPath, "--run", runID, "--phase", "resettle"},
			expectedErr: "wait --phase resettle is not supported for system lifecycle (settle-only)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			origStderr := os.Stderr
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			os.Stderr = w

			code := runCLI(ctx, tc.args)

			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			os.Stderr = origStderr

			var stderrBuf bytes.Buffer
			if _, err := io.Copy(&stderrBuf, r); err != nil {
				t.Fatal(err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}

			if code != config.ExitUsage {
				t.Errorf("expected exit code %d (ExitUsage), got %d", config.ExitUsage, code)
			}

			stderrStr := strings.TrimSpace(stderrBuf.String())
			if !strings.Contains(stderrStr, tc.expectedErr) {
				t.Errorf("expected stderr to contain %q, got: %q", tc.expectedErr, stderrStr)
			}

			afterContent, err := os.ReadFile(pPath)
			if err != nil {
				t.Fatal(err)
			}
			hAfter := sha256.Sum256(afterContent)
			if hBefore != hAfter {
				t.Errorf("phases.jsonl sha256 changed: before=%x after=%x", hBefore, hAfter)
			}
		})
	}
}

// U-26: lint: scan every .go file that is not _test.go under src/bench;
// (a) use go/parser + go/ast to find every IfStmt with an empty Body.List in non-test files → violation file:line;
// (b) no line matches _\s*=\s*(os\.(WriteFile|MkdirAll|Remove|RemoveAll|Rename)|[A-Za-z_.]*EndPhase|[A-Za-z_.]*StartPhase|[A-Za-z_.]*UpdateManifest|[A-Za-z_.]*CheckAvailability)\(
// or ,\s*_\s*:?=\s*(json\.Marshal|json\.MarshalIndent|prom\.LoadQueries|phases\.ReadAll|io\.ReadAll|io\.Copy)\(
// or _\s*,\s*_\s*:?=\s*io\.Copy\(;
// report the violating file:line
func TestU26_LintIgnoredErrors(t *testing.T) {
	rePattern1 := regexp.MustCompile(`_\s*=\s*(os\.(WriteFile|MkdirAll|Remove|RemoveAll|Rename)|[A-Za-z_.]*EndPhase|[A-Za-z_.]*StartPhase|[A-Za-z_.]*UpdateManifest|[A-Za-z_.]*CheckAvailability)\(`)
	rePattern2 := regexp.MustCompile(`,\s*_\s*:?=\s*(json\.Marshal|json\.MarshalIndent|prom\.LoadQueries|phases\.ReadAll|io\.ReadAll|io\.Copy)\(`)
	rePattern3 := regexp.MustCompile(`_\s*,\s*_\s*:?=\s*io\.Copy\(`)

	root := "."
	var violations []string

	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		// (a) AST check: IfStmt with empty Body.List
		fset := token.NewFileSet()
		node, err := parser.ParseFile(fset, path, data, parser.ParseComments)
		if err != nil {
			return fmt.Errorf("failed to parse %s: %w", path, err)
		}
		ast.Inspect(node, func(n ast.Node) bool {
			if ifStmt, ok := n.(*ast.IfStmt); ok {
				if ifStmt.Body != nil && len(ifStmt.Body.List) == 0 {
					pos := fset.Position(ifStmt.Pos())
					violations = append(violations, fmt.Sprintf("%s:%d: empty if body", path, pos.Line))
				}
			}
			return true
		})

		// (b) Regex checks
		lines := strings.Split(string(data), "\n")
		for i, line := range lines {
			lineno := i + 1
			if rePattern1.MatchString(line) {
				violations = append(violations, fmt.Sprintf("%s:%d: %s", path, lineno, strings.TrimSpace(line)))
			}
			if rePattern2.MatchString(line) {
				violations = append(violations, fmt.Sprintf("%s:%d: %s", path, lineno, strings.TrimSpace(line)))
			}
			if rePattern3.MatchString(line) {
				violations = append(violations, fmt.Sprintf("%s:%d: %s", path, lineno, strings.TrimSpace(line)))
			}
		}
		return nil
	})

	if err != nil {
		t.Fatalf("filepath.Walk failed: %v", err)
	}

	if len(violations) > 0 {
		t.Errorf("found %d ignored-error lint violations:\n%s", len(violations), strings.Join(violations, "\n"))
	}
}

func isRunCall(expr ast.Expr) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if sel.Sel.Name != "Run" {
		return false
	}
	// r.Run in runner takes at least 3 arguments: (ctx, name, cmd, [opts])
	return len(call.Args) >= 3
}

func isErrCheck(expr ast.Expr, errName string) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *ast.BinaryExpr:
		if e.Op == token.NEQ || e.Op == token.EQL {
			leftIdent, isLeft := e.X.(*ast.Ident)
			rightIdent, isRight := e.Y.(*ast.Ident)
			if isLeft && leftIdent.Name == errName && isRight && rightIdent.Name == "nil" {
				return true
			}
			if isRight && rightIdent.Name == errName && isLeft && leftIdent.Name == "nil" {
				return true
			}
		}
		return isErrCheck(e.X, errName) || isErrCheck(e.Y, errName)
	case *ast.ParenExpr:
		return isErrCheck(e.X, errName)
	}
	return false
}

func findResFieldAccess(fset *token.FileSet, node ast.Node, resName string) []int {
	var lines []int
	if node == nil {
		return lines
	}
	ast.Inspect(node, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == resName {
				if sel.Sel.Name == "Stdout" || sel.Sel.Name == "Stderr" || sel.Sel.Name == "ExitCode" {
					pos := fset.Position(sel.Pos())
					lines = append(lines, pos.Line)
				}
			}
		}
		return true
	})
	return lines
}

func bodyTerminates(body *ast.BlockStmt) bool {
	if body == nil || len(body.List) == 0 {
		return false
	}
	last := body.List[len(body.List)-1]
	switch last.(type) {
	case *ast.ReturnStmt, *ast.BranchStmt:
		return true
	case *ast.ExprStmt:
		if call, ok := last.(*ast.ExprStmt).X.(*ast.CallExpr); ok {
			if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "panic" {
				return true
			}
		}
	}
	return false
}

func checkRunnerUsageInFile(fset *token.FileSet, file *ast.File, filePath string) []string {
	var violations []string

	ast.Inspect(file, func(n ast.Node) bool {
		block, ok := n.(*ast.BlockStmt)
		if !ok {
			return true
		}

		for i, stmt := range block.List {
			// 1. Unassigned r.Run(...) in ExprStmt
			if exprStmt, isExpr := stmt.(*ast.ExprStmt); isExpr {
				if isRunCall(exprStmt.X) {
					pos := fset.Position(exprStmt.Pos())
					violations = append(violations, fmt.Sprintf("%s:%d: call to Run not assigned to (res, err)", filePath, pos.Line))
				}
			}

			// 2. AssignStmt with r.Run(...)
			if assign, isAssign := stmt.(*ast.AssignStmt); isAssign {
				for _, rhs := range assign.Rhs {
					if !isRunCall(rhs) {
						continue
					}
					pos := fset.Position(assign.Pos())
					if len(assign.Lhs) != 2 {
						violations = append(violations, fmt.Sprintf("%s:%d: call to Run must assign both (res, err)", filePath, pos.Line))
						continue
					}
					resIdent, okRes := assign.Lhs[0].(*ast.Ident)
					errIdent, okErr := assign.Lhs[1].(*ast.Ident)

					if !okErr || errIdent.Name == "_" {
						violations = append(violations, fmt.Sprintf("%s:%d: call to Run must not ignore error with _", filePath, pos.Line))
						continue
					}
					if !okRes || resIdent.Name == "_" {
						violations = append(violations, fmt.Sprintf("%s:%d: call to Run must assign result variable", filePath, pos.Line))
						continue
					}

					// Verify resIdent.Stdout/Stderr/ExitCode not accessed before err != nil check
					resName := resIdent.Name
					errName := errIdent.Name
					errChecked := false

					for j := i + 1; j < len(block.List); j++ {
						s := block.List[j]
						if ifStmt, isIf := s.(*ast.IfStmt); isIf {
							if isErrCheck(ifStmt.Cond, errName) {
								if badLines := findResFieldAccess(fset, ifStmt.Cond, resName); len(badLines) > 0 {
									for _, l := range badLines {
										violations = append(violations, fmt.Sprintf("%s:%d: accessed result field in error condition before error check", filePath, l))
									}
								}
								if badLines := findResFieldAccess(fset, ifStmt.Body, resName); len(badLines) > 0 {
									for _, l := range badLines {
										violations = append(violations, fmt.Sprintf("%s:%d: accessed result field inside error handler branch", filePath, l))
									}
								}
								if bodyTerminates(ifStmt.Body) {
									errChecked = true
									break
								}
								errChecked = true
								continue
							}
						}

						if !errChecked {
							badLines := findResFieldAccess(fset, s, resName)
							for _, l := range badLines {
								violations = append(violations, fmt.Sprintf("%s:%d: accessed result field %s before checking %s != nil", filePath, l, resName, errName))
							}
						}
					}
				}
			}
		}
		return true
	})

	return violations
}

// U-L-24: runner / lint: AST lint walks production code to find every r.Run(...):
// (1) no res, _ := r.Run or _ = r.Run;
// (2) no access to fields of res (res.Stdout, res.Stderr, res.ExitCode) without a guarding if err != nil branch;
// (3) test a violating fixture to prove the linter catches it.
// Requirement: 0 violations in the codebase; the violating fixture is detected at the right line.
func TestUL24_LintRunnerUsage(t *testing.T) {
	// Part 1: Scan production codebase
	root := "."
	var codebaseViolations []string

	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		fset := token.NewFileSet()
		fileNode, err := parser.ParseFile(fset, path, data, parser.ParseComments)
		if err != nil {
			return fmt.Errorf("failed to parse %s: %w", path, err)
		}

		violations := checkRunnerUsageInFile(fset, fileNode, path)
		codebaseViolations = append(codebaseViolations, violations...)
		return nil
	})

	if err != nil {
		t.Fatalf("filepath.Walk failed: %v", err)
	}

	if len(codebaseViolations) > 0 {
		t.Errorf("found %d runner usage violations in production code:\n%s", len(codebaseViolations), strings.Join(codebaseViolations, "\n"))
	}

	// Part 2: Synthesize violations and assert that linter catches them on the exact line
	type fixtureTest struct {
		name         string
		code         string
		expectedLine int
		expectedText string
	}

	fixtures := []fixtureTest{
		{
			name: "ignored_error_with_blank",
			code: `package testpkg
import "context"
type R struct{}
func (r *R) Run(ctx context.Context, name string, cmd []string) (*int, error) { return nil, nil }
func Bad(ctx context.Context, r *R) {
	res, _ := r.Run(ctx, "echo", []string{"hi"})
	_ = res
}
`,
			expectedLine: 6,
			expectedText: "must not ignore error with _",
		},
		{
			name: "ignored_return_values_with_single_blank",
			code: `package testpkg
import "context"
type R struct{}
func (r *R) Run(ctx context.Context, name string, cmd []string) (*int, error) { return nil, nil }
func Bad(ctx context.Context, r *R) {
	_ = r.Run(ctx, "echo", []string{"hi"})
}
`,
			expectedLine: 6,
			expectedText: "must assign both (res, err)",
		},
		{
			name: "unassigned_run_call",
			code: `package testpkg
import "context"
type R struct{}
func (r *R) Run(ctx context.Context, name string, cmd []string) (*int, error) { return nil, nil }
func Bad(ctx context.Context, r *R) {
	r.Run(ctx, "echo", []string{"hi"})
}
`,
			expectedLine: 6,
			expectedText: "not assigned to (res, err)",
		},
		{
			name: "accessed_stdout_before_error_check",
			code: `package testpkg
import (
	"context"
	"fmt"
)
type Result struct{ Stdout []byte }
type R struct{}
func (r *R) Run(ctx context.Context, name string, cmd []string) (*Result, error) { return nil, nil }
func Bad(ctx context.Context, r *R) {
	res, err := r.Run(ctx, "echo", []string{"hi"})
	fmt.Println(string(res.Stdout))
	if err != nil {
		return
	}
}
`,
			expectedLine: 11,
			expectedText: "accessed result field res before checking err != nil",
		},
		{
			name: "accessed_stdout_in_error_branch",
			code: `package testpkg
import (
	"context"
	"fmt"
)
type Result struct{ Stdout []byte }
type R struct{}
func (r *R) Run(ctx context.Context, name string, cmd []string) (*Result, error) { return nil, nil }
func Bad(ctx context.Context, r *R) {
	res, err := r.Run(ctx, "echo", []string{"hi"})
	if err != nil {
		fmt.Println(string(res.Stdout))
		return
	}
}
`,
			expectedLine: 12,
			expectedText: "accessed result field inside error handler branch",
		},
	}

	for _, tc := range fixtures {
		t.Run(tc.name, func(t *testing.T) {
			fset := token.NewFileSet()
			fileNode, err := parser.ParseFile(fset, "synthetic.go", tc.code, parser.ParseComments)
			if err != nil {
				t.Fatalf("failed to parse fixture %s: %v", tc.name, err)
			}
			violations := checkRunnerUsageInFile(fset, fileNode, "synthetic.go")
			if len(violations) == 0 {
				t.Fatalf("expected violations for %s, got none", tc.name)
			}

			matched := false
			expectedPrefix := fmt.Sprintf("synthetic.go:%d:", tc.expectedLine)
			for _, v := range violations {
				if strings.HasPrefix(v, expectedPrefix) && strings.Contains(v, tc.expectedText) {
					matched = true
					break
				}
			}
			if !matched {
				t.Errorf("expected violation at %s containing %q, got violations: %v", expectedPrefix, tc.expectedText, violations)
			}
		})
	}
}
