package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	scriptCode := `#!/bin/sh
if echo "$@" | grep -q "versions"; then
    echo '{"mon":{"18.2.5":1},"overall":{"18.2.5":1}}'
    exit 0
fi
if echo "$@" | grep -q "date"; then
    echo '1791460800.500'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-agent"; then
    echo '[{"Id":"c_agent","Image":"sha256:agent_exact_match_1111","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-transitiond"; then
    echo '[{"Id":"c_trans","Image":"sha256:trans_other_id_9999","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
    echo '[{"Id":"c_ing","Image":"sha256:prefix","RestartCount":0,"State":{"Running":true,"StartedAt":"2026-10-08T10:00:00Z"},"HostConfig":{"LogConfig":{"Type":"json-file"}}}]'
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
`
	if err := os.WriteFile(dispatcherScript, []byte(scriptCode), 0o755); err != nil {
		t.Fatal(err)
	}

	evidenceRoot := filepath.Join(testDir, "evidence")
	cfg := config.Config{
		EvidenceRoot:           evidenceRoot,
		S3Endpoints:            []string{s3Srv.URL},
		S3Region:               "default",
		Bucket:                 "bench-it",
		TargetStorageClass:     "GLACIER",
		StorageClasses:         []string{"STANDARD", "COLD", "GLACIER"},
		WarpCmd:                []string{dispatcherScript, "warp-version"},
		WarpVersion:            "v1.6.1",
		ObjectSize:             "4KiB",
		ObjectCount:            100,
		PutConcurrent:          1,
		PutTailDuration:        "1s",
		GetDuration:            "1s",
		GetConcurrent:          1,
		ListIntervalS:          10,
		SettleTimeoutS:         60,
		StallWindowS:           60,
		ResettleTimeoutS:       60,
		MaxContainerAgeS:       3600,
		CephCmd:                []string{dispatcherScript},
		DockerCmd:              []string{dispatcherScript},
		SSH:                    config.SSHConfig{User: "root", Options: []string{}},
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
}
