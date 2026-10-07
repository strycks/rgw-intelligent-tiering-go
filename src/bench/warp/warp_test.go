package warp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/runner"
)

func makeTestConfig(useHTTPS bool) *config.Config {
	endpoints := []string{"http://rgw-1:8080", "http://rgw-2:8080"}
	if useHTTPS {
		endpoints = []string{"https://rgw-1:8080", "https://rgw-2:8080"}
	}
	return &config.Config{
		WarpCmd:            []string{"warp"},
		S3Endpoints:        endpoints,
		S3Region:           "default",
		Bucket:             "bench-it",
		ObjectCount:        100000,
		ObjectSize:         "4KiB",
		PutConcurrent:      64,
		PutTailDuration:    "1s",
		GetConcurrent:      64,
		GetDuration:        "5m",
		TargetStorageClass: "GLACIER",
	}
}

// U-B-03: argv of warp put (which is warp get --objects)/warp get --list-existing in the exact order of §8.2/§8.3;
// warp put always has --objects; both always have --noclear, --full, --host-select roundrobin, --lookup path;
// host drops the scheme; --tls only for https; argv does not contain access/secret key values
func TestUB03_WarpArgv(t *testing.T) {
	fakeAK := "AKIAFAKEACCESSKEY123"
	fakeSK := "FakeSecretKeyWithChars1234567890/abc=="
	t.Setenv("AWS_ACCESS_KEY_ID", fakeAK)
	t.Setenv("AWS_SECRET_ACCESS_KEY", fakeSK)

	// 1. Warp PUT args (HTTP)
	cfg := makeTestConfig(false)
	argsPut, err := BuildWarpPutArgs(cfg, "/tmp/put-bench")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expectedPut := []string{
		"warp", "get",
		"--host", "rgw-1:8080,rgw-2:8080",
		"--host-select", "roundrobin",
		"--lookup", "path",
		"--region", "default",
		"--bucket", "bench-it",
		"--objects", "100000",
		"--obj.size", "4KiB",
		"--concurrent", "64",
		"--duration", "1s",
		"--noclear",
		"--full",
		"--benchdata", "/tmp/put-bench",
	}
	if !reflect.DeepEqual(argsPut, expectedPut) {
		t.Errorf("warp put args mismatch:\nGot:  %v\nWant: %v", argsPut, expectedPut)
	}

	// 2. Warp GET args (HTTPS -> with --tls)
	cfgHTTPS := makeTestConfig(true)
	argsGet, err := BuildWarpGetArgs(cfgHTTPS, "/tmp/get-bench")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expectedGet := []string{
		"warp", "get",
		"--host", "rgw-1:8080,rgw-2:8080",
		"--host-select", "roundrobin",
		"--tls",
		"--lookup", "path",
		"--region", "default",
		"--bucket", "bench-it",
		"--list-existing",
		"--concurrent", "64",
		"--duration", "5m",
		"--noclear",
		"--full",
		"--benchdata", "/tmp/get-bench",
	}
	if !reflect.DeepEqual(argsGet, expectedGet) {
		t.Errorf("warp get args mismatch:\nGot:  %v\nWant: %v", argsGet, expectedGet)
	}

	// Check: argv must never contain access key or secret key values
	for _, arg := range append(argsPut, argsGet...) {
		if strings.Contains(arg, fakeAK) || strings.Contains(arg, fakeSK) {
			t.Errorf("argv contains secret value: %s", arg)
		}
	}
}

// U-B-04: The child process receives WARP_ACCESS_KEY/WARP_SECRET_KEY from env; the transcript does not contain their values
func TestUB04_WarpEnvAndTranscript(t *testing.T) {
	fakeAK := "AKIAFAKEACCESSKEY123"
	fakeSK := "FakeSecretKeyWithChars1234567890/abc=="
	t.Setenv("AWS_ACCESS_KEY_ID", fakeAK)
	t.Setenv("AWS_SECRET_ACCESS_KEY", fakeSK)

	env, err := GetWarpEnv()
	if err != nil {
		t.Fatalf("unexpected error getting warp env: %v", err)
	}

	hasAK := false
	hasSK := false
	for _, e := range env {
		if e == "WARP_ACCESS_KEY="+fakeAK {
			hasAK = true
		}
		if e == "WARP_SECRET_KEY="+fakeSK {
			hasSK = true
		}
	}
	if !hasAK || !hasSK {
		t.Errorf("missing credentials in warp env: %v", env)
	}

	tmpDir, err := os.MkdirTemp("", "warp-env-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	r := runner.NewRunner(tmpDir)
	// Run command that verifies env vars were received in child process
	argv := []string{"bash", "-c", `if [[ -n "$WARP_ACCESS_KEY" && -n "$WARP_SECRET_KEY" ]]; then echo "ENV_OK"; fi`}
	opts := runner.RunOpts{Env: env}
	res, err := r.Run(context.Background(), "test-warp-env", argv, opts)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(string(res.Stdout), "ENV_OK") {
		t.Errorf("child process did not receive WARP credentials in env: %s", string(res.Stdout))
	}

	// Verify transcript does not contain the secret
	tPath := filepath.Join(tmpDir, "commands", "001-test-warp-env.json")
	tBytes, err := os.ReadFile(tPath)
	if err != nil {
		t.Fatalf("failed to read transcript: %v", err)
	}
	if strings.Contains(string(tBytes), fakeSK) || strings.Contains(string(tBytes), fakeAK) {
		t.Errorf("transcript contains secret values: %s", string(tBytes))
	}
}

// U-B-05: Fake warp (script in testdata/ exits with code 1) → phase end FAILED, subcommand exit 1
func TestUB05_FakeWarpFailure(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "warp-fail-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	fakeScript, err := filepath.Abs(filepath.Join("..", "testdata", "fake_warp_fail.sh"))
	if err != nil {
		t.Fatalf("failed to get abs path: %v", err)
	}

	cfg := makeTestConfig(false)
	cfg.WarpCmd = []string{fakeScript}

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	r := runner.NewRunner(tmpDir)
	rec := phases.NewRecorder(tmpDir)

	err = RunPut(context.Background(), cfg, tmpDir, r, rec, nil, 60)
	if err == nil {
		t.Fatalf("expected error from failing warp script, got nil")
	}

	// Verify phases.jsonl recorded phase end with FAILED
	phaseRecords, err := phases.ReadAll(filepath.Join(tmpDir, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}

	hasStart := false
	hasFailedEnd := false
	for _, pr := range phaseRecords {
		if pr.Phase == "put" && pr.Event == "start" {
			hasStart = true
		}
		if pr.Phase == "put" && pr.Event == "end" && pr.Status == "FAILED" {
			hasFailedEnd = true
		}
	}
	if !hasStart || !hasFailedEnd {
		recordsJSON, _ := json.Marshal(phaseRecords)
		t.Errorf("expected phase put start and end FAILED, got: %s", string(recordsJSON))
	}
}
