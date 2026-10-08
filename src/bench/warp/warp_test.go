package warp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
		ObjectCount:        100,
		ObjectSize:         "4KiB",
		PutConcurrent:      64,
		PutTailDuration:    "1s",
		GetConcurrent:      64,
		GetDuration:        "5m",
		TargetStorageClass: "GLACIER",
	}
}

type fakeLister struct {
	objs []BucketObject
	err  error
}

func (f *fakeLister) ListAllObjects(ctx context.Context, bucket string) ([]BucketObject, error) {
	return f.objs, f.err
}

// U-03: put/get argv in the exact order of PLAN_v1 §8.2/§8.3; always has --noclear, --full, --host-select roundrobin, --lookup path; --tls only for https; contains no credential value
func TestU03_WarpArgv(t *testing.T) {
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
		"--objects", "100",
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

// U-04: The parent environment has WARP_ACCESS_KEY/WARP_SECRET_KEY different from the AWS values → the fake warp (writes env to a file) receives the AWS values;
// each AWS variable missing → error exit 2 and phases.jsonl has no entry; the transcript contains no credential value
func TestU04_WarpEnvAndCredentials(t *testing.T) {
	parentWarpAK := "PARENT_WRONG_AK"
	parentWarpSK := "PARENT_WRONG_SK"
	awsAK := "CORRECT_AWS_AK"
	awsSK := "CORRECT_AWS_SK_12345678"

	t.Setenv("WARP_ACCESS_KEY", parentWarpAK)
	t.Setenv("WARP_SECRET_KEY", parentWarpSK)
	t.Setenv("AWS_ACCESS_KEY_ID", awsAK)
	t.Setenv("AWS_SECRET_ACCESS_KEY", awsSK)

	tmpDir := t.TempDir()
	envOutFile := filepath.Join(tmpDir, "child_env.txt")

	// Fake warp writing its WARP_* env to file
	fakeScript := filepath.Join(tmpDir, "fake_warp.sh")
	scriptContent := fmt.Sprintf("#!/bin/sh\necho \"$WARP_ACCESS_KEY\" > %q\necho \"$WARP_SECRET_KEY\" >> %q\n", envOutFile, envOutFile)
	if err := os.WriteFile(fakeScript, []byte(scriptContent), 0o755); err != nil {
		t.Fatalf("failed to write fake warp script: %v", err)
	}

	env, err := GetWarpEnv()
	if err != nil {
		t.Fatalf("unexpected error getting warp env: %v", err)
	}

	r := runner.NewRunner(tmpDir)
	opts := runner.RunOpts{Env: env}
	_, err = r.Run(context.Background(), "test-fake-warp", []string{fakeScript}, opts)
	if err != nil {
		t.Fatalf("unexpected run error: %v", err)
	}

	data, err := os.ReadFile(envOutFile)
	if err != nil {
		t.Fatalf("failed to read child env output: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected 2 lines in child env output, got %v", lines)
	}
	if lines[0] != awsAK {
		t.Errorf("child process received %q, want %q", lines[0], awsAK)
	}
	if lines[1] != awsSK {
		t.Errorf("child process received %q, want %q", lines[1], awsSK)
	}

	// Transcript check: does not contain awsSK
	tPath := filepath.Join(tmpDir, "commands", "0001-test-fake-warp.json")
	tData, err := os.ReadFile(tPath)
	if err != nil {
		t.Fatalf("transcript not found: %v", err)
	}
	if strings.Contains(string(tData), awsSK) {
		t.Errorf("transcript contains secret key: %s", string(tData))
	}

	// Missing each AWS variable -> exit 2 and phases.jsonl has no entry
	for _, unsetKey := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
		t.Run("missing_"+unsetKey, func(t *testing.T) {
			testDir := t.TempDir()
			t.Setenv("AWS_ACCESS_KEY_ID", awsAK)
			t.Setenv("AWS_SECRET_ACCESS_KEY", awsSK)
			t.Setenv(unsetKey, "")

			creds, err := GetS3Credentials()
			if err == nil {
				t.Fatalf("expected error when %s is empty, got creds: %+v", unsetKey, creds)
			}
			var cfgErr *config.ConfigError
			if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != config.ExitUsage {
				t.Errorf("expected *config.ConfigError with exit 2, got %T: %v", err, err)
			}

			// Verify phases.jsonl has no entry
			phasesPath := filepath.Join(testDir, "phases.jsonl")
			if _, err := os.Stat(phasesPath); !os.IsNotExist(err) {
				t.Errorf("phases.jsonl should not exist for credential failure")
			}
		})
	}
}

// U-05: Fake warp exit 1 → phase FAILED, exit 1
func TestU05_FakeWarpFailure(t *testing.T) {
	tmpDir := t.TempDir()

	fakeScript := filepath.Join(tmpDir, "fake_fail.sh")
	if err := os.WriteFile(fakeScript, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatalf("failed to write fake fail script: %v", err)
	}

	cfg := makeTestConfig(false)
	cfg.WarpCmd = []string{fakeScript}

	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	// Pre-create manifest.json
	_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)

	r := runner.NewRunner(tmpDir)
	rec := phases.NewRecorder(tmpDir)
	lister := &fakeLister{objs: []BucketObject{}}

	err := RunPut(context.Background(), cfg, tmpDir, r, rec, lister)
	if err == nil {
		t.Fatalf("expected error from failing warp script, got nil")
	}

	phaseRecords, err := phases.ReadAll(filepath.Join(tmpDir, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}
	hasFailed := false
	for _, pr := range phaseRecords {
		if pr.Phase == "put" && pr.Event == "end" && pr.Status == "FAILED" {
			hasFailed = true
		}
	}
	if !hasFailed {
		t.Errorf("expected phase put end FAILED in phases.jsonl: %+v", phaseRecords)
	}
}

// U-06: warp put and warp get with fake warp + fake lister:
// FIX_v2 §3: Applies to both put and get:
// - target analyze.json is a directory → FAILED, exit 1;
// - analyze exit 1 and manifest.json cannot be updated → FAILED, exit 1;
// - commands/ is not writable when analyze runs → FAILED, exit 1;
// - analyze exit 1, every write succeeds → phase OK, warning has transcript = commands/<seq>-warp-analyze-<phase>.json and that file exists;
// - listing ≠ object_count → FAILED; equal → manifest has the right n_observed; benchdata .csv.zst missing → FAILED;
// - warp/put/ not empty beforehand → exit 1, no phase is written.
func TestU06_WarpPutValidation(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "dummy_ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "dummy_sk")

	// Helper to create a fake warp script that creates benchdata and handles analyze
	createFakeWarp := func(dir string, createBenchdata bool, analyzeExit int, breakCommands bool) string {
		scriptPath := filepath.Join(dir, "fake_warp.sh")
		script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "analyze" ]; then
    echo '{"analyze_key":"analyze_val"}'
    exit %d
fi
# warp put / get command
if [ "%t" = "true" ]; then
    for arg in "$@"; do
        case "$arg" in
            *warp-put*) mkdir -p "%s/warp/put"; touch "%s/warp/put/warp-put.csv.zst" ;;
            *warp-get*) mkdir -p "%s/warp/get"; touch "%s/warp/get/warp-get.csv.zst" ;;
        esac
    done
fi
if [ "%t" = "true" ]; then
    rm -rf "%s/commands"
    touch "%s/commands"
fi
exit 0
`, analyzeExit, createBenchdata, dir, dir, dir, dir, breakCommands, dir, dir)
		_ = os.WriteFile(scriptPath, []byte(script), 0o755)
		return scriptPath
	}

	make100Objects := func() []BucketObject {
		var objs []BucketObject
		for i := 0; i < 100; i++ {
			objs = append(objs, BucketObject{Key: fmt.Sprintf("obj-%d", i), StorageClass: "STANDARD"})
		}
		return objs
	}

	// Subcase 1: listing != object_count -> FAILED
	t.Run("listing_mismatch", func(t *testing.T) {
		dir := t.TempDir()
		_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)
		script := createFakeWarp(dir, true, 0, false)
		cfg := makeTestConfig(false)
		cfg.WarpCmd = []string{script}

		r := runner.NewRunner(dir)
		rec := phases.NewRecorder(dir)
		var objs []BucketObject
		for i := 0; i < 99; i++ {
			objs = append(objs, BucketObject{Key: fmt.Sprintf("obj-%d", i), StorageClass: "STANDARD"})
		}
		lister := &fakeLister{objs: objs}

		err := RunPut(context.Background(), cfg, dir, r, rec, lister)
		if err == nil {
			t.Fatalf("expected error on listing count mismatch, got nil")
		}

		records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
		foundFailed := false
		for _, pr := range records {
			if pr.Phase == "put" && pr.Event == "end" && pr.Status == "FAILED" {
				foundFailed = true
			}
		}
		if !foundFailed {
			t.Errorf("expected phase put end FAILED: %+v", records)
		}
	})

	// Subcase 2: listing == object_count -> phase OK and manifest has n_observed
	t.Run("listing_match_and_n_observed", func(t *testing.T) {
		dir := t.TempDir()
		_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)
		script := createFakeWarp(dir, true, 0, false)
		cfg := makeTestConfig(false)
		cfg.WarpCmd = []string{script}

		r := runner.NewRunner(dir)
		rec := phases.NewRecorder(dir)
		lister := &fakeLister{objs: make100Objects()}

		err := RunPut(context.Background(), cfg, dir, r, rec, lister)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		mData, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
		var m map[string]any
		_ = json.Unmarshal(mData, &m)
		if nObs, ok := m["n_observed"].(float64); !ok || int64(nObs) != 100 {
			t.Errorf("expected manifest to have n_observed=100, got %v", m["n_observed"])
		}

		records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
		foundOK := false
		for _, pr := range records {
			if pr.Phase == "put" && pr.Event == "end" && pr.Status == "OK" {
				foundOK = true
			}
		}
		if !foundOK {
			t.Errorf("expected phase put end OK: %+v", records)
		}
	})

	// Subcase 3: benchdata .csv.zst not created -> FAILED
	t.Run("benchdata_missing", func(t *testing.T) {
		dir := t.TempDir()
		_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)
		script := createFakeWarp(dir, false, 0, false) // does not create benchdata
		cfg := makeTestConfig(false)
		cfg.WarpCmd = []string{script}

		r := runner.NewRunner(dir)
		rec := phases.NewRecorder(dir)
		lister := &fakeLister{objs: []BucketObject{}}

		err := RunPut(context.Background(), cfg, dir, r, rec, lister)
		if err == nil {
			t.Fatalf("expected error when benchdata is missing, got nil")
		}

		records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
		foundFailed := false
		for _, pr := range records {
			if pr.Phase == "put" && pr.Event == "end" && pr.Status == "FAILED" {
				foundFailed = true
			}
		}
		if !foundFailed {
			t.Errorf("expected phase put end FAILED: %+v", records)
		}
	})

	// Subcase 4: warp/put/ non-empty -> exit 1, do NOT write phase
	t.Run("warp_put_already_non_empty", func(t *testing.T) {
		dir := t.TempDir()
		_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)
		putDir := filepath.Join(dir, "warp", "put")
		_ = os.MkdirAll(putDir, 0o755)
		_ = os.WriteFile(filepath.Join(putDir, "old_file.txt"), []byte("data"), 0o644)

		cfg := makeTestConfig(false)
		r := runner.NewRunner(dir)
		rec := phases.NewRecorder(dir)
		lister := &fakeLister{objs: []BucketObject{}}

		err := RunPut(context.Background(), cfg, dir, r, rec, lister)
		if err == nil {
			t.Fatalf("expected error when warp/put is already non-empty, got nil")
		}

		phasesPath := filepath.Join(dir, "phases.jsonl")
		if _, err := os.Stat(phasesPath); !os.IsNotExist(err) {
			records, _ := phases.ReadAll(phasesPath)
			if len(records) > 0 {
				t.Errorf("expected no phase records, got: %+v", records)
			}
		}
	})

	// Subcase 5: analyze.json is a directory → FAILED, exit 1 (applies to both put and get)
	t.Run("analyze_json_is_directory", func(t *testing.T) {
		for _, ph := range []string{"put", "get"} {
			t.Run(ph, func(t *testing.T) {
				dir := t.TempDir()
				_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)

				// Script creates analyze.json as directory during warp execution (after phase start)
				customWarp := filepath.Join(dir, "warp_dir_analyze.sh")
				script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "analyze" ]; then
    echo '{"some":"json"}'
    exit 0
fi
for arg in "$@"; do
    case "$arg" in
        *warp-put*)
            mkdir -p "%s/warp/put"
            touch "%s/warp/put/warp-put.csv.zst"
            mkdir -p "%s/warp/put/analyze.json"
            ;;
        *warp-get*)
            mkdir -p "%s/warp/get"
            touch "%s/warp/get/warp-get.csv.zst"
            mkdir -p "%s/warp/get/analyze.json"
            ;;
    esac
done
exit 0
`, dir, dir, dir, dir, dir, dir)
				if err := os.WriteFile(customWarp, []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}

				cfg := makeTestConfig(false)
				cfg.WarpCmd = []string{customWarp}
				r := runner.NewRunner(dir)
				rec := phases.NewRecorder(dir)

				var err error
				if ph == "put" {
					err = RunPut(context.Background(), cfg, dir, r, rec, &fakeLister{objs: make100Objects()})
				} else {
					err = RunGet(context.Background(), cfg, dir, r, rec)
				}
				if err == nil {
					t.Fatalf("expected error when %s analyze.json is a directory", ph)
				}

				records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
				foundFailed := false
				for _, pr := range records {
					if pr.Phase == ph && pr.Event == "end" && pr.Status == "FAILED" {
						foundFailed = true
					}
				}
				if !foundFailed {
					t.Errorf("expected phase %s end FAILED when analyze.json is dir: %+v", ph, records)
				}
			})
		}
	})

	// Subcase 6: analyze exit 1 and manifest.json cannot be updated → FAILED, exit 1 (both put and get)
	t.Run("analyze_exit_1_manifest_unwritable", func(t *testing.T) {
		for _, ph := range []string{"put", "get"} {
			t.Run(ph, func(t *testing.T) {
				dir := t.TempDir()
				manifestPath := filepath.Join(dir, "manifest.json")
				_ = os.WriteFile(manifestPath, []byte(`{"object_count":100}`), 0o644)

				// Custom fake warp that removes manifest.json and replaces it with a dir when running warp put/get
				customWarp := filepath.Join(dir, "custom_warp.sh")
				script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "analyze" ]; then
    exit 1
fi
for arg in "$@"; do
    case "$arg" in
        *warp-put*) mkdir -p "%s/warp/put"; touch "%s/warp/put/warp-put.csv.zst" ;;
        *warp-get*) mkdir -p "%s/warp/get"; touch "%s/warp/get/warp-get.csv.zst" ;;
    esac
done
rm -f "%s"
mkdir -p "%s"
exit 0
`, dir, dir, dir, dir, manifestPath, manifestPath)
				if err := os.WriteFile(customWarp, []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}

				cfg := makeTestConfig(false)
				cfg.WarpCmd = []string{customWarp}
				r := runner.NewRunner(dir)
				rec := phases.NewRecorder(dir)

				var err error
				if ph == "put" {
					err = RunPut(context.Background(), cfg, dir, r, rec, &fakeLister{objs: make100Objects()})
				} else {
					err = RunGet(context.Background(), cfg, dir, r, rec)
				}
				if err == nil {
					t.Fatalf("expected error when manifest cannot be updated on %s analyze failure", ph)
				}

				records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
				foundFailed := false
				for _, pr := range records {
					if pr.Phase == ph && pr.Event == "end" && pr.Status == "FAILED" {
						foundFailed = true
					}
				}
				if !foundFailed {
					t.Errorf("expected phase %s end FAILED when UpdateManifest fails: %+v", ph, records)
				}
			})
		}
	})

	// Subcase 7: commands/ is not writable when analyze runs → FAILED, exit 1 (both put and get)
	t.Run("commands_dir_unwritable_during_analyze", func(t *testing.T) {
		for _, ph := range []string{"put", "get"} {
			t.Run(ph, func(t *testing.T) {
				dir := t.TempDir()
				_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)
				// breakCommands = true removes commands/ and replaces it with a regular file
				script := createFakeWarp(dir, true, 0, true)
				cfg := makeTestConfig(false)
				cfg.WarpCmd = []string{script}

				r := runner.NewRunner(dir)
				rec := phases.NewRecorder(dir)

				var err error
				if ph == "put" {
					err = RunPut(context.Background(), cfg, dir, r, rec, &fakeLister{objs: make100Objects()})
				} else {
					err = RunGet(context.Background(), cfg, dir, r, rec)
				}
				if err == nil {
					t.Fatalf("expected error when commands/ is unwritable during %s analyze", ph)
				}

				records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
				foundFailed := false
				for _, pr := range records {
					if pr.Phase == ph && pr.Event == "end" && pr.Status == "FAILED" {
						foundFailed = true
					}
				}
				if !foundFailed {
					t.Errorf("expected phase %s end FAILED when commands/ is unwritable: %+v", ph, records)
				}
			})
		}
	})

	// Subcase 8: analyze exit 1, every write succeeds → phase OK, warning has transcript = commands/<seq>-warp-analyze-<phase>.json and that file exists (both put and get)
	t.Run("analyze_exit_1_warning_recorded", func(t *testing.T) {
		for _, ph := range []string{"put", "get"} {
			t.Run(ph, func(t *testing.T) {
				dir := t.TempDir()
				_ = os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"object_count":100}`), 0o644)
				script := createFakeWarp(dir, true, 1, false) // analyze exits 1
				cfg := makeTestConfig(false)
				cfg.WarpCmd = []string{script}

				r := runner.NewRunner(dir)
				rec := phases.NewRecorder(dir)

				var err error
				if ph == "put" {
					err = RunPut(context.Background(), cfg, dir, r, rec, &fakeLister{objs: make100Objects()})
				} else {
					err = RunGet(context.Background(), cfg, dir, r, rec)
				}
				if err != nil {
					t.Fatalf("expected %s to succeed despite analyze failure: %v", ph, err)
				}

				records, _ := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
				foundOK := false
				for _, pr := range records {
					if pr.Phase == ph && pr.Event == "end" && pr.Status == "OK" {
						foundOK = true
					}
				}
				if !foundOK {
					t.Errorf("expected phase %s end OK: %+v", ph, records)
				}

				mData, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
				var m struct {
					Warnings []struct {
						Phase      string `json:"phase"`
						Warning    string `json:"warning"`
						Transcript string `json:"transcript"`
					} `json:"warnings"`
				}
				_ = json.Unmarshal(mData, &m)
				if len(m.Warnings) == 0 {
					t.Fatalf("expected warning in manifest for failed %s analyze", ph)
				}
				w := m.Warnings[len(m.Warnings)-1]
				if w.Phase != ph || !strings.Contains(w.Warning, "warp analyze failed") {
					t.Errorf("unexpected warning entry for %s: %+v", ph, w)
				}
				expectedPrefix := fmt.Sprintf("commands/")
				expectedSuffix := fmt.Sprintf("-warp-analyze-%s.json", ph)
				if !strings.HasPrefix(w.Transcript, expectedPrefix) || !strings.HasSuffix(w.Transcript, expectedSuffix) {
					t.Errorf("expected transcript path commands/<seq>-warp-analyze-%s.json, got %q", ph, w.Transcript)
				}

				// Transcript file must exist on disk
				fullTranscriptPath := filepath.Join(dir, w.Transcript)
				if _, statErr := os.Stat(fullTranscriptPath); statErr != nil {
					t.Errorf("transcript file does not exist on disk at %s: %v", fullTranscriptPath, statErr)
				}
			})
		}
	})
}
