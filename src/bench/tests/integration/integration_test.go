// SPDX-License-Identifier: LGPL-2.1-or-later

package integration

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

var benchBin string

func TestMain(m *testing.M) {
	tmpDir, err := os.MkdirTemp("", "bench-integration-bin-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create temp dir: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	binPath := filepath.Join(tmpDir, "rgw-tiering-bench")
	cmd := exec.Command("go", "build", "-o", binPath, "github.com/strycks/rgw-tiering-bench")
	if out, err := cmd.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to build rgw-tiering-bench: %v\n%s\n", err, string(out))
		os.Exit(1)
	}
	benchBin = binPath

	os.Exit(m.Run())
}

// I-L-09: S3 preflight error classification (§6.2 FIX_v1)
// - Bucket returning 403 AccessDenied, 500 InternalError, 404 NoSuchBucket fails preflight (exit 1).
// - Stderr captures the S3 error code. No manifest.json is created.
// - Only NoSuchLifecycleConfiguration on an existing bucket is accepted for agent system (exit 0).
func TestIL09_PreflightS3Classification(t *testing.T) {
	testDir := t.TempDir()

	// 1. Mock dispatcher script for ceph/docker/warp commands
	dispatcherScript := filepath.Join(testDir, "dispatcher.sh")
	validStartedAt := time.Now().Add(-60 * time.Second).Format(time.RFC3339)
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
    echo '[{"Id":"c_agent","Image":"sha256:agent_image","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-transitiond"; then
    echo '[{"Id":"c_trans","Image":"sha256:trans_image","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
    exit 0
fi
if echo "$@" | grep -q "inspect rgw-tiering-ingress"; then
    echo '[{"Id":"c_ing","Image":"sha256:ing_image","RestartCount":0,"State":{"Running":true,"StartedAt":"%s"},"HostConfig":{"LogConfig":{"Type":"json-file","Config":{"max-size":"256m","max-file":"4"}}}}]'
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

	// 2. Provenance file
	provContent := `{
  "images": {
    "agent": {"image_id": "sha256:agent_image"},
    "transitiond": {"image_id": "sha256:trans_image"},
    "ingress": {"image_id": "sha256:ing_image"}
  }
}`
	provFile := filepath.Join(testDir, "provenance.json")
	if err := os.WriteFile(provFile, []byte(provContent), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name         string
		httpStatus   int
		errorCode    string
		errorMessage string
		expectedExit int
		expectFail   bool
	}{
		{
			name:         "403_AccessDenied",
			httpStatus:   http.StatusForbidden,
			errorCode:    "AccessDenied",
			errorMessage: "Access Denied",
			expectedExit: 1,
			expectFail:   true,
		},
		{
			name:         "500_InternalError",
			httpStatus:   http.StatusInternalServerError,
			errorCode:    "InternalError",
			errorMessage: "We encountered an internal error. Please try again.",
			expectedExit: 1,
			expectFail:   true,
		},
		{
			name:         "404_NoSuchBucket",
			httpStatus:   http.StatusNotFound,
			errorCode:    "NoSuchBucket",
			errorMessage: "The specified bucket does not exist",
			expectedExit: 1,
			expectFail:   true,
		},
		{
			name:         "404_NoSuchLifecycleConfiguration",
			httpStatus:   http.StatusNotFound,
			errorCode:    "NoSuchLifecycleConfiguration",
			errorMessage: "The lifecycle configuration does not exist",
			expectedExit: 0,
			expectFail:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				if strings.Contains(r.URL.RawQuery, "lifecycle") {
					w.WriteHeader(tc.httpStatus)
					fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<Error>
    <Code>%s</Code>
    <Message>%s</Message>
    <BucketName>bench-it</BucketName>
</Error>`, tc.errorCode, tc.errorMessage)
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

			caseEvidence := filepath.Join(testDir, "evidence_"+tc.name)
			if err := os.MkdirAll(caseEvidence, 0o755); err != nil {
				t.Fatal(err)
			}

			cfgJSON := fmt.Sprintf(`{
  "system": "agent",
  "evidence_root": %q,
  "s3_endpoints": [%q],
  "s3_region": "us-east-1",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": [%q, "warp-version"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 100,
  "put_concurrent": 1,
  "put_tail_duration": "1s",
  "get_duration": "1s",
  "get_concurrent": 1,
  "list_interval_s": 10,
  "settle_timeout_s": 60,
  "stall_window_s": 60,
  "resettle_timeout_s": 60,
  "max_container_age_s": 3600,
  "ceph_cmd": [%q],
  "docker_cmd": [%q],
  "ssh": {"user": "root", "options": []},
  "hosts": [
    {"name": "rgw-1", "address": "local", "components": ["ingress"]},
    {"name": "agent-1", "address": "local", "components": ["agent", "transitiond"]}
  ],
  "agent_config_in_container": "/etc/rgw-tiering/agent.json",
  "prometheus_url": "",
  "prometheus_step_s": 15,
  "provenance_file": %q
}`, caseEvidence, s3Srv.URL, dispatcherScript, dispatcherScript, dispatcherScript, provFile)

			cfgPath := filepath.Join(testDir, fmt.Sprintf("bench_%s.json", tc.name))
			if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
				t.Fatal(err)
			}

			cmd := exec.Command(benchBin, "preflight", "--config", cfgPath)
			cmd.Env = append(os.Environ(),
				"AWS_ACCESS_KEY_ID=dummy_key",
				"AWS_SECRET_ACCESS_KEY=dummy_secret",
			)
			outBytes, err := cmd.CombinedOutput()
			output := string(outBytes)

			if tc.expectFail {
				if err == nil {
					t.Fatalf("expected preflight to fail for %s, but succeeded with output:\n%s", tc.name, output)
				}
				exitErr, ok := err.(*exec.ExitError)
				if !ok || exitErr.ExitCode() != tc.expectedExit {
					t.Errorf("expected exit code %d, got %v with output:\n%s", tc.expectedExit, err, output)
				}
				if !strings.Contains(output, tc.errorCode) {
					t.Errorf("expected output to contain error code %q, got:\n%s", tc.errorCode, output)
				}
				// Verify manifest.json was NOT written
				entries, _ := os.ReadDir(caseEvidence)
				for _, entry := range entries {
					if entry.IsDir() {
						manifestPath := filepath.Join(caseEvidence, entry.Name(), "manifest.json")
						if _, err := os.Stat(manifestPath); err == nil {
							t.Errorf("manifest.json should not exist for failing preflight in %s", manifestPath)
						}
					}
				}
			} else {
				if err != nil {
					t.Fatalf("expected preflight to succeed for %s, got error: %v, output:\n%s", tc.name, err, output)
				}
				// Verify manifest.json exists with system == "agent"
				entries, _ := os.ReadDir(caseEvidence)
				foundManifest := false
				for _, entry := range entries {
					if entry.IsDir() {
						manifestPath := filepath.Join(caseEvidence, entry.Name(), "manifest.json")
						if data, err := os.ReadFile(manifestPath); err == nil {
							if strings.Contains(string(data), `"system": "agent"`) {
								foundManifest = true
							}
						}
					}
				}
				if !foundManifest {
					t.Errorf("expected valid manifest.json with system=agent for successful preflight")
				}
			}
		})
	}
}

// Helper to set up an evidence directory for compare and export
func setupIntegrationEvidenceDir(t *testing.T, baseDir, runID, system string, count int, daySeconds int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(baseDir, "config"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfgJSON := fmt.Sprintf(`{"system":%q,"object_count":%d,"object_size":"4KiB","storage_classes":["STANDARD","COLD","GLACIER"],"target_storage_class":"GLACIER","list_interval_s":10}`+"\n", system, count)
	if err := os.WriteFile(filepath.Join(baseDir, "config", "bench.json"), []byte(cfgJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	manJSON := fmt.Sprintf(`{"run_id":%q,"system":%q,"day_seconds":%d,"day_seconds_source":"config"}`+"\n", runID, system, daySeconds)
	if err := os.WriteFile(filepath.Join(baseDir, "manifest.json"), []byte(manJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(filepath.Join(baseDir, "graphs"), 0o755); err != nil {
		t.Fatal(err)
	}
	summaryCSV := "run_id,system,n_observed,list_interval_s,storage_class,first_lo_s,first_hi_s,all_lo_s,all_hi_s,ramp_min_s,ramp_max_s,rate_min_obj_s,rate_max_obj_s,settle_status\n" +
		runID + "," + system + fmt.Sprintf(",%d,10,COLD,0.000,20.000,10.000,30.000,0.000,30.000,3.333,,SETTLED\n", count) +
		runID + "," + system + fmt.Sprintf(",%d,10,GLACIER,10.000,30.000,20.000,50.000,0.000,40.000,2.500,,SETTLED\n", count)
	if err := os.WriteFile(filepath.Join(baseDir, "graphs", "settle_summary.csv"), []byte(summaryCSV), 0o644); err != nil {
		t.Fatal(err)
	}
}

// I-L-10: compare detects mismatched metadata (§6.3 FIX_v1)
// - Run A has object_count 200, Run B has object_count 201.
// - Binary exits with code 1.
// - Stderr matches regex: ^\s*object_count: run A=200, run B=201$
// - Target directory --out is not created.
func TestIL10_CompareMismatchedMetadata(t *testing.T) {
	tempDir := t.TempDir()
	dirA := filepath.Join(tempDir, "run_a")
	dirB := filepath.Join(tempDir, "run_b")
	outDir := filepath.Join(tempDir, "compare_out")

	setupIntegrationEvidenceDir(t, dirA, "RUN_A", "agent", 200, 60)
	setupIntegrationEvidenceDir(t, dirB, "RUN_B", "lifecycle", 201, 60)

	cmd := exec.Command(benchBin, "compare", "--evidence", dirA, "--evidence", dirB, "--out", outDir)
	outBytes, err := cmd.CombinedOutput()
	output := string(outBytes)

	if err == nil {
		t.Fatalf("expected compare to fail on mismatched object_count, succeeded with output:\n%s", output)
	}

	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != 1 {
		t.Errorf("expected exit code 1, got %v with output:\n%s", err, output)
	}

	expectedRe := regexp.MustCompile(`(?m)^\s*object_count:\s+run\s+A=200,\s+run\s+B=201$`)
	if !expectedRe.MatchString(output) {
		t.Errorf("expected output to match regex ^\\s*object_count: run A=200, run B=201$, got:\n%s", output)
	}

	if _, err := os.Stat(outDir); !os.IsNotExist(err) {
		t.Errorf("output directory %s should not have been created on mismatch failure", outDir)
	}
}

// I-L-11: Atomic publish under filesystem errors (§6.4 FIX_v1)
// - export: existing output directory with known sha256 checksums is intact when parent is read-only, exits 1.
// - compare: target directory has no partial files (no compare.csv without compare.json) when write fails, exits 1.
func TestIL11_AtomicPublishFilesystemError(t *testing.T) {
	t.Run("export_atomic_under_fs_error", func(t *testing.T) {
		tempDir := t.TempDir()
		evidenceDir := filepath.Join(tempDir, "run_evidence")
		setupIntegrationEvidenceDir(t, evidenceDir, "RUN_EXPORT", "agent", 100, 60)

		// Create existing graphs/ directory with known prior file
		graphsDir := filepath.Join(evidenceDir, "graphs")
		priorFile := filepath.Join(graphsDir, "prior_data.csv")
		priorContent := []byte("prior,data,content\n1,2,3\n")
		if err := os.WriteFile(priorFile, priorContent, 0o644); err != nil {
			t.Fatal(err)
		}
		h := sha256.Sum256(priorContent)
		priorSHA := hex.EncodeToString(h[:])

		// Make evidenceDir read-only (0555) so creating temporary directory or atomic swapping fails
		if err := os.Chmod(evidenceDir, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = os.Chmod(evidenceDir, 0o755)
		}()

		cmd := exec.Command(benchBin, "export", "--evidence", evidenceDir)
		outBytes, err := cmd.CombinedOutput()
		output := string(outBytes)

		if err == nil {
			t.Fatalf("expected export to fail when evidence dir is read-only, succeeded with output:\n%s", output)
		}
		exitErr, ok := err.(*exec.ExitError)
		if !ok || exitErr.ExitCode() != 1 {
			t.Errorf("expected exit code 1, got %v with output:\n%s", err, output)
		}

		// Re-enable write permissions on evidenceDir to check priorFile
		_ = os.Chmod(evidenceDir, 0o755)
		dataAfter, err := os.ReadFile(priorFile)
		if err != nil {
			t.Fatalf("prior file should still exist: %v", err)
		}
		hAfter := sha256.Sum256(dataAfter)
		afterSHA := hex.EncodeToString(hAfter[:])
		if priorSHA != afterSHA {
			t.Errorf("checksum mismatch on prior file: before %s, after %s", priorSHA, afterSHA)
		}
	})

	t.Run("compare_atomic_under_fs_error", func(t *testing.T) {
		tempDir := t.TempDir()
		dirA := filepath.Join(tempDir, "run_a")
		dirB := filepath.Join(tempDir, "run_b")
		setupIntegrationEvidenceDir(t, dirA, "RUN_A", "agent", 100, 60)
		setupIntegrationEvidenceDir(t, dirB, "RUN_B", "lifecycle", 100, 60)

		// Create a read-only parent directory
		readonlyParent := filepath.Join(tempDir, "readonly_parent")
		if err := os.MkdirAll(readonlyParent, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(readonlyParent, 0o555); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = os.Chmod(readonlyParent, 0o755)
		}()

		outDir := filepath.Join(readonlyParent, "out")
		cmd := exec.Command(benchBin, "compare", "--evidence", dirA, "--evidence", dirB, "--out", outDir)
		outBytes, err := cmd.CombinedOutput()
		output := string(outBytes)

		if err == nil {
			t.Fatalf("expected compare to fail when target parent is read-only, succeeded with output:\n%s", output)
		}
		exitErr, ok := err.(*exec.ExitError)
		if !ok || exitErr.ExitCode() != 1 {
			t.Errorf("expected exit code 1, got %v with output:\n%s", err, output)
		}

		// Restore permissions to inspect outDir
		_ = os.Chmod(readonlyParent, 0o755)

		// Assert no partial files exist
		csvPath := filepath.Join(outDir, "compare.csv")
		jsonPath := filepath.Join(outDir, "compare.json")
		csvExists := false
		jsonExists := false
		if _, err := os.Stat(csvPath); err == nil {
			csvExists = true
		}
		if _, err := os.Stat(jsonPath); err == nil {
			jsonExists = true
		}

		if csvExists && !jsonExists {
			t.Errorf("partial state detected: compare.csv exists but compare.json is missing")
		}
		if !csvExists && jsonExists {
			t.Errorf("partial state detected: compare.json exists but compare.csv is missing")
		}
	})
}
