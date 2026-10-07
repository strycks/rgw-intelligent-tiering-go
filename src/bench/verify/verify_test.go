package verify

import (
	"os"
	"path/filepath"
	"testing"
)

// U-B-17: Fixture evidence → checks.json has the right status for each V-xx; missing file → NOT_RUN
func TestUB17_VerifyChecks(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "verify-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// 1. Completely empty directory -> every check expecting files returns NOT_RUN (or clean secret scan PASS)
	checksEmpty, err := RunChecks(tmpDir)
	if err != nil {
		t.Fatalf("unexpected error running checks: %v", err)
	}
	if len(checksEmpty) != 15 {
		t.Fatalf("expected 15 check results, got %d", len(checksEmpty))
	}

	checkMap := make(map[string]CheckResult)
	for _, c := range checksEmpty {
		checkMap[c.ID] = c
	}

	// V-01 must be NOT_RUN because preflight/ceph_versions.json is missing
	if checkMap["V-01"].Status != "NOT_RUN" {
		t.Errorf("expected V-01 NOT_RUN for empty dir, got %s", checkMap["V-01"].Status)
	}
	// V-02 must be NOT_RUN because phases.jsonl is missing
	if checkMap["V-02"].Status != "NOT_RUN" {
		t.Errorf("expected V-02 NOT_RUN for empty dir, got %s", checkMap["V-02"].Status)
	}
	// V-14 secret scan on clean empty dir is PASS
	if checkMap["V-14"].Status != "PASS" {
		t.Errorf("expected V-14 PASS on clean empty dir, got %s", checkMap["V-14"].Status)
	}

	// 2. Populate minimal valid fixtures for V-01 and V-02
	_ = os.MkdirAll(filepath.Join(tmpDir, "preflight"), 0o755)
	_ = os.WriteFile(filepath.Join(tmpDir, "preflight", "ceph_versions.json"), []byte(`{"overall":{"ceph version 18.2.5 reef (stable)": 1}}`), 0o644)

	_ = os.MkdirAll(filepath.Join(tmpDir, "warp", "put"), 0o755)
	_ = os.WriteFile(filepath.Join(tmpDir, "phases.jsonl"), []byte(`{"phase":"put","event":"start","ts":"2026-10-08T12:00:00Z"}`+"\n"+`{"phase":"put","event":"end","ts":"2026-10-08T12:01:00Z","status":"OK"}`+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(tmpDir, "warp", "put", "listing.json"), []byte(`{"total": 100, "objects": []}`), 0o644)

	checksPopulated, err := RunChecks(tmpDir)
	if err != nil {
		t.Fatalf("unexpected error on populated check: %v", err)
	}
	popMap := make(map[string]CheckResult)
	for _, c := range checksPopulated {
		popMap[c.ID] = c
	}

	if popMap["V-01"].Status != "PASS" {
		t.Errorf("expected V-01 PASS for valid ceph versions, got %s (reason: %s)", popMap["V-01"].Status, popMap["V-01"].Reason)
	}
	if popMap["V-02"].Status != "PASS" {
		t.Errorf("expected V-02 PASS for valid put, got %s (reason: %s)", popMap["V-02"].Status, popMap["V-02"].Reason)
	}
}
