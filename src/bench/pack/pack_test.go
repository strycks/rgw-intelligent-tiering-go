package pack

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPackRun_Clean(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pack-test-clean-*")
	if err != nil {
		t.Fatalf("MkdirTemp failed: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	runDir := filepath.Join(tmpDir, "RUN_123")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}

	_ = os.WriteFile(filepath.Join(runDir, "manifest.json"), []byte(`{"run_id":"RUN_123"}`), 0o644)
	_ = os.WriteFile(filepath.Join(runDir, "data.txt"), []byte("some benign data\n"), 0o644)

	tarPath, err := PackRun(runDir, tmpDir)
	if err != nil {
		t.Fatalf("PackRun failed on clean directory: %v", err)
	}

	if _, err := os.Stat(tarPath); err != nil {
		t.Errorf("tar.gz archive not found at %s: %v", tarPath, err)
	}

	shaFile := filepath.Join(tmpDir, "SHA256SUMS")
	b, err := os.ReadFile(shaFile)
	if err != nil {
		t.Fatalf("failed to read SHA256SUMS: %v", err)
	}

	content := string(b)
	if !strings.Contains(content, "RUN_123.tar.gz") {
		t.Errorf("SHA256SUMS does not contain archive entry: %s", content)
	}

	// Verify checksum
	tarBytes, _ := os.ReadFile(tarPath)
	actualHash := sha256.Sum256(tarBytes)
	actualHex := hex.EncodeToString(actualHash[:])
	if !strings.Contains(content, actualHex) {
		t.Errorf("hash in SHA256SUMS %q does not match actual hash %q", content, actualHex)
	}
}

func TestPackRun_SecretHit(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pack-test-secret-*")
	if err != nil {
		t.Fatalf("MkdirTemp failed: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	runDir := filepath.Join(tmpDir, "RUN_456")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}

	// Write a file with a CephX secret key
	_ = os.WriteFile(filepath.Join(runDir, "ceph.keyring"), []byte("[client.admin]\nkey = AQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==\n"), 0o644)

	tarPath, err := PackRun(runDir, tmpDir)
	if err == nil {
		t.Fatalf("expected PackRun to fail with secret hit, but got success")
	}

	tarExpected := filepath.Join(tmpDir, "RUN_456.tar.gz")
	if _, err := os.Stat(tarExpected); !os.IsNotExist(err) {
		t.Errorf("tar.gz archive should NOT be created on secret hit, but found at %s", tarExpected)
	}
	_ = tarPath
}
