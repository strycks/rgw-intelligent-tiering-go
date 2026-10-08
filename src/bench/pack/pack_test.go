package pack

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// U-20: pack | With a hit or unscannable → exit 1, no tar is created; clean → tar + SHA256SUMS
func TestU20_PackSecretsAndUnscannables(t *testing.T) {
	// 1. Clean → tar + SHA256SUMS
	t.Run("clean_pack", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_CLEAN")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		_ = os.WriteFile(filepath.Join(runDir, "manifest.json"), []byte(`{"run_id":"RUN_CLEAN"}`), 0o644)
		_ = os.WriteFile(filepath.Join(runDir, "data.txt"), []byte("benign data line\n"), 0o644)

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
		if !strings.Contains(content, "RUN_CLEAN.tar.gz") {
			t.Errorf("SHA256SUMS does not contain archive entry: %s", content)
		}

		// Verify SHA256SUMS hash matches archive file
		tarBytes, _ := os.ReadFile(tarPath)
		actualHash := sha256.Sum256(tarBytes)
		actualHex := hex.EncodeToString(actualHash[:])
		if !strings.Contains(content, actualHex) {
			t.Errorf("hash in SHA256SUMS %q does not match actual hash %q", content, actualHex)
		}
	})

	// 2. With a secret hit → exit 1, no tar is created
	t.Run("secret_hit_aborts_pack", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_SECRET")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Write a file with a CephX secret key
		_ = os.WriteFile(filepath.Join(runDir, "ceph.keyring"), []byte("[client.admin]\nkey = AQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==\n"), 0o644)

		_, err := PackRun(runDir, tmpDir)
		if err == nil {
			t.Fatalf("expected PackRun to fail on secret hit, but succeeded")
		}

		tarExpected := filepath.Join(tmpDir, "RUN_SECRET.tar.gz")
		if _, err := os.Stat(tarExpected); !os.IsNotExist(err) {
			t.Errorf("tar archive should NOT be created on secret hit, but exists at %s", tarExpected)
		}
	})

	// 3. With an unscannable file → exit 1, no tar is created
	t.Run("unscannable_aborts_pack", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_UNSCANNABLE")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Write an unsupported archive (nested .tar.gz)
		_ = os.WriteFile(filepath.Join(runDir, "nested.tar.gz"), []byte("some tar.gz data"), 0o644)

		_, err := PackRun(runDir, tmpDir)
		if err == nil {
			t.Fatalf("expected PackRun to fail on unscannable file, but succeeded")
		}

		tarExpected := filepath.Join(tmpDir, "RUN_UNSCANNABLE.tar.gz")
		if _, err := os.Stat(tarExpected); !os.IsNotExist(err) {
			t.Errorf("tar archive should NOT be created on unscannable file, but exists at %s", tarExpected)
		}
	})
}
