package pack

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// U-20: pack | With a hit or unscannable → exit 1, no tar is created; clean → tar + SHA256SUMS
// FIX_v2: warp/put/warp-put.csv.zst and warp/get/warp-get.csv.zst contain a fake key, the rest is clean → exit 0,
// the tar contains both, stderr has exactly two :exempt:warp benchdata lines;
// the same content placed at warp/put/other.csv.zst or x/warp-put.csv.zst → exit 1, no tar.
func TestU20_PackSecretsAndUnscannables(t *testing.T) {
	// Helper to create a small valid zstd file containing a CephX fake secret
	createZstdWithSecret := func(t *testing.T, targetPath string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
			t.Fatal(err)
		}
		var zstdBuf bytes.Buffer
		enc, err := zstd.NewWriter(&zstdBuf)
		if err != nil {
			t.Fatal(err)
		}
		fakeCephX := "idx thread op client_id n_objects bytes endpoint file error start first_byte last_byte end duration_ns cat\nkey = AQB/9xVlmabcdef1234567890abcdef12345678==\n"
		if _, err := enc.Write([]byte(fakeCephX)); err != nil {
			t.Fatal(err)
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(targetPath, zstdBuf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Clean → tar + SHA256SUMS
	t.Run("clean_pack", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_CLEAN")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(runDir, "manifest.json"), []byte(`{"run_id":"RUN_CLEAN"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(runDir, "data.txt"), []byte("benign data line\n"), 0o644); err != nil {
			t.Fatal(err)
		}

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

	// 2. Warp benchdata exempt
	t.Run("warp_benchdata_exempt", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_EXEMPT")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(runDir, "manifest.json"), []byte(`{"run_id":"RUN_EXEMPT"}`), 0o644); err != nil {
			t.Fatal(err)
		}

		warpPutFile := filepath.Join(runDir, "warp", "put", "warp-put.csv.zst")
		warpGetFile := filepath.Join(runDir, "warp", "get", "warp-get.csv.zst")
		createZstdWithSecret(t, warpPutFile)
		createZstdWithSecret(t, warpGetFile)

		// Capture stderr
		origStderr := os.Stderr
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		os.Stderr = w

		tarPath, packErr := PackRun(runDir, tmpDir)

		_ = w.Close()
		os.Stderr = origStderr
		var stderrBuf bytes.Buffer
		_, _ = io.Copy(&stderrBuf, r)
		_ = r.Close()

		if packErr != nil {
			t.Fatalf("PackRun failed on exempt benchdata: %v", packErr)
		}

		if _, err := os.Stat(tarPath); err != nil {
			t.Fatalf("tar.gz archive not found at %s: %v", tarPath, err)
		}

		// Verify stderr contains exactly two lines ending with :exempt:warp benchdata
		stderrLines := strings.Split(strings.TrimSpace(stderrBuf.String()), "\n")
		var exemptLines []string
		for _, l := range stderrLines {
			if strings.HasSuffix(l, ":exempt:warp benchdata") {
				exemptLines = append(exemptLines, l)
			}
		}
		if len(exemptLines) != 2 {
			t.Fatalf("expected exactly 2 exempt lines in stderr, got %d:\n%s", len(exemptLines), stderrBuf.String())
		}
		if exemptLines[0] != "warp/put/warp-put.csv.zst:exempt:warp benchdata" ||
			exemptLines[1] != "warp/get/warp-get.csv.zst:exempt:warp benchdata" {
			t.Errorf("unexpected exempt stderr lines: %+v", exemptLines)
		}

		// Verify tar contains both exempt files
		tf, err := os.Open(tarPath)
		if err != nil {
			t.Fatal(err)
		}
		defer tf.Close()
		gz, err := gzip.NewReader(tf)
		if err != nil {
			t.Fatal(err)
		}
		defer gz.Close()
		tr := tar.NewReader(gz)
		foundPut := false
		foundGet := false
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasSuffix(hdr.Name, "warp/put/warp-put.csv.zst") {
				foundPut = true
			}
			if strings.HasSuffix(hdr.Name, "warp/get/warp-get.csv.zst") {
				foundGet = true
			}
		}
		if !foundPut || !foundGet {
			t.Errorf("tar archive does not contain both benchdata files: put=%v get=%v", foundPut, foundGet)
		}
	})

	// 3. Same content placed at warp/put/other.csv.zst or x/warp-put.csv.zst → exit 1, no tar
	t.Run("non_exempt_warp_paths_abort", func(t *testing.T) {
		for _, badPath := range []string{"warp/put/other.csv.zst", "x/warp-put.csv.zst"} {
			t.Run(badPath, func(t *testing.T) {
				tmpDir := t.TempDir()
				runDir := filepath.Join(tmpDir, "RUN_BAD")
				if err := os.MkdirAll(runDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(runDir, "manifest.json"), []byte(`{"run_id":"RUN_BAD"}`), 0o644); err != nil {
					t.Fatal(err)
				}

				target := filepath.Join(runDir, filepath.FromSlash(badPath))
				createZstdWithSecret(t, target)

				_, err := PackRun(runDir, tmpDir)
				if err == nil {
					t.Fatalf("expected PackRun to fail on non-exempt path %s, but succeeded", badPath)
				}

				tarExpected := filepath.Join(tmpDir, "RUN_BAD.tar.gz")
				if _, err := os.Stat(tarExpected); !os.IsNotExist(err) {
					t.Errorf("tar archive should NOT be created for %s, but exists at %s", badPath, tarExpected)
				}
			})
		}
	})

	// 4. With a normal secret hit → exit 1, no tar is created
	t.Run("secret_hit_aborts_pack", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_SECRET")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(runDir, "ceph.keyring"), []byte("[client.admin]\nkey = AQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		_, err := PackRun(runDir, tmpDir)
		if err == nil {
			t.Fatalf("expected PackRun to fail on secret hit, but succeeded")
		}

		tarExpected := filepath.Join(tmpDir, "RUN_SECRET.tar.gz")
		if _, err := os.Stat(tarExpected); !os.IsNotExist(err) {
			t.Errorf("tar archive should NOT be created on secret hit, but exists at %s", tarExpected)
		}
	})

	// 5. With an unscannable file → exit 1, no tar is created
	t.Run("unscannable_aborts_pack", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_UNSCANNABLE")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(runDir, "nested.tar.gz"), []byte("some tar.gz data"), 0o644); err != nil {
			t.Fatal(err)
		}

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
