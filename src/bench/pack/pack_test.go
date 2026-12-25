// SPDX-License-Identifier: LGPL-2.1-or-later

package pack

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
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

	// 6. FIX_v3: Fake key under .git/ and x/.git/ → exit 1, no tar, output does not contain the key; the same paths with clean content → exit 0 and the tar contains them.
	t.Run("git_paths_secrets_and_clean", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_GIT")
		gitDir1 := filepath.Join(runDir, ".git")
		gitDir2 := filepath.Join(runDir, "x", ".git", "objects")
		if err := os.MkdirAll(gitDir1, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(gitDir2, 0o755); err != nil {
			t.Fatal(err)
		}
		fakeKey := "key = AQB/9xVlmabcdef1234567890abcdef12345678==\n"
		file1 := filepath.Join(gitDir1, "config")
		file2 := filepath.Join(gitDir2, "y")
		if err := os.WriteFile(file1, []byte(fakeKey), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file2, []byte(fakeKey), 0o644); err != nil {
			t.Fatal(err)
		}

		// Capture stderr
		origStderr := os.Stderr
		r, w, _ := os.Pipe()
		os.Stderr = w

		_, err := PackRun(runDir, tmpDir)

		_ = w.Close()
		os.Stderr = origStderr
		var stderrBuf bytes.Buffer
		_, _ = io.Copy(&stderrBuf, r)
		_ = r.Close()

		if err == nil {
			t.Fatalf("expected PackRun to fail with secrets in .git, but succeeded")
		}
		tarExpected := filepath.Join(tmpDir, "RUN_GIT.tar.gz")
		if _, statErr := os.Stat(tarExpected); !os.IsNotExist(statErr) {
			t.Errorf("tar archive should NOT exist on secret in .git, but found: %s", tarExpected)
		}
		if strings.Contains(stderrBuf.String(), "AQB/9xVlm") {
			t.Errorf("stderr leaked secret content: %s", stderrBuf.String())
		}

		// Now replace with clean content
		if err := os.WriteFile(file1, []byte("clean config\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file2, []byte("clean object\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		tarPath, err := PackRun(runDir, tmpDir)
		if err != nil {
			t.Fatalf("PackRun failed on clean .git directory: %v", err)
		}
		if _, statErr := os.Stat(tarPath); statErr != nil {
			t.Fatalf("expected tar archive to exist, got: %v", statErr)
		}

		// Verify tar contains both files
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
		found1, found2 := false, false
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasSuffix(hdr.Name, ".git/config") {
				found1 = true
			}
			if strings.HasSuffix(hdr.Name, "x/.git/objects/y") {
				found2 = true
			}
		}
		if !found1 || !found2 {
			t.Errorf("tar archive missing .git files: found1=%v, found2=%v", found1, found2)
		}
	})

	// 7. FIX_v3: Pack again: run has tar + SHA256SUMS (including a line of another run) → packing again succeeds → new tar, exactly one line for this run, the other run's line is unchanged.
	t.Run("repack_success", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_REPACK")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}
		dataFile := filepath.Join(runDir, "data.txt")
		if err := os.WriteFile(dataFile, []byte("version 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Initial pack
		tarPath1, err := PackRun(runDir, tmpDir)
		if err != nil {
			t.Fatalf("initial PackRun failed: %v", err)
		}
		tarBytes1, _ := os.ReadFile(tarPath1)
		hash1 := hex.EncodeToString(func() []byte { h := sha256.Sum256(tarBytes1); return h[:] }())

		// Add an entry for another run into SHA256SUMS
		otherEntry := "1111222233334444555566667777888899990000aaaaabbbbbcccccdddddeeeee  OTHER_RUN.tar.gz"
		shaFile := filepath.Join(tmpDir, "SHA256SUMS")
		shaContent, _ := os.ReadFile(shaFile)
		newShaContent := otherEntry + "\n" + string(shaContent)
		if err := os.WriteFile(shaFile, []byte(newShaContent), 0o644); err != nil {
			t.Fatal(err)
		}

		// Modify runDir content
		if err := os.WriteFile(dataFile, []byte("version 2 modified\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Repack
		tarPath2, err := PackRun(runDir, tmpDir)
		if err != nil {
			t.Fatalf("repack PackRun failed: %v", err)
		}
		tarBytes2, _ := os.ReadFile(tarPath2)
		hash2 := hex.EncodeToString(func() []byte { h := sha256.Sum256(tarBytes2); return h[:] }())
		if hash1 == hash2 {
			t.Errorf("expected different tar hash after modification")
		}

		// Verify SHA256SUMS has otherEntry and exactly one line for RUN_REPACK
		shaBytesUpdated, _ := os.ReadFile(shaFile)
		lines := strings.Split(strings.TrimSpace(string(shaBytesUpdated)), "\n")
		var repackLines []string
		foundOther := false
		for _, l := range lines {
			if l == otherEntry {
				foundOther = true
			}
			if strings.HasSuffix(l, "RUN_REPACK.tar.gz") {
				repackLines = append(repackLines, l)
			}
		}
		if !foundOther {
			t.Errorf("other run entry was lost from SHA256SUMS: %s", string(shaBytesUpdated))
		}
		if len(repackLines) != 1 {
			t.Errorf("expected exactly 1 line for RUN_REPACK.tar.gz, got %d: %+v", len(repackLines), repackLines)
		}
		if !strings.HasPrefix(repackLines[0], hash2) {
			t.Errorf("expected SHA256SUMS line to contain new hash %s, got: %s", hash2, repackLines[0])
		}
	})

	// 8. FIX_v3: Pack again when the scan fails, when SHA256SUMS is a directory, when SHA256SUMS is not readable (mode 0200, non-root) → exit 1, sha256 of the old tar and SHA256SUMS are unchanged, no .tmp-* file left.
	t.Run("repack_failures_preserve_old_state", func(t *testing.T) {
		setupPack := func(t *testing.T) (string, string, string, string) {
			tmpDir := t.TempDir()
			runDir := filepath.Join(tmpDir, "RUN_FAIL_PRESERVE")
			if err := os.MkdirAll(runDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(runDir, "data.txt"), []byte("initial valid data\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			tarPath, err := PackRun(runDir, tmpDir)
			if err != nil {
				t.Fatal(err)
			}
			tarBytes, _ := os.ReadFile(tarPath)
			h := sha256.Sum256(tarBytes)
			initialTarHash := hex.EncodeToString(h[:])
			shaFile := filepath.Join(tmpDir, "SHA256SUMS")
			shaBytes, _ := os.ReadFile(shaFile)
			return tmpDir, runDir, initialTarHash, string(shaBytes)
		}

		checkNoTmpFiles := func(t *testing.T, dir string) {
			entries, _ := os.ReadDir(dir)
			for _, e := range entries {
				if strings.Contains(e.Name(), ".tmp-") {
					t.Errorf("found leftover tmp file: %s", e.Name())
				}
			}
		}

		// 8a. Scan failure
		t.Run("scan_failure", func(t *testing.T) {
			destDir, runDir, origHash, origShaContent := setupPack(t)
			// Add dirty secret
			secretFile := filepath.Join(runDir, "secret.key")
			_ = os.WriteFile(secretFile, []byte("key = AQB/9xVlmabcdef1234567890abcdef12345678==\n"), 0o644)

			_, err := PackRun(runDir, destDir)
			if err == nil {
				t.Fatalf("expected PackRun to fail on secret, but succeeded")
			}
			curTarBytes, _ := os.ReadFile(filepath.Join(destDir, "RUN_FAIL_PRESERVE.tar.gz"))
			curH := sha256.Sum256(curTarBytes)
			if hex.EncodeToString(curH[:]) != origHash {
				t.Errorf("old tar was modified on scan failure")
			}
			curSha, _ := os.ReadFile(filepath.Join(destDir, "SHA256SUMS"))
			if string(curSha) != origShaContent {
				t.Errorf("SHA256SUMS was modified on scan failure")
			}
			checkNoTmpFiles(t, destDir)
		})

		// 8b. SHA256SUMS is directory
		t.Run("sha256sums_is_directory", func(t *testing.T) {
			destDir, runDir, origHash, _ := setupPack(t)
			shaFile := filepath.Join(destDir, "SHA256SUMS")
			_ = os.Remove(shaFile)
			_ = os.Mkdir(shaFile, 0o755)

			_, err := PackRun(runDir, destDir)
			if err == nil {
				t.Fatalf("expected PackRun to fail when SHA256SUMS is dir, but succeeded")
			}
			curTarBytes, _ := os.ReadFile(filepath.Join(destDir, "RUN_FAIL_PRESERVE.tar.gz"))
			curH := sha256.Sum256(curTarBytes)
			if hex.EncodeToString(curH[:]) != origHash {
				t.Errorf("old tar was modified when SHA256SUMS was dir")
			}
			checkNoTmpFiles(t, destDir)
		})

		// 8c. SHA256SUMS mode 0200 (write-only, unreadable) non-root
		t.Run("sha256sums_unreadable", func(t *testing.T) {
			if os.Geteuid() == 0 {
				t.Skip("skipping mode 0200 unreadable test: running as root")
			}
			destDir, runDir, origHash, origShaContent := setupPack(t)
			shaFile := filepath.Join(destDir, "SHA256SUMS")
			if err := os.Chmod(shaFile, 0o200); err != nil {
				t.Fatal(err)
			}
			defer os.Chmod(shaFile, 0o644)

			_, err := PackRun(runDir, destDir)
			if err == nil {
				t.Fatalf("expected PackRun to fail when SHA256SUMS unreadable, but succeeded")
			}
			_ = os.Chmod(shaFile, 0o644)
			curTarBytes, _ := os.ReadFile(filepath.Join(destDir, "RUN_FAIL_PRESERVE.tar.gz"))
			curH := sha256.Sum256(curTarBytes)
			if hex.EncodeToString(curH[:]) != origHash {
				t.Errorf("old tar was modified when SHA256SUMS was unreadable")
			}
			curSha, _ := os.ReadFile(shaFile)
			if string(curSha) != origShaContent {
				t.Errorf("SHA256SUMS was modified when unreadable")
			}
			checkNoTmpFiles(t, destDir)
		})
	})

	// 9. FIX_v3: Checksum publish error (caused through an internal function variable as in §2.5) → exit 1, the old tar is restored
	t.Run("publish_checksum_error_restores_old_tar", func(t *testing.T) {
		tmpDir := t.TempDir()
		runDir := filepath.Join(tmpDir, "RUN_RESTORE")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}
		dataFile := filepath.Join(runDir, "data.txt")
		if err := os.WriteFile(dataFile, []byte("original content\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		tarPath, err := PackRun(runDir, tmpDir)
		if err != nil {
			t.Fatal(err)
		}
		origTarBytes, _ := os.ReadFile(tarPath)
		origHash := hex.EncodeToString(func() []byte { h := sha256.Sum256(origTarBytes); return h[:] }())
		origShaBytes, _ := os.ReadFile(filepath.Join(tmpDir, "SHA256SUMS"))

		// Modify runDir
		if err := os.WriteFile(dataFile, []byte("modified new content\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Inject rename failure when publishing SHA256SUMS
		oldRename := rename
		rename = func(oldPath, newPath string) error {
			if strings.HasSuffix(newPath, "SHA256SUMS") {
				return errors.New("injected publish checksum error")
			}
			return oldRename(oldPath, newPath)
		}
		t.Cleanup(func() { rename = oldRename })

		_, err = PackRun(runDir, tmpDir)
		if err == nil {
			t.Fatalf("expected PackRun to fail with injected rename error, but succeeded")
		}

		// Verify old tar is restored
		restoredTarBytes, _ := os.ReadFile(tarPath)
		restoredHash := hex.EncodeToString(func() []byte { h := sha256.Sum256(restoredTarBytes); return h[:] }())
		if restoredHash != origHash {
			t.Errorf("old tar was NOT restored! original=%s restored=%s", origHash, restoredHash)
		}

		// Verify SHA256SUMS untouched
		curShaBytes, _ := os.ReadFile(filepath.Join(tmpDir, "SHA256SUMS"))
		if string(curShaBytes) != string(origShaBytes) {
			t.Errorf("SHA256SUMS was changed: %s vs %s", string(curShaBytes), string(origShaBytes))
		}

		// Verify no .tmp-* files
		entries, _ := os.ReadDir(tmpDir)
		for _, e := range entries {
			if strings.Contains(e.Name(), ".tmp-") {
				t.Errorf("found leftover tmp file: %s", e.Name())
			}
		}
	})
}
