// SPDX-License-Identifier: LGPL-2.1-or-later

package secret

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// U-19: secret | Every pattern of PLAN_v1 §11.3 is detected;
// real zstd file containing a fake CephX key → hit;
// .zst file that is not zstd → unscannable;
// .tar.gz file in the directory → unscannable;
// 8-character env secret → hit;
// output does not contain the matched string.
// FIX_v2: real .zst with > 64 MiB of content and a fake CephX key after the 64 MiB mark → hit;
// valid .zst truncated after the 64 MiB mark → unscannable;
// file .zst 0 byte → unscannable;
// each extension .tgz, .tar, .xz, .GZ → unscannable;
// ScanDir with an exempt list skips exactly the given path and still scans a file of the same name in another directory.
func TestU19_SecretScanner(t *testing.T) {
	tmpDir := t.TempDir()

	env8Secret := "8chars!!"
	t.Setenv("AWS_SECRET_ACCESS_KEY", env8Secret)
	s := NewScanner()

	// 1. Clean file -> no hits, no unscannables
	cleanFile := filepath.Join(tmpDir, "clean.txt")
	if err := os.WriteFile(cleanFile, []byte("benign content\nclean line\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	hitsClean, unscannableClean, err := s.ScanFile(cleanFile)
	if err != nil {
		t.Fatalf("unexpected error scanning clean file: %v", err)
	}
	if len(hitsClean) != 0 || len(unscannableClean) != 0 {
		t.Errorf("expected 0 hits and 0 unscannables for clean file, got hits=%d unscannables=%d", len(hitsClean), len(unscannableClean))
	}

	// 2. Dirty file containing each required regex pattern and 8-char env secret
	dirtyFile := filepath.Join(tmpDir, "dirty.txt")
	dirtyLines := []string{
		"line 1: AKIAIOSFODNN7EXAMPLE",                             // AWS_ACCESS_KEY_ID
		"line 2: aws_secret_access_key = my_key",                  // AWS_SECRET_ACCESS_KEY_WORD
		"line 3: AWS_SECRET_ACCESS_KEY=my_key",                     // AWS_SECRET_ACCESS_KEY_ENV
		"line 4: key = AQB/9xVlmabcdef1234567890abcdef12345678== ", // CEPHX_KEY
		"line 5: [client.rgw-tiering-agent]",                       // CLIENT_KEYRING_HEADER
		"line 6: -----BEGIN RSA PRIVATE KEY-----",                  // PRIVATE_KEY
		"line 7: exact match: " + env8Secret,                       // ENV_SECRET_EXACT_MATCH (8 chars)
	}
	if err := os.WriteFile(dirtyFile, []byte(strings.Join(dirtyLines, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}

	hitsDirty, unscannableDirty, err := s.ScanFile(dirtyFile)
	if err != nil {
		t.Fatalf("unexpected error scanning dirty file: %v", err)
	}
	if len(unscannableDirty) != 0 {
		t.Errorf("expected 0 unscannables for dirty file, got %d", len(unscannableDirty))
	}

	patternHits := make(map[string]bool)
	for _, h := range hitsDirty {
		patternHits[h.PatternID] = true
	}

	expectedPatterns := []string{
		"AWS_ACCESS_KEY_ID",
		"AWS_SECRET_ACCESS_KEY_WORD",
		"AWS_SECRET_ACCESS_KEY_ENV",
		"CEPHX_KEY",
		"CLIENT_KEYRING_HEADER",
		"PRIVATE_KEY",
		"ENV_SECRET_EXACT_MATCH",
	}

	for _, pat := range expectedPatterns {
		if !patternHits[pat] {
			t.Errorf("expected pattern %q to be detected", pat)
		}
	}

	// 3. Real zstd file containing a fake CephX key after the 64 MiB mark → hit
	zstdLargeFile := filepath.Join(tmpDir, "large_secret.zst")
	var zstdBuf bytes.Buffer
	enc, err := zstd.NewWriter(&zstdBuf, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		t.Fatal(err)
	}
	// Write 65 MiB of repetitive benign lines (65 lines of 1 MiB each)
	oneMiBLine := append(bytes.Repeat([]byte("a"), 1024*1024-1), '\n')
	for i := 0; i < 65; i++ {
		if _, err := enc.Write(oneMiBLine); err != nil {
			t.Fatal(err)
		}
	}
	fakeCephX := "key = AQB/9xVlmabcdef1234567890abcdef12345678==\n"
	if _, err := enc.Write([]byte(fakeCephX)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	fullZstdBytes := zstdBuf.Bytes()
	if err := os.WriteFile(zstdLargeFile, fullZstdBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	hitsZstd, unscannableZstd, err := s.ScanFile(zstdLargeFile)
	if err != nil {
		t.Fatalf("unexpected error scanning large zstd file: %v", err)
	}
	if len(unscannableZstd) != 0 {
		t.Fatalf("large zstd file should not be unscannable, got: %+v", unscannableZstd)
	}
	foundCephXInZstd := false
	for _, h := range hitsZstd {
		if h.PatternID == "CEPHX_KEY" {
			foundCephXInZstd = true
		}
	}
	if !foundCephXInZstd {
		t.Errorf("expected CEPHX_KEY hit after 64 MiB mark inside real zstd file")
	}

	// 4. valid .zst truncated after the 64 MiB mark → unscannable (reason: zstd decompression failed)
	truncatedZstFile := filepath.Join(tmpDir, "truncated.zst")
	if len(fullZstdBytes) > 100 {
		truncatedBytes := fullZstdBytes[:len(fullZstdBytes)-50]
		if err := os.WriteFile(truncatedZstFile, truncatedBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		hitsTrunc, unscannableTrunc, err := s.ScanFile(truncatedZstFile)
		if err != nil {
			t.Fatalf("unexpected error scanning truncated zst: %v", err)
		}
		if len(hitsTrunc) != 0 {
			t.Errorf("expected 0 hits for truncated zst, got %d", len(hitsTrunc))
		}
		if len(unscannableTrunc) != 1 || unscannableTrunc[0].Reason != "zstd decompression failed" {
			t.Errorf("expected unscannable 'zstd decompression failed' for truncated zst, got: %+v", unscannableTrunc)
		}
	}

	// 5. File .zst 0 byte → unscannable (bad zstd magic)
	emptyZstFile := filepath.Join(tmpDir, "empty.zst")
	if err := os.WriteFile(emptyZstFile, []byte{}, 0o644); err != nil {
		t.Fatal(err)
	}
	hitsEmpty, unscannableEmpty, err := s.ScanFile(emptyZstFile)
	if err != nil {
		t.Fatalf("unexpected error scanning empty zst: %v", err)
	}
	if len(hitsEmpty) != 0 || len(unscannableEmpty) != 1 || unscannableEmpty[0].Reason != "bad zstd magic" {
		t.Errorf("expected unscannable 'bad zstd magic' for 0 byte zst, got: %+v", unscannableEmpty)
	}

	// 6. .zst file that is not zstd → unscannable (bad zstd magic)
	corruptZstFile := filepath.Join(tmpDir, "corrupt.zst")
	if err := os.WriteFile(corruptZstFile, []byte("this is plain text not zstd"), 0o644); err != nil {
		t.Fatal(err)
	}
	hitsCorrupt, unscannableCorrupt, err := s.ScanFile(corruptZstFile)
	if err != nil {
		t.Fatalf("unexpected error scanning corrupt zst file: %v", err)
	}
	if len(hitsCorrupt) != 0 || len(unscannableCorrupt) != 1 || unscannableCorrupt[0].Reason != "bad zstd magic" {
		t.Errorf("expected unscannable 'bad zstd magic' for corrupt zst file, got: %+v", unscannableCorrupt)
	}

	// 7. Each extension .tgz, .tar, .xz, .GZ → unscannable (unsupported archive format)
	badExts := []string{"test.tgz", "test.tar", "test.xz", "test.GZ", "test.tar.gz", "test.zip", "test.bz2"}
	for _, extName := range badExts {
		archiveFile := filepath.Join(tmpDir, extName)
		if err := os.WriteFile(archiveFile, []byte("dummy archive content"), 0o644); err != nil {
			t.Fatal(err)
		}
		hitsArch, unscannableArch, err := s.ScanFile(archiveFile)
		if err != nil {
			t.Fatalf("unexpected error scanning %s: %v", extName, err)
		}
		if len(hitsArch) != 0 || len(unscannableArch) != 1 || unscannableArch[0].Reason != "unsupported archive format" {
			t.Errorf("expected unscannable 'unsupported archive format' for %s, got: %+v", extName, unscannableArch)
		}
	}

	// 8. ScanDir with an exempt list skips exactly the given path and still scans a file of the same name in another directory
	scanDirTest := filepath.Join(tmpDir, "scan_exempt_test")
	exemptDir := filepath.Join(scanDirTest, "warp", "put")
	otherDir := filepath.Join(scanDirTest, "other")
	if err := os.MkdirAll(exemptDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(otherDir, 0o755); err != nil {
		t.Fatal(err)
	}

	exemptFile := filepath.Join(exemptDir, "warp-put.csv.zst")
	otherFile := filepath.Join(otherDir, "warp-put.csv.zst")
	// Both contain a secret (use small zstd for exempt routing test)
	var smallBuf bytes.Buffer
	smallEnc, _ := zstd.NewWriter(&smallBuf, zstd.WithEncoderLevel(zstd.SpeedFastest))
	_, _ = smallEnc.Write([]byte(fakeCephX))
	_ = smallEnc.Close()
	if err := os.WriteFile(exemptFile, smallBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(otherFile, smallBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	exemptHits, exemptUnscannables, err := s.ScanDir(scanDirTest, []string{"warp/put/warp-put.csv.zst"})
	if err != nil {
		t.Fatalf("ScanDir failed: %v", err)
	}
	if len(exemptUnscannables) != 0 {
		t.Errorf("expected 0 unscannables, got: %+v", exemptUnscannables)
	}
	// Exactly one hit from other/warp-put.csv.zst, none from warp/put/warp-put.csv.zst
	if len(exemptHits) != 1 {
		t.Fatalf("expected exactly 1 hit, got %d (%+v)", len(exemptHits), exemptHits)
	}
	if !strings.Contains(exemptHits[0].FilePath, filepath.Join("other", "warp-put.csv.zst")) {
		t.Errorf("expected hit from other/warp-put.csv.zst, got: %s", exemptHits[0].FilePath)
	}

	// 9. Output does not contain the matched string
	allHits := append(hitsDirty, hitsZstd...)
	allUnscannables := append(unscannableCorrupt, unscannableEmpty...)
	violations := FormatViolations(allHits, allUnscannables)
	for _, v := range violations {
		if strings.Contains(v, env8Secret) || strings.Contains(v, "AKIAIOSFODNN7EXAMPLE") || strings.Contains(v, "AQB/9xVlm") {
			t.Errorf("violation output leaked secret string: %s", v)
		}
	}

	// 10. FIX_v3: File containing a fake CephX key at .git/config and x/.git/objects/y → each file is a hit
	gitScanDir := filepath.Join(tmpDir, "git_scan_test")
	gitDir1 := filepath.Join(gitScanDir, ".git")
	gitDir2 := filepath.Join(gitScanDir, "x", ".git", "objects")
	if err := os.MkdirAll(gitDir1, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(gitDir2, 0o755); err != nil {
		t.Fatal(err)
	}
	file1 := filepath.Join(gitDir1, "config")
	file2 := filepath.Join(gitDir2, "y")
	if err := os.WriteFile(file1, []byte(fakeCephX), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file2, []byte(fakeCephX), 0o644); err != nil {
		t.Fatal(err)
	}
	gitHits, gitUnscannables, err := s.ScanDir(gitScanDir, nil)
	if err != nil {
		t.Fatalf("ScanDir failed on git test dir: %v", err)
	}
	if len(gitUnscannables) != 0 {
		t.Errorf("expected 0 unscannables, got: %+v", gitUnscannables)
	}
	if len(gitHits) != 2 {
		t.Fatalf("expected exactly 2 hits for .git files, got %d (%+v)", len(gitHits), gitHits)
	}
}
