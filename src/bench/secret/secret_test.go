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

	// 3. Real zstd file containing a fake CephX key → hit
	zstdFile := filepath.Join(tmpDir, "secret.zst")
	var zstdBuf bytes.Buffer
	enc, err := zstd.NewWriter(&zstdBuf)
	if err != nil {
		t.Fatal(err)
	}
	fakeCephX := "key = AQB/9xVlmabcdef1234567890abcdef12345678==\n"
	_, _ = enc.Write([]byte(fakeCephX))
	_ = enc.Close()
	if err := os.WriteFile(zstdFile, zstdBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	hitsZstd, unscannableZstd, err := s.ScanFile(zstdFile)
	if err != nil {
		t.Fatalf("unexpected error scanning zstd file: %v", err)
	}
	if len(unscannableZstd) != 0 {
		t.Errorf("real zstd file should not be unscannable, got: %+v", unscannableZstd)
	}
	foundCephXInZstd := false
	for _, h := range hitsZstd {
		if h.PatternID == "CEPHX_KEY" {
			foundCephXInZstd = true
		}
	}
	if !foundCephXInZstd {
		t.Errorf("expected CEPHX_KEY hit inside real zstd file")
	}

	// 4. .zst file that is not zstd → unscannable
	corruptZstFile := filepath.Join(tmpDir, "corrupt.zst")
	if err := os.WriteFile(corruptZstFile, []byte("this is plain text not zstd"), 0o644); err != nil {
		t.Fatal(err)
	}
	hitsCorrupt, unscannableCorrupt, err := s.ScanFile(corruptZstFile)
	if err != nil {
		t.Fatalf("unexpected error scanning corrupt zst file: %v", err)
	}
	if len(hitsCorrupt) != 0 {
		t.Errorf("expected 0 hits for corrupt zst file, got %d", len(hitsCorrupt))
	}
	if len(unscannableCorrupt) != 1 {
		t.Fatalf("expected 1 unscannable for corrupt zst file, got %d", len(unscannableCorrupt))
	}
	if !strings.Contains(unscannableCorrupt[0].Reason, "zstd") {
		t.Errorf("expected zstd decompression reason for corrupt zst file, got: %s", unscannableCorrupt[0].Reason)
	}

	// 5. .tar.gz file in the directory → unscannable
	tarGzFile := filepath.Join(tmpDir, "nested.tar.gz")
	if err := os.WriteFile(tarGzFile, []byte("dummy tar gz content"), 0o644); err != nil {
		t.Fatal(err)
	}
	hitsTar, unscannableTar, err := s.ScanFile(tarGzFile)
	if err != nil {
		t.Fatalf("unexpected error scanning tar.gz file: %v", err)
	}
	if len(hitsTar) != 0 {
		t.Errorf("expected 0 hits for tar.gz file, got %d", len(hitsTar))
	}
	if len(unscannableTar) != 1 {
		t.Fatalf("expected 1 unscannable for tar.gz file, got %d", len(unscannableTar))
	}

	// 6. Output does not contain the matched string
	allHits := append(hitsDirty, hitsZstd...)
	allUnscannables := append(unscannableCorrupt, unscannableTar...)
	violations := FormatViolations(allHits, allUnscannables)
	for _, v := range violations {
		if strings.Contains(v, env8Secret) || strings.Contains(v, "AKIAIOSFODNN7EXAMPLE") || strings.Contains(v, "AQB/9xVlm") {
			t.Errorf("violation output leaked secret string: %s", v)
		}
	}
}
