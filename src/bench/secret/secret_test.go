package secret

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// U-B-13: Every pattern of §11.3 is detected; output does not contain the matched string; clean file → no hit
func TestUB13_SecretScanner(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "secret-scan-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	secretVal := "SuperSecretEnvKey999988887777"
	t.Setenv("AWS_SECRET_ACCESS_KEY", secretVal)
	s := NewScanner()

	// 1. Clean file -> no hits
	cleanFile := filepath.Join(tmpDir, "clean.txt")
	cleanContent := "This is a clean file without any secrets.\nAnother regular line.\n"
	if err := os.WriteFile(cleanFile, []byte(cleanContent), 0o644); err != nil {
		t.Fatalf("failed to write clean file: %v", err)
	}
	hitsClean, err := s.ScanFile(cleanFile)
	if err != nil {
		t.Fatalf("unexpected error scanning clean file: %v", err)
	}
	if len(hitsClean) != 0 {
		t.Errorf("expected 0 hits for clean file, got: %+v", hitsClean)
	}

	// 2. Dirty file containing each secret pattern
	dirtyFile := filepath.Join(tmpDir, "dirty.txt")
	dirtyLines := []string{
		"line 1: AKIAIOSFODNN7EXAMPLE",                         // AWS_ACCESS_KEY_ID
		"line 2: aws_secret_access_key = something",            // AWS_SECRET_ACCESS_KEY_WORD
		"line 3: AWS_SECRET_ACCESS_KEY=my_key",                 // AWS_SECRET_ACCESS_KEY_ENV
		"line 4: key = AQB/9xVlmabcdef1234567890abcdef12345678== ", // CEPHX_KEY
		"line 5: [client.rgw-tiering-agent]",                   // CLIENT_KEYRING_HEADER
		"line 6: -----BEGIN RSA PRIVATE KEY-----",              // PRIVATE_KEY
		"line 7: exact env match: " + secretVal,                // ENV_SECRET_EXACT_MATCH
	}
	if err := os.WriteFile(dirtyFile, []byte(strings.Join(dirtyLines, "\n")), 0o644); err != nil {
		t.Fatalf("failed to write dirty file: %v", err)
	}

	hitsDirty, err := s.ScanFile(dirtyFile)
	if err != nil {
		t.Fatalf("unexpected error scanning dirty file: %v", err)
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
			t.Errorf("pattern %q was not detected in dirty file hits", pat)
		}
	}

	// 3. FormatHits: formatted output must NEVER contain matched secret values!
	formatted := FormatHits(hitsDirty)
	for _, line := range formatted {
		if strings.Contains(line, secretVal) || strings.Contains(line, "AKIAIOSFODNN7EXAMPLE") || strings.Contains(line, "AQB/9xVlm") {
			t.Errorf("formatted hit leaked secret content: %s", line)
		}
		// Must be <file>:<line>:<pattern id>
		parts := strings.Split(line, ":")
		if len(parts) < 3 {
			t.Errorf("formatted hit does not match <file>:<line>:<pattern id>: %s", line)
		}
	}
}
