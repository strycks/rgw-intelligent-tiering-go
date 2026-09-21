package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseID(t *testing.T) {
	valid := []struct {
		input    string
		expected uint32
	}{
		{"1", 1},
		{"12\n", 12},
		{"4294967295", 4294967295},
		{"987654\n", 987654},
	}

	for _, tc := range valid {
		got, err := ParseID([]byte(tc.input))
		if err != nil {
			t.Errorf("ParseID(%q) error: %v", tc.input, err)
		}
		if got != tc.expected {
			t.Errorf("ParseID(%q) = %d; want %d", tc.input, got, tc.expected)
		}
	}

	invalid := []string{
		"",
		"\n",
		"0",
		"01",
		" 12",
		"12 ",
		"12\r\n",
		"12\n34",
		"-5",
		"+5",
		"abc",
		"4294967296", // overflow
		"12345678901234567890123456789012345678901234567890123456789012345", // > 64 bytes
	}

	for _, in := range invalid {
		_, err := ParseID([]byte(in))
		if err == nil {
			t.Errorf("ParseID(%q) expected error, got nil", in)
		}
	}
}

func TestConfigUnknownFields(t *testing.T) {
	tmpDir := t.TempDir()
	confPath := filepath.Join(tmpDir, "config.json")
	content := `{
		"socket_path": "/run/rgw-tiering/access.sock",
		"unknown_field": "disallowed"
	}`
	if err := os.WriteFile(confPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := LoadConfig(confPath)
	if err == nil {
		t.Fatal("expected error on unknown field, got nil")
	}
}

func TestConfigValidation(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultConfig validation failed: %v", err)
	}

	// Test invalid worker count
	cfg.WorkerShardCnt = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for worker_shard_cnt = 0")
	}
	cfg.WorkerShardCnt = 257
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for worker_shard_cnt = 257")
	}
	cfg.WorkerShardCnt = 4

	// Test placeholder ceph_identity
	cfg.CephIdentity = "CHANGE-ME"
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for ceph_identity = CHANGE-ME")
	}
	cfg.CephIdentity = ""

	// Test non-absolute path
	cfg.SocketPath = "relative.sock"
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for relative socket_path")
	}
}
