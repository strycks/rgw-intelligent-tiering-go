// SPDX-License-Identifier: LGPL-2.1-or-later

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

func TestConfigTrailingGarbage(t *testing.T) {
	tmpDir := t.TempDir()
	confPath := filepath.Join(tmpDir, "config.json")
	// JSON document followed by trailing garbage
	content := `{
		"socket_path": "/run/rgw-tiering/access.sock"
	} extra_garbage`
	if err := os.WriteFile(confPath, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := LoadConfig(confPath)
	if err == nil {
		t.Fatal("expected error on trailing garbage, got nil")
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

	// Test empty state_pool
	cfg.StatePool = ""
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for empty state_pool")
	}
	cfg.StatePool = "tiering-state"

	// Test base_namespace
	cfg.BaseNamespace = ""
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for empty base_namespace")
	}
	cfg.BaseNamespace = "INVALID_UPPER"
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for uppercase base_namespace")
	}
	cfg.BaseNamespace = "-invalid-leading-dash"
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for leading dash in base_namespace")
	}
	cfg.BaseNamespace = "tiering-v1"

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
	cfg.SocketPath = "/run/rgw-tiering/access.sock"

	// Test bounded retry fields (Section 26.1)
	cfg.HandoffMaxAttempts = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for handoff_max_attempts = 0")
	}
	cfg.HandoffMaxAttempts = 5

	cfg.HandoffMaxElapsedMs = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for handoff_max_elapsed_ms = 0")
	}
	cfg.HandoffMaxElapsedMs = 10000

	cfg.ControlMaxAttempts = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for control_max_attempts = 0")
	}
	cfg.ControlMaxAttempts = 5

	cfg.ControlMaxElapsedMs = -100
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for control_max_elapsed_ms < 0")
	}
	cfg.ControlMaxElapsedMs = 10000

	cfg.CounterReadMaxAttempts = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for counter_read_max_attempts = 0")
	}
	cfg.CounterReadMaxAttempts = 5

	cfg.CounterReadMaxElapsedMs = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for counter_read_max_elapsed_ms = 0")
	}
	cfg.CounterReadMaxElapsedMs = 10000

	cfg.CounterSetMaxAttempts = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for counter_set_max_attempts = 0")
	}
	cfg.CounterSetMaxAttempts = 5

	cfg.CounterSetMaxElapsedMs = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for counter_set_max_elapsed_ms = 0")
	}
	cfg.CounterSetMaxElapsedMs = 10000

	cfg.ScheduleMaxAttempts = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for schedule_max_attempts = 0")
	}
	cfg.ScheduleMaxAttempts = 3

	cfg.ScheduleMaxElapsedMs = 0
	if err := cfg.Validate(); err == nil {
		t.Error("expected error for schedule_max_elapsed_ms = 0")
	}
	cfg.ScheduleMaxElapsedMs = 10000

	// Check duration helper conversions
	if cfg.HandoffMaxElapsed().Milliseconds() != 10000 {
		t.Errorf("HandoffMaxElapsed() = %v, want 10s", cfg.HandoffMaxElapsed())
	}
	if cfg.ControlMaxElapsed().Milliseconds() != 10000 {
		t.Errorf("ControlMaxElapsed() = %v, want 10s", cfg.ControlMaxElapsed())
	}
	if cfg.CounterReadMaxElapsed().Milliseconds() != 10000 {
		t.Errorf("CounterReadMaxElapsed() = %v, want 10s", cfg.CounterReadMaxElapsed())
	}
	if cfg.CounterSetMaxElapsed().Milliseconds() != 10000 {
		t.Errorf("CounterSetMaxElapsed() = %v, want 10s", cfg.CounterSetMaxElapsed())
	}
	if cfg.ScheduleMaxElapsed().Milliseconds() != 10000 {
		t.Errorf("ScheduleMaxElapsed() = %v, want 10s", cfg.ScheduleMaxElapsed())
	}
}

func TestConfigDurationOverflow(t *testing.T) {
	cfg := DefaultConfig()

	// Safe max ms passes
	cfg.FlushIntervalMs = int(maxSafeMs)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected maxSafeMs to be valid, got: %v", err)
	}

	// Beyond maxSafeMs fails
	cfg.FlushIntervalMs = int(maxSafeMs) + 1 // if int can hold it
	// On 64-bit int, test a huge value
	hugeMs := int64(1) << 60
	cfg.FlushIntervalMs = int(hugeMs)
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for huge FlushIntervalMs, got nil")
	}
	cfg.FlushIntervalMs = 5000

	// Negative values fail
	cfg.RetryBaseMs = -10
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for negative RetryBaseMs")
	}
	cfg.RetryBaseMs = 100

	// RetryMaxMs < RetryBaseMs fails
	cfg.RetryMaxMs = 50
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for RetryMaxMs < RetryBaseMs")
	}
	cfg.RetryMaxMs = 5000

	// Negative timeouts in seconds fail
	cfg.RadosOsdOpTimeoutSeconds = -1
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for negative RadosOsdOpTimeoutSeconds")
	}
	cfg.RadosOsdOpTimeoutSeconds = 0

	// Huge seconds fail
	cfg.RadosOsdOpTimeoutSeconds = int(maxSafeSeconds) + 100000
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for huge RadosOsdOpTimeoutSeconds")
	}
	cfg.RadosOsdOpTimeoutSeconds = 0
}

func TestU_ICFG_01(t *testing.T) {
	// (a) absent -> default 5
	tmpDir := t.TempDir()
	confPath := filepath.Join(tmpDir, "config_absent.json")
	if err := os.WriteFile(confPath, []byte(`{"socket_path": "/run/test.sock"}`), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(confPath)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if cfg.CounterCASConflictMaxAttempts != 5 {
		t.Fatalf("expected CounterCASConflictMaxAttempts = 5 when absent, got %d", cfg.CounterCASConflictMaxAttempts)
	}

	// (b) 0 -> validate error
	cfg0 := DefaultConfig()
	cfg0.CounterCASConflictMaxAttempts = 0
	if err := cfg0.Validate(); err == nil {
		t.Fatal("expected validation error for CounterCASConflictMaxAttempts=0, got nil")
	}

	// (c) 101 -> validate error
	cfg101 := DefaultConfig()
	cfg101.CounterCASConflictMaxAttempts = 101
	if err := cfg101.Validate(); err == nil {
		t.Fatal("expected validation error for CounterCASConflictMaxAttempts=101, got nil")
	}

	// (d) 5 -> ok
	cfg5 := DefaultConfig()
	cfg5.CounterCASConflictMaxAttempts = 5
	if err := cfg5.Validate(); err != nil {
		t.Fatalf("expected validation success for CounterCASConflictMaxAttempts=5, got %v", err)
	}
}

func TestU_ICFG_02(t *testing.T) {
	// (a) file only containing {"socket_path": "/run/test.sock"} -> ControlPool == "tiering-control"
	tmpDir := t.TempDir()
	confPath := filepath.Join(tmpDir, "config_default_control.json")
	if err := os.WriteFile(confPath, []byte(`{"socket_path": "/run/test.sock"}`), 0644); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(confPath)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if cfg.ControlPool != "tiering-control" {
		t.Fatalf("expected ControlPool == tiering-control, got %q", cfg.ControlPool)
	}

	// (b) DefaultConfig() with ControlPool = "" -> Validate() error
	cfgEmpty := DefaultConfig()
	cfgEmpty.ControlPool = ""
	if err := cfgEmpty.Validate(); err == nil {
		t.Fatal("expected error for empty ControlPool, got nil")
	}

	// (c) ControlPool equals StatePool, CounterPool, SchedulePool (3 cases) -> error
	cfgSameState := DefaultConfig()
	cfgSameState.ControlPool = cfgSameState.StatePool
	if err := cfgSameState.Validate(); err == nil {
		t.Fatal("expected error for ControlPool == StatePool, got nil")
	}

	cfgSameCnt := DefaultConfig()
	cfgSameCnt.ControlPool = cfgSameCnt.CounterPool
	if err := cfgSameCnt.Validate(); err == nil {
		t.Fatal("expected error for ControlPool == CounterPool, got nil")
	}

	cfgSameSched := DefaultConfig()
	cfgSameSched.ControlPool = cfgSameSched.SchedulePool
	if err := cfgSameSched.Validate(); err == nil {
		t.Fatal("expected error for ControlPool == SchedulePool, got nil")
	}

	// (d) "ctl-x" -> valid
	cfgValid := DefaultConfig()
	cfgValid.ControlPool = "ctl-x"
	if err := cfgValid.Validate(); err != nil {
		t.Fatalf("expected valid for ControlPool = ctl-x, got %v", err)
	}

	// (e) file {"control_pool": "ctl-x"} -> LoadConfig returns ControlPool == "ctl-x"
	confPathCustom := filepath.Join(tmpDir, "config_custom_control.json")
	if err := os.WriteFile(confPathCustom, []byte(`{"control_pool": "ctl-x"}`), 0644); err != nil {
		t.Fatal(err)
	}
	cfgCustom, err := LoadConfig(confPathCustom)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if cfgCustom.ControlPool != "ctl-x" {
		t.Fatalf("expected ControlPool == ctl-x, got %q", cfgCustom.ControlPool)
	}
}
