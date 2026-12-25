// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for agent config parsing, validation, and ingress IDs file parsing.
// Spec reference: PLAN_v1.md section 21.1 (U-CFG-01, U-IDS-01); docs/PLANS/sched-recon/PLAN_v1.md §4.1, §8.1 (U-SR-10); docs/PLANS/agent-backoff/PLAN_v1.md §5.1, §9.1 (U-AB-10); docs/PLANS/sched-scale/PLAN_v1.md §5.1, §8.
// Key Invariant: Rejects unknown fields, invalid values, and invalid IDs with proper errors.
// Boundary: Unit tests only; uses temp files.

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempFile(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "temp_file")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatalf("failed to write temp file: %v", err)
	}
	return path
}

func validMinimalJSON(cephConf, keyring, ingressFile string) string {
	return `{
		"ceph_conf": "` + cephConf + `",
		"ceph_identity": "client.admin",
		"keyring_path": "` + keyring + `",
		"state_pool": "state-pool",
		"control_pool": "ctl-pool",
		"counter_pool": "cnt-pool",
		"schedule_pool": "sched-pool",
		"ingress_ids_file": "` + ingressFile + `",
		"transition_socket": "/tmp/test.sock",
		"policy": {
			"ewma_alpha": 0.5,
			"tiers": [
				{"storage_class": "STANDARD", "also_matches": [], "min_score": 1.0},
				{"storage_class": "COLD", "also_matches": [], "min_score": 0}
			],
			"min_object_size_bytes": 0,
			"defer_days": 1,
			"max_eval_horizon_days": 365
		}
	}`
}

func TestU_CFG_01(t *testing.T) {
	cephConf := writeTempFile(t, "# ceph conf")
	keyring := writeTempFile(t, "# keyring")
	ingressFile := writeTempFile(t, "1\n2\n")

	// 1. Valid minimal
	validJSON := validMinimalJSON(cephConf, keyring, ingressFile)
	cfg, err := Load(strings.NewReader(validJSON))
	if err != nil {
		t.Fatalf("expected valid config to load, got: %v", err)
	}
	if cfg.BaseNamespace != "tiering-v1" {
		t.Fatalf("expected default base_namespace 'tiering-v1', got %q", cfg.BaseNamespace)
	}

	// 2. Unknown field
	unknownJSON := strings.Replace(validJSON, `"ceph_identity"`, `"unknown_field": "x", "ceph_identity"`, 1)
	if _, err := Load(strings.NewReader(unknownJSON)); err == nil {
		t.Fatal("expected error for unknown field, got nil")
	}

	// 3. Missing policy
	noPolicyJSON := `{
		"ceph_conf": "` + cephConf + `",
		"ceph_identity": "client.admin",
		"keyring_path": "` + keyring + `",
		"state_pool": "state-pool",
		"control_pool": "ctl-pool",
		"counter_pool": "cnt-pool",
		"schedule_pool": "sched-pool",
		"ingress_ids_file": "` + ingressFile + `",
		"transition_socket": "/tmp/test.sock"
	}`
	if _, err := Load(strings.NewReader(noPolicyJSON)); err == nil {
		t.Fatal("expected error for missing policy, got nil")
	}

	// 4. lease_ms <= transition_rpc_timeout_ms
	badLeaseJSON := strings.Replace(validJSON, `"ceph_identity"`, `"lease_ms": 10000, "transition_rpc_timeout_ms": 10000, "ceph_identity"`, 1)
	if _, err := Load(strings.NewReader(badLeaseJSON)); err == nil {
		t.Fatal("expected error for lease_ms <= transition_rpc_timeout_ms, got nil")
	}

	// 5. DS-dependent validation: ds=60 -> dsMs=60000
	// a) tick > ds*1000
	cfg.SchedulerTickMs = 60001
	if err := cfg.ValidateWithDS(60); err == nil {
		t.Fatal("expected error for tick > ds*1000, got nil")
	}
	cfg.SchedulerTickMs = 60000

	// b) grace >= ds*1000
	cfg.CloseGraceMs = 60000
	if err := cfg.ValidateWithDS(60); err == nil {
		t.Fatal("expected error for grace >= ds*1000, got nil")
	}

	// c) grace 999
	cfg.CloseGraceMs = 999
	if err := cfg.ValidateWithDS(60); err == nil {
		t.Fatal("expected error for grace 999, got nil")
	}

	// Valid DS
	cfg.CloseGraceMs = 10000
	if err := cfg.ValidateWithDS(60); err != nil {
		t.Fatalf("expected valid DS validation, got %v", err)
	}
}

func TestU_IDS_01(t *testing.T) {
	// 1. Valid file: comments, blanks, valid numbers
	validContent := `
	# This is a comment
	1
	  42

	# another comment
	4294967295
	`
	path := writeTempFile(t, validContent)
	ids, err := ParseIngressIDsFile(path)
	if err != nil {
		t.Fatalf("unexpected error parsing valid ingress IDs: %v", err)
	}
	if len(ids) != 3 || ids[0] != 1 || ids[1] != 42 || ids[2] != 4294967295 {
		t.Fatalf("unexpected parsed IDs: %v", ids)
	}

	// 2. Duplicate ID
	dupContent := "1\n2\n1\n"
	dupPath := writeTempFile(t, dupContent)
	if _, err := ParseIngressIDsFile(dupPath); err == nil {
		t.Fatal("expected error for duplicate ID, got nil")
	}

	// 3. ID = "0" (out of 1..4294967295)
	zeroContent := "0\n"
	zeroPath := writeTempFile(t, zeroContent)
	if _, err := ParseIngressIDsFile(zeroPath); err == nil {
		t.Fatal("expected error for ID 0, got nil")
	}

	// 4. ID = "01" (non-canonical leading zero)
	leadingZeroContent := "01\n"
	lzPath := writeTempFile(t, leadingZeroContent)
	if _, err := ParseIngressIDsFile(lzPath); err == nil {
		t.Fatal("expected error for non-canonical leading zero '01', got nil")
	}

	// 5. Empty file (only comments and blanks)
	emptyContent := "# only comments\n\n  \n"
	emptyPath := writeTempFile(t, emptyContent)
	if _, err := ParseIngressIDsFile(emptyPath); err == nil {
		t.Fatal("expected error for empty IDs file, got nil")
	}
}

// U-CFG-02: Strict config decoding (nulls, empty defaults, trailing tokens)
func TestU_CFG_02(t *testing.T) {
	cephConf := writeTempFile(t, "# ceph conf")
	keyring := writeTempFile(t, "# keyring")
	ingressFile := writeTempFile(t, "1\n2\n")
	baseJSON := validMinimalJSON(cephConf, keyring, ingressFile)

	cases := []struct {
		desc      string
		modify    func(string) string
		wantError bool
	}{
		{
			desc: `base_namespace:""`,
			modify: func(s string) string {
				return strings.Replace(s, `"state_pool"`, `"base_namespace": "", "state_pool"`, 1)
			},
			wantError: true,
		},
		{
			desc: `ceph_cluster:""`,
			modify: func(s string) string {
				return strings.Replace(s, `"state_pool"`, `"ceph_cluster": "", "state_pool"`, 1)
			},
			wantError: true,
		},
		{
			desc: `worker_count:null`,
			modify: func(s string) string {
				return strings.Replace(s, `"state_pool"`, `"worker_count": null, "state_pool"`, 1)
			},
			wantError: true,
		},
		{
			desc: `policy:null`,
			modify: func(s string) string {
				idx := strings.Index(s, `"policy":`)
				return s[:idx] + `"policy": null}`
			},
			wantError: true,
		},
		{
			desc: `null in tier`,
			modify: func(s string) string {
				return strings.Replace(s, `"min_score": 1.0`, `"min_score": null`, 1)
			},
			wantError: true,
		},
		{
			desc: `object + ]`,
			modify: func(s string) string {
				return s + "]"
			},
			wantError: true,
		},
		{
			desc: `object + {}`,
			modify: func(s string) string {
				return s + "{}"
			},
			wantError: true,
		},
		{
			desc: `object + whitespace`,
			modify: func(s string) string {
				return s + "  \n\t \r\n  "
			},
			wantError: false,
		},
	}

	for _, tc := range cases {
		jsonStr := tc.modify(baseJSON)

		// Test Load
		_, errLoad := Load(strings.NewReader(jsonStr))
		if tc.wantError && errLoad == nil {
			t.Errorf("Load (%s): expected error, got nil", tc.desc)
		}
		if !tc.wantError && errLoad != nil {
			t.Errorf("Load (%s): unexpected error: %v", tc.desc, errLoad)
		}

		// Test LoadFileForMode
		cfgFile := writeTempFile(t, jsonStr)
		_, errMode := LoadFileForMode(cfgFile)
		if tc.wantError && errMode == nil {
			t.Errorf("LoadFileForMode (%s): expected error, got nil", tc.desc)
		}
		if !tc.wantError && errMode != nil {
			t.Errorf("LoadFileForMode (%s): unexpected error: %v", tc.desc, errMode)
		}
	}
}

// TestU_CFG_03 tests gc_after_days and gc_spread_days configuration validation per PLAN_v1 section 15.3.
func TestU_CFG_03(t *testing.T) {
	cephConf := writeTempFile(t, "# ceph conf")
	keyring := writeTempFile(t, "# keyring")
	ingressFile := writeTempFile(t, "1\n2\n")

	// 1. absent -> 1 and 7
	base := validMinimalJSON(cephConf, keyring, ingressFile)
	cfg, err := Load(strings.NewReader(base))
	if err != nil {
		t.Fatalf("expected valid config when gc fields absent, got %v", err)
	}
	if cfg.GCAfterDays != 1 {
		t.Fatalf("expected default GCAfterDays=1, got %d", cfg.GCAfterDays)
	}
	if cfg.GCSpreadDays != 7 {
		t.Fatalf("expected default GCSpreadDays=7, got %d", cfg.GCSpreadDays)
	}

	invalidCases := []struct {
		name    string
		snippet string
	}{
		// gc_after_days
		{"gc_after_days 0", `"gc_after_days": 0`},
		{"gc_after_days 3651", `"gc_after_days": 3651`},
		{"gc_after_days null", `"gc_after_days": null`},
		{"gc_after_days string", `"gc_after_days": "1"`},
		{"gc_after_days float", `"gc_after_days": 1.5`},

		// gc_spread_days
		{"gc_spread_days 0", `"gc_spread_days": 0`},
		{"gc_spread_days 366", `"gc_spread_days": 366`},
		{"gc_spread_days null", `"gc_spread_days": null`},
		{"gc_spread_days string", `"gc_spread_days": "1"`},
		{"gc_spread_days float", `"gc_spread_days": 1.5`},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			jsonStr := strings.Replace(base, `"policy":`, tc.snippet+",\n\"policy\":", 1)
			_, err := Load(strings.NewReader(jsonStr))
			if err == nil {
				t.Fatalf("expected ErrConfigValidation for %s, got nil", tc.name)
			}
			if !errors.Is(err, ErrConfigValidation) {
				t.Fatalf("expected errors.Is(err, ErrConfigValidation) for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestU_CFG_04(t *testing.T) {
	cephConf := writeTempFile(t, "# ceph conf")
	keyring := writeTempFile(t, "# keyring")
	ingressFile := writeTempFile(t, "1\n2\n")
	base := validMinimalJSON(cephConf, keyring, ingressFile)

	t.Run("missing", func(t *testing.T) {
		jsonStr := strings.Replace(base, `"control_pool": "ctl-pool",`, "", 1)
		_, err := Load(strings.NewReader(jsonStr))
		if err == nil {
			t.Fatal("expected error for missing control_pool, got nil")
		}
		if !errors.Is(err, ErrConfigValidation) {
			t.Fatalf("expected ErrConfigValidation, got %v", err)
		}
		if !strings.Contains(err.Error(), "control_pool is required") {
			t.Fatalf("expected error message to contain 'control_pool is required', got %v", err)
		}
	})

	t.Run("empty", func(t *testing.T) {
		jsonStr := strings.Replace(base, `"control_pool": "ctl-pool"`, `"control_pool": ""`, 1)
		_, err := Load(strings.NewReader(jsonStr))
		if err == nil {
			t.Fatal("expected error for empty control_pool, got nil")
		}
		if !errors.Is(err, ErrConfigValidation) {
			t.Fatalf("expected ErrConfigValidation, got %v", err)
		}
		if !strings.Contains(err.Error(), "control_pool is required") {
			t.Fatalf("expected error message to contain 'control_pool is required', got %v", err)
		}
	})

	t.Run("equals_state", func(t *testing.T) {
		jsonStr := strings.Replace(base, `"control_pool": "ctl-pool"`, `"control_pool": "state-pool"`, 1)
		_, err := Load(strings.NewReader(jsonStr))
		if err == nil {
			t.Fatal("expected error for control_pool equals state_pool, got nil")
		}
		if !errors.Is(err, ErrConfigValidation) {
			t.Fatalf("expected ErrConfigValidation, got %v", err)
		}
		if !strings.Contains(err.Error(), "control_pool must differ") {
			t.Fatalf("expected error message to contain 'control_pool must differ', got %v", err)
		}
	})

	t.Run("equals_counter", func(t *testing.T) {
		jsonStr := strings.Replace(base, `"control_pool": "ctl-pool"`, `"control_pool": "cnt-pool"`, 1)
		_, err := Load(strings.NewReader(jsonStr))
		if err == nil {
			t.Fatal("expected error for control_pool equals counter_pool, got nil")
		}
		if !errors.Is(err, ErrConfigValidation) {
			t.Fatalf("expected ErrConfigValidation, got %v", err)
		}
		if !strings.Contains(err.Error(), "control_pool must differ") {
			t.Fatalf("expected error message to contain 'control_pool must differ', got %v", err)
		}
	})

	t.Run("equals_schedule", func(t *testing.T) {
		jsonStr := strings.Replace(base, `"control_pool": "ctl-pool"`, `"control_pool": "sched-pool"`, 1)
		_, err := Load(strings.NewReader(jsonStr))
		if err == nil {
			t.Fatal("expected error for control_pool equals schedule_pool, got nil")
		}
		if !errors.Is(err, ErrConfigValidation) {
			t.Fatalf("expected ErrConfigValidation, got %v", err)
		}
		if !strings.Contains(err.Error(), "control_pool must differ") {
			t.Fatalf("expected error message to contain 'control_pool must differ', got %v", err)
		}
	})

	t.Run("valid", func(t *testing.T) {
		cfg, err := Load(strings.NewReader(base))
		if err != nil {
			t.Fatalf("expected valid config to load, got %v", err)
		}
		if cfg.ControlPool != "ctl-pool" {
			t.Fatalf("expected ControlPool == ctl-pool, got %q", cfg.ControlPool)
		}
	})

	t.Run("mode_without_control", func(t *testing.T) {
		jsonStr := strings.Replace(base, `"control_pool": "ctl-pool",`, "", 1)
		cfgFile := writeTempFile(t, jsonStr)
		cfg, err := LoadFileForMode(cfgFile)
		if err != nil {
			t.Fatalf("expected LoadFileForMode to succeed without control_pool, got %v", err)
		}
		if cfg == nil {
			t.Fatal("expected non-nil config")
		}
	})
}

// U-WO-17: transition_requeue_delay_ms:
// default 60000; 999 error; equal to lease_ms error; lease_ms-1 valid; null error.
func TestU_WO_17(t *testing.T) {
	cephConf := writeTempFile(t, "[global]\n")
	keyring := writeTempFile(t, "[client.admin]\nkey = AQB\n")
	ingressFile := writeTempFile(t, "1\n")

	base := validMinimalJSON(cephConf, keyring, ingressFile)

	// 1. Default value when omitted
	cfg, err := Load(strings.NewReader(base))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.TransitionRequeueDelayMs != 60000 {
		t.Fatalf("expected default 60000, got %d", cfg.TransitionRequeueDelayMs)
	}

	// 2. Value 999 is invalid (< 1000)
	json999 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_requeue_delay_ms": 999}`
	_, err = Load(strings.NewReader(json999))
	if err == nil || !strings.Contains(err.Error(), "transition_requeue_delay_ms must be 1000..lease_ms-1") {
		t.Fatalf("expected 1000..lease_ms-1 error for 999, got: %v", err)
	}

	// 3. Value equal to lease_ms (default 3600000) is invalid
	jsonEqual := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_requeue_delay_ms": 3600000}`
	_, err = Load(strings.NewReader(jsonEqual))
	if err == nil || !strings.Contains(err.Error(), "transition_requeue_delay_ms must be 1000..lease_ms-1") {
		t.Fatalf("expected 1000..lease_ms-1 error for equal, got: %v", err)
	}

	// 4. Value lease_ms - 1 is valid
	jsonValid := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_requeue_delay_ms": 3599999}`
	cfgValid, err := Load(strings.NewReader(jsonValid))
	if err != nil {
		t.Fatalf("expected valid for lease_ms-1, got err: %v", err)
	}
	if cfgValid.TransitionRequeueDelayMs != 3599999 {
		t.Fatalf("expected 3599999, got %d", cfgValid.TransitionRequeueDelayMs)
	}

	// 5. Value null is rejected
	jsonNull := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_requeue_delay_ms": null}`
	_, err = Load(strings.NewReader(jsonNull))
	if err == nil || !strings.Contains(err.Error(), "null value not allowed") {
		t.Fatalf("expected null error, got: %v", err)
	}
}

// U-WO-25: transition_lane_size and transition_lane_capacity:
// defaults 1 and 64; 0 is an error; 257 is an error; capacity 65537 is an error; null is an error;
// config.vstart.json and config.example.json load.
func TestU_WO_25(t *testing.T) {
	cephConf := writeTempFile(t, "[global]\n")
	keyring := writeTempFile(t, "[client.admin]\nkey = AQB\n")
	ingressFile := writeTempFile(t, "1\n")

	base := validMinimalJSON(cephConf, keyring, ingressFile)

	// 1. Defaults
	cfg, err := Load(strings.NewReader(base))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.TransitionLaneSize != 1 {
		t.Fatalf("expected default TransitionLaneSize=1, got %d", cfg.TransitionLaneSize)
	}
	if cfg.TransitionLaneCapacity != 64 {
		t.Fatalf("expected default TransitionLaneCapacity=64, got %d", cfg.TransitionLaneCapacity)
	}

	// 2. size 0 error
	jsonSize0 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_lane_size": 0}`
	_, err = Load(strings.NewReader(jsonSize0))
	if err == nil || !strings.Contains(err.Error(), "transition_lane_size must be 1..256") {
		t.Fatalf("expected 1..256 error for size 0, got: %v", err)
	}

	// 3. size 257 error
	jsonSize257 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_lane_size": 257}`
	_, err = Load(strings.NewReader(jsonSize257))
	if err == nil || !strings.Contains(err.Error(), "transition_lane_size must be 1..256") {
		t.Fatalf("expected 1..256 error for size 257, got: %v", err)
	}

	// 4. capacity 0 error
	jsonCap0 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_lane_capacity": 0}`
	_, err = Load(strings.NewReader(jsonCap0))
	if err == nil || !strings.Contains(err.Error(), "transition_lane_capacity must be 1..65536") {
		t.Fatalf("expected 1..65536 error for cap 0, got: %v", err)
	}

	// 5. capacity 65537 error
	jsonCap65537 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_lane_capacity": 65537}`
	_, err = Load(strings.NewReader(jsonCap65537))
	if err == nil || !strings.Contains(err.Error(), "transition_lane_capacity must be 1..65536") {
		t.Fatalf("expected 1..65536 error for cap 65537, got: %v", err)
	}

	// 6. null rejected
	jsonNullSize := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_lane_size": null}`
	_, err = Load(strings.NewReader(jsonNullSize))
	if err == nil || !strings.Contains(err.Error(), "null value not allowed") {
		t.Fatalf("expected null error for lane size, got: %v", err)
	}
	jsonNullCap := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transition_lane_capacity": null}`
	_, err = Load(strings.NewReader(jsonNullCap))
	if err == nil || !strings.Contains(err.Error(), "null value not allowed") {
		t.Fatalf("expected null error for lane cap, got: %v", err)
	}

	// 7. config.example.json loads with mock files
	exampleData, err := os.ReadFile("../../config.example.json")
	if err != nil {
		t.Fatalf("failed to read config.example.json: %v", err)
	}
	var exMap map[string]interface{}
	if err := json.Unmarshal(exampleData, &exMap); err != nil {
		t.Fatalf("unmarshal config.example.json failed: %v", err)
	}
	exMap["ceph_conf"] = cephConf
	exMap["keyring_path"] = keyring
	exMap["ingress_ids_file"] = ingressFile
	exJSON, _ := json.Marshal(exMap)
	cfgEx, err := Load(bytes.NewReader(exJSON))
	if err != nil {
		t.Fatalf("Load config.example.json failed: %v", err)
	}
	if cfgEx.TransitionLaneSize != 1 || cfgEx.TransitionLaneCapacity != 64 || cfgEx.TransitionRequeueDelayMs != 60000 {
		t.Fatalf("unexpected values in config.example.json: size=%d cap=%d delay=%d", cfgEx.TransitionLaneSize, cfgEx.TransitionLaneCapacity, cfgEx.TransitionRequeueDelayMs)
	}

	// 8. config.vstart.json loads with mock files
	vstartData, err := os.ReadFile("../../config.vstart.json")
	if err != nil {
		t.Fatalf("failed to read config.vstart.json: %v", err)
	}
	var vsMap map[string]interface{}
	if err := json.Unmarshal(vstartData, &vsMap); err != nil {
		t.Fatalf("unmarshal config.vstart.json failed: %v", err)
	}
	vsMap["ceph_conf"] = cephConf
	vsMap["keyring_path"] = keyring
	vsMap["ingress_ids_file"] = ingressFile
	vsMap["transition_socket"] = "/tmp/transition.sock"
	vsJSON, _ := json.Marshal(vsMap)
	cfgVs, err := Load(bytes.NewReader(vsJSON))
	if err != nil {
		t.Fatalf("Load config.vstart.json failed: %v", err)
	}
	if cfgVs.TransitionLaneSize != 2 || cfgVs.TransitionLaneCapacity != 64 || cfgVs.TransitionRequeueDelayMs != 60000 {
		t.Fatalf("unexpected values in config.vstart.json: size=%d cap=%d delay=%d", cfgVs.TransitionLaneSize, cfgVs.TransitionLaneCapacity, cfgVs.TransitionRequeueDelayMs)
	}
}

// U-SR-10: scheduler_relist_interval_ms: default 0; 999 is an error; 1000 is valid; 86400000 is valid; 86400001 is an error; null is an error; config.example.json and config.vstart.json load
func TestU_SR_10(t *testing.T) {
	cephConf := writeTempFile(t, "[global]\n")
	keyring := writeTempFile(t, "[client.admin]\nkey = AQB\n")
	ingressFile := writeTempFile(t, "1\n")

	base := validMinimalJSON(cephConf, keyring, ingressFile)

	// 1. Default value when omitted is 0
	cfg, err := Load(strings.NewReader(base))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.SchedulerRelistIntervalMs != 0 {
		t.Fatalf("expected default 0, got %d", cfg.SchedulerRelistIntervalMs)
	}

	// 2. 999 is invalid
	json999 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"scheduler_relist_interval_ms": 999}`
	_, err = Load(strings.NewReader(json999))
	if err == nil || !strings.Contains(err.Error(), "scheduler_relist_interval_ms must be 0 or 1000..86400000") {
		t.Fatalf("expected 0 or 1000..86400000 error for 999, got: %v", err)
	}

	// 3. 1000 is valid
	json1000 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"scheduler_relist_interval_ms": 1000}`
	cfg1000, err := Load(strings.NewReader(json1000))
	if err != nil {
		t.Fatalf("expected valid for 1000, got: %v", err)
	}
	if cfg1000.SchedulerRelistIntervalMs != 1000 {
		t.Fatalf("expected 1000, got %d", cfg1000.SchedulerRelistIntervalMs)
	}

	// 4. 86400000 is valid
	json86400k := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"scheduler_relist_interval_ms": 86400000}`
	cfg86400k, err := Load(strings.NewReader(json86400k))
	if err != nil {
		t.Fatalf("expected valid for 86400000, got: %v", err)
	}
	if cfg86400k.SchedulerRelistIntervalMs != 86400000 {
		t.Fatalf("expected 86400000, got %d", cfg86400k.SchedulerRelistIntervalMs)
	}

	// 5. 86400001 is invalid
	json86400001 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"scheduler_relist_interval_ms": 86400001}`
	_, err = Load(strings.NewReader(json86400001))
	if err == nil || !strings.Contains(err.Error(), "scheduler_relist_interval_ms must be 0 or 1000..86400000") {
		t.Fatalf("expected 0 or 1000..86400000 error for 86400001, got: %v", err)
	}

	// 6. null is rejected
	jsonNull := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"scheduler_relist_interval_ms": null}`
	_, err = Load(strings.NewReader(jsonNull))
	if err == nil || !strings.Contains(err.Error(), "null value not allowed") {
		t.Fatalf("expected null error, got: %v", err)
	}

	// 7. config.example.json loads
	exampleData, err := os.ReadFile("../../config.example.json")
	if err != nil {
		t.Fatalf("failed to read config.example.json: %v", err)
	}
	var exMap map[string]interface{}
	if err := json.Unmarshal(exampleData, &exMap); err != nil {
		t.Fatalf("unmarshal config.example.json failed: %v", err)
	}
	exMap["ceph_conf"] = cephConf
	exMap["keyring_path"] = keyring
	exMap["ingress_ids_file"] = ingressFile
	exJSON, _ := json.Marshal(exMap)
	cfgEx, err := Load(bytes.NewReader(exJSON))
	if err != nil {
		t.Fatalf("Load config.example.json failed: %v", err)
	}
	if cfgEx.SchedulerRelistIntervalMs != 0 {
		t.Fatalf("expected 0 in config.example.json, got %d", cfgEx.SchedulerRelistIntervalMs)
	}

	// 8. config.vstart.json loads
	vstartData, err := os.ReadFile("../../config.vstart.json")
	if err != nil {
		t.Fatalf("failed to read config.vstart.json: %v", err)
	}
	var vsMap map[string]interface{}
	if err := json.Unmarshal(vstartData, &vsMap); err != nil {
		t.Fatalf("unmarshal config.vstart.json failed: %v", err)
	}
	vsMap["ceph_conf"] = cephConf
	vsMap["keyring_path"] = keyring
	vsMap["ingress_ids_file"] = ingressFile
	vsMap["transition_socket"] = "/tmp/transition.sock"
	vsJSON, _ := json.Marshal(vsMap)
	cfgVs, err := Load(bytes.NewReader(vsJSON))
	if err != nil {
		t.Fatalf("Load config.vstart.json failed: %v", err)
	}
	if cfgVs.SchedulerRelistIntervalMs != 0 {
		t.Fatalf("expected 0 in config.vstart.json, got %d", cfgVs.SchedulerRelistIntervalMs)
	}
}

// U-AB-10: 9 new keys: defaults match §5.1; lower bound-1 and upper bound+1 are errors; 0 is valid for dispatch_rate_per_sec, transitiond_breaker_failures, holdoff_max_entries, drop_log_full_per_interval; open_max < open_base is an error; holdoff_max < holdoff_base is an error; null is an error; config.example.json and config.vstart.json load
func TestU_AB_10(t *testing.T) {
	cephConf := writeTempFile(t, "[global]\n")
	keyring := writeTempFile(t, "[client.admin]\nkey = AQB\n")
	ingressFile := writeTempFile(t, "1\n")

	base := validMinimalJSON(cephConf, keyring, ingressFile)

	// 1. Defaults
	cfg, err := Load(strings.NewReader(base))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.DispatchRatePerSec != 200 {
		t.Fatalf("expected default dispatch_rate_per_sec=200, got %d", cfg.DispatchRatePerSec)
	}
	if cfg.TransitiondBreakerFailures != 5 {
		t.Fatalf("expected default transitiond_breaker_failures=5, got %d", cfg.TransitiondBreakerFailures)
	}
	if cfg.TransitiondBreakerOpenBaseMs != 1000 {
		t.Fatalf("expected default transitiond_breaker_open_base_ms=1000, got %d", cfg.TransitiondBreakerOpenBaseMs)
	}
	if cfg.TransitiondBreakerOpenMaxMs != 60000 {
		t.Fatalf("expected default transitiond_breaker_open_max_ms=60000, got %d", cfg.TransitiondBreakerOpenMaxMs)
	}
	if cfg.HoldoffBaseMs != 10000 {
		t.Fatalf("expected default holdoff_base_ms=10000, got %d", cfg.HoldoffBaseMs)
	}
	if cfg.HoldoffMaxMs != 600000 {
		t.Fatalf("expected default holdoff_max_ms=600000, got %d", cfg.HoldoffMaxMs)
	}
	if cfg.HoldoffMaxEntries != 100000 {
		t.Fatalf("expected default holdoff_max_entries=100000, got %d", cfg.HoldoffMaxEntries)
	}
	if cfg.DropLogIntervalMs != 60000 {
		t.Fatalf("expected default drop_log_interval_ms=60000, got %d", cfg.DropLogIntervalMs)
	}
	if cfg.DropLogFullPerInterval != 20 {
		t.Fatalf("expected default drop_log_full_per_interval=20, got %d", cfg.DropLogFullPerInterval)
	}

	withField := func(field string, val interface{}) string {
		vBytes, _ := json.Marshal(val)
		return strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"` + field + `": ` + string(vBytes) + `}`
	}

	// 2. Bounds testing: lower-1 and upper+1
	boundsCases := []struct {
		field      string
		lowerMinus int
		upperPlus  int
	}{
		{"dispatch_rate_per_sec", -1, 100001},
		{"transitiond_breaker_failures", -1, 1001},
		{"transitiond_breaker_open_base_ms", 99, 600001},
		{"transitiond_breaker_open_max_ms", -1, 3600001},
		{"holdoff_base_ms", 999, 3600001},
		{"holdoff_max_ms", -1, 86400001},
		{"holdoff_max_entries", -1, 10000001},
		{"drop_log_interval_ms", 999, 3600001},
		{"drop_log_full_per_interval", -1, 1000001},
	}

	for _, bc := range boundsCases {
		if bc.lowerMinus >= 0 || bc.field != "transitiond_breaker_open_max_ms" && bc.field != "holdoff_max_ms" {
			badLower := withField(bc.field, bc.lowerMinus)
			if _, err := Load(strings.NewReader(badLower)); err == nil {
				t.Fatalf("expected error for %s = %d", bc.field, bc.lowerMinus)
			}
		}
		badUpper := withField(bc.field, bc.upperPlus)
		if _, err := Load(strings.NewReader(badUpper)); err == nil {
			t.Fatalf("expected error for %s = %d", bc.field, bc.upperPlus)
		}
	}

	// 3. 0 is valid for specific 4 fields
	zeroValidFields := []string{
		"dispatch_rate_per_sec",
		"transitiond_breaker_failures",
		"holdoff_max_entries",
		"drop_log_full_per_interval",
	}
	for _, f := range zeroValidFields {
		goodZero := withField(f, 0)
		cfgZero, err := Load(strings.NewReader(goodZero))
		if err != nil {
			t.Fatalf("expected 0 to be valid for %s: %v", f, err)
		}
		switch f {
		case "dispatch_rate_per_sec":
			if cfgZero.DispatchRatePerSec != 0 {
				t.Fatalf("expected 0, got %d", cfgZero.DispatchRatePerSec)
			}
		case "transitiond_breaker_failures":
			if cfgZero.TransitiondBreakerFailures != 0 {
				t.Fatalf("expected 0, got %d", cfgZero.TransitiondBreakerFailures)
			}
		case "holdoff_max_entries":
			if cfgZero.HoldoffMaxEntries != 0 {
				t.Fatalf("expected 0, got %d", cfgZero.HoldoffMaxEntries)
			}
		case "drop_log_full_per_interval":
			if cfgZero.DropLogFullPerInterval != 0 {
				t.Fatalf("expected 0, got %d", cfgZero.DropLogFullPerInterval)
			}
		}
	}

	// 4. open_max < open_base error
	badOpenMax := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"transitiond_breaker_open_base_ms": 2000, "transitiond_breaker_open_max_ms": 1500}`
	if _, err := Load(strings.NewReader(badOpenMax)); err == nil {
		t.Fatalf("expected error for open_max < open_base")
	}

	// 5. holdoff_max < holdoff_base error
	badHoldoffMax := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"holdoff_base_ms": 20000, "holdoff_max_ms": 15000}`
	if _, err := Load(strings.NewReader(badHoldoffMax)); err == nil {
		t.Fatalf("expected error for holdoff_max < holdoff_base")
	}

	// 6. null rejected for all 9 fields
	all9Fields := []string{
		"dispatch_rate_per_sec",
		"transitiond_breaker_failures",
		"transitiond_breaker_open_base_ms",
		"transitiond_breaker_open_max_ms",
		"holdoff_base_ms",
		"holdoff_max_ms",
		"holdoff_max_entries",
		"drop_log_interval_ms",
		"drop_log_full_per_interval",
	}
	for _, f := range all9Fields {
		nullJSON := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"` + f + `": null}`
		if _, err := Load(strings.NewReader(nullJSON)); err == nil || !strings.Contains(err.Error(), "null value not allowed") {
			t.Fatalf("expected null error for %s, got: %v", f, err)
		}
	}

	// 7. config.example.json loads and has correct defaults
	exampleData, err := os.ReadFile("../../config.example.json")
	if err != nil {
		t.Fatalf("failed to read config.example.json: %v", err)
	}
	var exMap map[string]interface{}
	if err := json.Unmarshal(exampleData, &exMap); err != nil {
		t.Fatalf("unmarshal config.example.json failed: %v", err)
	}
	exMap["ceph_conf"] = cephConf
	exMap["keyring_path"] = keyring
	exMap["ingress_ids_file"] = ingressFile
	exJSON, _ := json.Marshal(exMap)
	cfgEx, err := Load(bytes.NewReader(exJSON))
	if err != nil {
		t.Fatalf("Load config.example.json failed: %v", err)
	}
	if cfgEx.DispatchRatePerSec != 200 || cfgEx.TransitiondBreakerFailures != 5 ||
		cfgEx.TransitiondBreakerOpenBaseMs != 1000 || cfgEx.TransitiondBreakerOpenMaxMs != 60000 ||
		cfgEx.HoldoffBaseMs != 10000 || cfgEx.HoldoffMaxMs != 600000 ||
		cfgEx.HoldoffMaxEntries != 100000 || cfgEx.DropLogIntervalMs != 60000 ||
		cfgEx.DropLogFullPerInterval != 20 {
		t.Fatalf("config.example.json values mismatch: %+v", cfgEx)
	}

	// 8. config.vstart.json loads
	vstartData, err := os.ReadFile("../../config.vstart.json")
	if err != nil {
		t.Fatalf("failed to read config.vstart.json: %v", err)
	}
	var vsMap map[string]interface{}
	if err := json.Unmarshal(vstartData, &vsMap); err != nil {
		t.Fatalf("unmarshal config.vstart.json failed: %v", err)
	}
	vsMap["ceph_conf"] = cephConf
	vsMap["keyring_path"] = keyring
	vsMap["ingress_ids_file"] = ingressFile
	vsMap["transition_socket"] = "/tmp/transition.sock"
	vsJSON, _ := json.Marshal(vsMap)
	cfgVs, err := Load(bytes.NewReader(vsJSON))
	if err != nil {
		t.Fatalf("Load config.vstart.json failed: %v", err)
	}
	if cfgVs.DispatchRatePerSec != 200 || cfgVs.TransitiondBreakerFailures != 5 {
		t.Fatalf("config.vstart.json values mismatch: %+v", cfgVs)
	}
}

func TestU_SS_03(t *testing.T) {
	cephConf := writeTempFile(t, "[global]\n")
	keyring := writeTempFile(t, "[client.admin]\nkey = AQB\n")
	ingressFile := writeTempFile(t, "1\n")

	base := validMinimalJSON(cephConf, keyring, ingressFile)

	// 1. Defaults
	cfg, err := Load(strings.NewReader(base))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.SchedulerScanConcurrency != 8 {
		t.Fatalf("expected default scheduler_scan_concurrency=8, got %d", cfg.SchedulerScanConcurrency)
	}
	if cfg.ScheduleReapWorkers != 4 {
		t.Fatalf("expected default schedule_reap_workers=4, got %d", cfg.ScheduleReapWorkers)
	}
	if cfg.ScheduleReapOpsPerSec != 100 {
		t.Fatalf("expected default schedule_reap_ops_per_sec=100, got %d", cfg.ScheduleReapOpsPerSec)
	}
	if cfg.ScheduleReapQueueCapacity != 262144 {
		t.Fatalf("expected default schedule_reap_queue_capacity=262144, got %d", cfg.ScheduleReapQueueCapacity)
	}
	if cfg.AgentShardCount != 1 {
		t.Fatalf("expected default agent_shard_count=1, got %d", cfg.AgentShardCount)
	}
	if cfg.AgentShardIndex != 0 {
		t.Fatalf("expected default agent_shard_index=0, got %d", cfg.AgentShardIndex)
	}

	withField := func(field string, val interface{}) string {
		vBytes, _ := json.Marshal(val)
		return strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"` + field + `": ` + string(vBytes) + `}`
	}

	// 2. Bounds testing: lower-1 and upper+1
	boundsCases := []struct {
		field      string
		lowerMinus int
		upperPlus  int
	}{
		{"scheduler_scan_concurrency", 0, 257},
		{"schedule_reap_workers", 0, 257},
		{"schedule_reap_ops_per_sec", -1, 100001},
		{"schedule_reap_queue_capacity", 0, 4194305},
		{"agent_shard_count", 0, 65537},
	}

	for _, bc := range boundsCases {
		badLower := withField(bc.field, bc.lowerMinus)
		if _, err := Load(strings.NewReader(badLower)); err == nil {
			t.Fatalf("expected error for %s = %d", bc.field, bc.lowerMinus)
		}
		badUpper := withField(bc.field, bc.upperPlus)
		if _, err := Load(strings.NewReader(badUpper)); err == nil {
			t.Fatalf("expected error for %s = %d", bc.field, bc.upperPlus)
		}
	}

	// agent_shard_index lower-1 (-1)
	badShardIdxLower := withField("agent_shard_index", -1)
	if _, err := Load(strings.NewReader(badShardIdxLower)); err == nil {
		t.Fatalf("expected error for agent_shard_index = -1")
	}

	// 3. schedule_reap_ops_per_sec = 0 is valid
	zeroReapOps := withField("schedule_reap_ops_per_sec", 0)
	cfgZero, err := Load(strings.NewReader(zeroReapOps))
	if err != nil {
		t.Fatalf("expected schedule_reap_ops_per_sec=0 to be valid: %v", err)
	}
	if cfgZero.ScheduleReapOpsPerSec != 0 {
		t.Fatalf("expected 0, got %d", cfgZero.ScheduleReapOpsPerSec)
	}

	// 4. agent_shard_index = agent_shard_count fails with exact message §5.1: "agent_shard_index must be 0..agent_shard_count-1"
	// With default count=1, index=1
	badShardIdx := withField("agent_shard_index", 1)
	_, err = Load(strings.NewReader(badShardIdx))
	if err == nil {
		t.Fatalf("expected error for agent_shard_index = agent_shard_count")
	}
	expectedMsg := "agent_shard_index must be 0..agent_shard_count-1"
	if !strings.Contains(err.Error(), expectedMsg) {
		t.Fatalf("expected error message to contain %q, got: %v", expectedMsg, err)
	}

	// Also with count=4, index=4
	badShardIdx4 := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"agent_shard_count": 4, "agent_shard_index": 4}`
	_, err = Load(strings.NewReader(badShardIdx4))
	if err == nil {
		t.Fatalf("expected error for agent_shard_index = agent_shard_count with count=4")
	}
	if !strings.Contains(err.Error(), expectedMsg) {
		t.Fatalf("expected error message to contain %q, got: %v", expectedMsg, err)
	}

	// 5. null rejected for all 6 fields
	all6Fields := []string{
		"scheduler_scan_concurrency",
		"schedule_reap_workers",
		"schedule_reap_ops_per_sec",
		"schedule_reap_queue_capacity",
		"agent_shard_count",
		"agent_shard_index",
	}
	for _, f := range all6Fields {
		nullJSON := strings.TrimSuffix(strings.TrimSpace(base), "}") + `,"` + f + `": null}`
		if _, err := Load(strings.NewReader(nullJSON)); err == nil || !strings.Contains(err.Error(), "null value not allowed") {
			t.Fatalf("expected null error for %s, got: %v", f, err)
		}
	}

	// 6. config.example.json loads and has correct defaults for 6 new keys
	exampleData, err := os.ReadFile("../../config.example.json")
	if err != nil {
		t.Fatalf("failed to read config.example.json: %v", err)
	}
	var exMap map[string]interface{}
	if err := json.Unmarshal(exampleData, &exMap); err != nil {
		t.Fatalf("unmarshal config.example.json failed: %v", err)
	}
	exMap["ceph_conf"] = cephConf
	exMap["keyring_path"] = keyring
	exMap["ingress_ids_file"] = ingressFile
	exJSON, _ := json.Marshal(exMap)
	cfgEx, err := Load(bytes.NewReader(exJSON))
	if err != nil {
		t.Fatalf("Load config.example.json failed: %v", err)
	}
	if cfgEx.SchedulerScanConcurrency != 8 || cfgEx.ScheduleReapWorkers != 4 ||
		cfgEx.ScheduleReapOpsPerSec != 100 || cfgEx.ScheduleReapQueueCapacity != 262144 ||
		cfgEx.AgentShardCount != 1 || cfgEx.AgentShardIndex != 0 {
		t.Fatalf("config.example.json new keys mismatch: %+v", cfgEx)
	}

	// 7. config.vstart.json loads
	vstartData, err := os.ReadFile("../../config.vstart.json")
	if err != nil {
		t.Fatalf("failed to read config.vstart.json: %v", err)
	}
	var vsMap map[string]interface{}
	if err := json.Unmarshal(vstartData, &vsMap); err != nil {
		t.Fatalf("unmarshal config.vstart.json failed: %v", err)
	}
	vsMap["ceph_conf"] = cephConf
	vsMap["keyring_path"] = keyring
	vsMap["ingress_ids_file"] = ingressFile
	vsMap["transition_socket"] = "/tmp/transition.sock"
	vsJSON, _ := json.Marshal(vsMap)
	cfgVs, err := Load(bytes.NewReader(vsJSON))
	if err != nil {
		t.Fatalf("Load config.vstart.json failed: %v", err)
	}
	if cfgVs.SchedulerScanConcurrency != 8 || cfgVs.ScheduleReapWorkers != 4 {
		t.Fatalf("config.vstart.json new keys mismatch: %+v", cfgVs)
	}
}
