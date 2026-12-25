// SPDX-License-Identifier: LGPL-2.1-or-later

package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validConfigJSON = `{
  "system": "agent",
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080", "http://rgw-2:8080", "http://rgw-3:8080"],
  "s3_region": "default",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 100000,
  "put_concurrent": 64,
  "put_tail_duration": "1s",
  "get_duration": "5m",
  "get_concurrent": 64,
  "list_interval_s": 300,
  "settle_timeout_s": 21600,
  "stall_window_s": 180,
  "resettle_timeout_s": 900,
  "max_container_age_s": 3600,
  "ceph_cmd": ["cephadm", "shell", "--"],
  "docker_cmd": ["docker"],
  "ssh": {"user": "root", "options": ["-o", "BatchMode=yes"]},
  "hosts": [
    {"name": "rgw-1", "address": "rgw-1", "components": ["ingress"]},
    {"name": "rgw-2", "address": "rgw-2", "components": ["ingress"]},
    {"name": "rgw-3", "address": "rgw-3", "components": ["ingress"]},
    {"name": "agent-1", "address": "rgw-1", "components": ["agent", "transitiond"]}
  ],
  "agent_config_in_container": "/etc/rgw-tiering/agent.json",
  "prometheus_url": "http://prom-host:9095",
  "prometheus_step_s": 15,
  "grafana_url": "http://grafana-host:3000",
  "provenance_file": "/root/rgw-tiering/provenance.json"
}`

// U-01: Valid config (new fields) parses every field correctly
func TestU01_ValidConfig(t *testing.T) {
	cfg, err := ParseConfig([]byte(validConfigJSON))
	if err != nil {
		t.Fatalf("unexpected error parsing valid config: %v", err)
	}

	if cfg.EvidenceRoot != "/var/tmp/rgw-tiering-bench" {
		t.Errorf("expected evidence_root '/var/tmp/rgw-tiering-bench', got %q", cfg.EvidenceRoot)
	}
	if len(cfg.S3Endpoints) != 3 || cfg.S3Endpoints[0] != "http://rgw-1:8080" {
		t.Errorf("unexpected s3_endpoints: %v", cfg.S3Endpoints)
	}
	if cfg.Bucket != "bench-it" {
		t.Errorf("unexpected bucket: %s", cfg.Bucket)
	}
	if cfg.TargetStorageClass != "GLACIER" {
		t.Errorf("unexpected target_storage_class: %s", cfg.TargetStorageClass)
	}
	if len(cfg.StorageClasses) != 3 {
		t.Errorf("unexpected storage_classes count: %d", len(cfg.StorageClasses))
	}
	if cfg.ObjectCount != 100000 {
		t.Errorf("unexpected object_count: %d", cfg.ObjectCount)
	}
	if cfg.PutTailDurationVal() != time.Second {
		t.Errorf("unexpected put_tail_duration: %v", cfg.PutTailDurationVal())
	}
	if cfg.GetDurationVal() != 5*time.Minute {
		t.Errorf("unexpected get_duration: %v", cfg.GetDurationVal())
	}
	if cfg.ListIntervalS != 300 {
		t.Errorf("unexpected list_interval_s: %d", cfg.ListIntervalS)
	}
	if cfg.SettleTimeoutS != 21600 {
		t.Errorf("unexpected settle_timeout_s: %d", cfg.SettleTimeoutS)
	}
	if cfg.StallWindowS != 180 {
		t.Errorf("unexpected stall_window_s: %d", cfg.StallWindowS)
	}
	if cfg.ResettleTimeoutS != 900 {
		t.Errorf("unexpected resettle_timeout_s: %d", cfg.ResettleTimeoutS)
	}
	if cfg.AgentHost() == nil || cfg.AgentHost().Name != "agent-1" {
		t.Errorf("expected agent host 'agent-1', got %v", cfg.AgentHost())
	}
	if cfg.TransitiondHost() == nil || cfg.TransitiondHost().Name != "agent-1" {
		t.Errorf("expected transitiond host 'agent-1', got %v", cfg.TransitiondHost())
	}
	if len(cfg.IngressHosts()) != 3 {
		t.Errorf("expected 3 ingress hosts, got %d", len(cfg.IngressHosts()))
	}
}

// U-02: Unknown field, null, trailing token, bad duration, endpoint without a scheme, 0 or 2 agent hosts, has a removed field (quiet_window_s), missing stall_window_s → error exit 2
func TestU02_InvalidConfigs(t *testing.T) {
	cases := []struct {
		name        string
		modifyJSON  func(string) string
		errContains string
	}{
		{
			name: "unknown field",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"evidence_root"`, `"unknown_field": "val", "evidence_root"`, 1)
			},
			errContains: "unknown field",
		},
		{
			name: "null value top level field",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"/var/tmp/rgw-tiering-bench"`, `null`, 1)
			},
			errContains: "null value",
		},
		{
			name: "null value in nested object",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"user": "root"`, `"user": null`, 1)
			},
			errContains: "null value",
		},
		{
			name: "trailing token",
			modifyJSON: func(orig string) string {
				return orig + "\n12345"
			},
			errContains: "trailing tokens",
		},
		{
			name: "invalid duration syntax",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"put_tail_duration": "1s"`, `"put_tail_duration": "invalid_dur"`, 1)
			},
			errContains: "invalid duration",
		},
		{
			name: "endpoint missing scheme",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"http://rgw-1:8080"`, `"rgw-1:8080"`, 1)
			},
			errContains: "must have http:// or https:// scheme",
		},
		{
			name: "0 host agent",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `["agent", "transitiond"]`, `["transitiond"]`, 1)
			},
			errContains: "at least 1 host must have 'agent' component",
		},
		{
			name: "2 host agent",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `{"name": "rgw-2", "address": "rgw-2", "components": ["ingress"]}`, `{"name": "rgw-2", "address": "rgw-2", "components": ["ingress", "agent"]}`, 1)
			},
			errContains: "hosts[1] must have both 'agent' and 'transitiond' or neither (agent and transitiond run 1:1)",
		},
		{
			name: "has deleted field quiet_window_s",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"stall_window_s": 180,`, `"quiet_window_s": 900, "stall_window_s": 180,`, 1)
			},
			errContains: "unknown field",
		},
		{
			name: "missing stall_window_s",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"stall_window_s": 180,`, ``, 1)
			},
			errContains: "stall_window_s",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jsonStr := tc.modifyJSON(validConfigJSON)
			cfg, err := ParseConfig([]byte(jsonStr))
			if err == nil {
				t.Fatalf("expected error for case %q, got nil cfg: %+v", tc.name, cfg)
			}

			// Must be ConfigError with ExitCode() == ExitUsage (2)
			var cfgErr *ConfigError
			if !errors.As(err, &cfgErr) {
				t.Errorf("expected error to be *ConfigError, got %T: %v", err, err)
			} else if cfgErr.ExitCode() != ExitUsage {
				t.Errorf("expected exit code %d, got %d", ExitUsage, cfgErr.ExitCode())
			}

			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.errContains)) {
				t.Errorf("expected error containing %q, got: %v", tc.errContains, err)
			}
		})
	}
}

// U-L-01: Valid agent config with system; config missing system; system = "lc"
func TestUL01_SystemSelection(t *testing.T) {
	// 1. Valid agent config with system
	cfg, err := ParseConfig([]byte(validConfigJSON))
	if err != nil {
		t.Fatalf("unexpected error parsing valid agent config: %v", err)
	}
	if cfg.System != "agent" {
		t.Errorf("expected system 'agent', got %q", cfg.System)
	}

	// 2. Config missing system
	jsonNoSystem := strings.Replace(validConfigJSON, `"system": "agent",`, ``, 1)
	_, err = ParseConfig([]byte(jsonNoSystem))
	if err == nil {
		t.Fatalf("expected error for missing system, got nil")
	}
	var cfgErr *ConfigError
	if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != ExitUsage {
		t.Errorf("expected ConfigError with exit 2, got %v", err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "system") {
		t.Errorf("expected error message to contain 'system', got: %v", err)
	}

	// 3. system = "lc"
	jsonInvalidSystem := strings.Replace(validConfigJSON, `"system": "agent",`, `"system": "lc",`, 1)
	_, err = ParseConfig([]byte(jsonInvalidSystem))
	if err == nil {
		t.Fatalf("expected error for system 'lc', got nil")
	}
	if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != ExitUsage {
		t.Errorf("expected ConfigError with exit 2, got %v", err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "system") {
		t.Errorf("expected error message to contain 'system', got: %v", err)
	}
}

// U-L-02: lifecycle: valid; host has components; missing lifecycle_config_file; rgw_daemons empty/duplicate; agent_config_in_container not empty; target is not the last element
func TestUL02_LifecycleConfigValidation(t *testing.T) {
	tmpDir := t.TempDir()
	validLifecycleFile := filepath.Join(tmpDir, "lifecycle.json")
	validLCContent := `{
  "Rules": [
    {
      "ID": "rule-1",
      "Status": "Enabled",
      "Filter": {"Prefix": ""},
      "Transitions": [
        {"Days": 1, "StorageClass": "COLD"},
        {"Days": 3, "StorageClass": "GLACIER"}
      ]
    }
  ]
}`
	if err := os.WriteFile(validLifecycleFile, []byte(validLCContent), 0o644); err != nil {
		t.Fatal(err)
	}

	makeLifecycleJSON := func() string {
		return fmt.Sprintf(`{
  "system": "lifecycle",
  "lifecycle_config_file": %q,
  "rgw_daemons": ["client.rgw.daemon1"],
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080"],
  "s3_region": "default",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 10000,
  "put_concurrent": 64,
  "put_tail_duration": "1s",
  "get_duration": "5m",
  "get_concurrent": 64,
  "list_interval_s": 10,
  "settle_timeout_s": 3600,
  "stall_window_s": 180,
  "resettle_timeout_s": 900,
  "max_container_age_s": 3600,
  "ceph_cmd": ["cephadm", "shell", "--"],
  "docker_cmd": ["docker"],
  "ssh": {"user": "root", "options": ["-o", "BatchMode=yes"]},
  "hosts": [
    {"name": "rgw-1", "address": "rgw-1", "components": []}
  ],
  "prometheus_url": "http://prom-host:9095",
  "prometheus_step_s": 15,
  "grafana_url": "http://grafana-host:3000",
  "provenance_file": "/root/rgw-tiering/provenance.json"
}`, validLifecycleFile)
	}

	// 1. Valid lifecycle config parses successfully
	validJSON := makeLifecycleJSON()
	cfg, err := ParseConfig([]byte(validJSON))
	if err != nil {
		t.Fatalf("unexpected error parsing valid lifecycle config: %v", err)
	}
	if cfg.System != "lifecycle" {
		t.Errorf("expected system 'lifecycle', got %q", cfg.System)
	}
	if cfg.Lifecycle == nil || len(cfg.Lifecycle.Transitions) != 2 {
		t.Fatalf("expected 2 lifecycle transitions, got %v", cfg.Lifecycle)
	}

	// Invalid cases
	cases := []struct {
		name        string
		modifyJSON  func(string) string
		errContains string
	}{
		{
			name: "host has component",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"components": []`, `"components": ["ingress"]`, 1)
			},
			errContains: "components",
		},
		{
			name: "missing lifecycle_config_file",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, fmt.Sprintf(`"lifecycle_config_file": %q,`, validLifecycleFile), ``, 1)
			},
			errContains: "lifecycle_config_file",
		},
		{
			name: "rgw_daemons empty",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"rgw_daemons": ["client.rgw.daemon1"]`, `"rgw_daemons": []`, 1)
			},
			errContains: "rgw_daemons",
		},
		{
			name: "rgw_daemons duplicate",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"rgw_daemons": ["client.rgw.daemon1"]`, `"rgw_daemons": ["client.rgw.daemon1", "client.rgw.daemon1"]`, 1)
			},
			errContains: "duplicate",
		},
		{
			name: "agent_config_in_container not empty",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"hosts":`, `"agent_config_in_container": "/etc/agent.json", "hosts":`, 1)
			},
			errContains: "agent_config_in_container",
		},
		{
			name: "target_storage_class not last element",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"target_storage_class": "GLACIER"`, `"target_storage_class": "COLD"`, 1)
			},
			errContains: "target_storage_class",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jsonStr := tc.modifyJSON(validJSON)
			_, err := ParseConfig([]byte(jsonStr))
			if err == nil {
				t.Fatalf("expected error for case %q, got nil", tc.name)
			}
			var cfgErr *ConfigError
			if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != ExitUsage {
				t.Errorf("expected ConfigError with exit 2, got %v", err)
			}
			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.errContains)) {
				t.Errorf("expected error containing %q, got: %v", tc.errContains, err)
			}
		})
	}
}

// U-L-03: agent with lifecycle_config_file or non-empty rgw_daemons -> exit 2
func TestUL03_AgentRejectsLifecycleFields(t *testing.T) {
	// 1. Agent with lifecycle_config_file
	jsonWithLCFile := strings.Replace(validConfigJSON, `"system": "agent",`, `"system": "agent", "lifecycle_config_file": "/tmp/lc.json",`, 1)
	_, err := ParseConfig([]byte(jsonWithLCFile))
	if err == nil {
		t.Fatalf("expected error when agent has lifecycle_config_file, got nil")
	}
	var cfgErr *ConfigError
	if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != ExitUsage {
		t.Errorf("expected ConfigError with exit 2, got %v", err)
	}

	// 2. Agent with rgw_daemons non-empty
	jsonWithDaemons := strings.Replace(validConfigJSON, `"system": "agent",`, `"system": "agent", "rgw_daemons": ["client.rgw.1"],`, 1)
	_, err = ParseConfig([]byte(jsonWithDaemons))
	if err == nil {
		t.Fatalf("expected error when agent has rgw_daemons non-empty, got nil")
	}
	if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != ExitUsage {
		t.Errorf("expected ConfigError with exit 2, got %v", err)
	}
}

// U-L-04: File lifecycle: valid; 2 rule; Status Disabled; prefix other than ""; Days not strictly increasing; class outside storage_classes; first class; last class ≠ target; has Expiration; unknown field; null -> valid for the exact normalized form; each remaining case exits 2
func TestUL04_LifecycleFileValidation(t *testing.T) {
	storageClasses := []string{"STANDARD", "COLD", "GLACIER"}
	targetClass := "GLACIER"

	validLCJSON := `{
  "Rules": [
    {
      "ID": "rule-valid",
      "Status": "Enabled",
      "Filter": {"Prefix": ""},
      "Transitions": [
        {"Days": 1, "StorageClass": "COLD"},
        {"Days": 3, "StorageClass": "GLACIER"}
      ]
    }
  ]
}`

	// 1. Valid lifecycle configuration produces normalized struct
	norm, err := ParseLifecycleConfig([]byte(validLCJSON), storageClasses, targetClass)
	if err != nil {
		t.Fatalf("unexpected error parsing valid lifecycle JSON: %v", err)
	}
	if norm.ID != "rule-valid" || norm.Status != "Enabled" || norm.Prefix != "" {
		t.Errorf("unexpected normalized header: %+v", norm)
	}
	if len(norm.Transitions) != 2 ||
		norm.Transitions[0].Days != 1 || norm.Transitions[0].StorageClass != "COLD" ||
		norm.Transitions[1].Days != 3 || norm.Transitions[1].StorageClass != "GLACIER" {
		t.Errorf("unexpected normalized transitions: %+v", norm.Transitions)
	}

	// 2. Invalid cases
	cases := []struct {
		name        string
		modifyJSON  func(string) string
		errContains string
	}{
		{
			name: "2 rules",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"Rules": [`, `"Rules": [ {"ID":"r0","Status":"Enabled","Filter":{"Prefix":""},"Transitions":[{"Days":1,"StorageClass":"GLACIER"}]},`, 1)
			},
			errContains: "1 rule",
		},
		{
			name: "status disabled",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"Status": "Enabled"`, `"Status": "Disabled"`, 1)
			},
			errContains: "status",
		},
		{
			name: "prefix not empty",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `{"Prefix": ""}`, `{"Prefix": "logs/"}`, 1)
			},
			errContains: "prefix",
		},
		{
			name: "days not strictly increasing",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `{"Days": 3, "StorageClass": "GLACIER"}`, `{"Days": 1, "StorageClass": "GLACIER"}`, 1)
			},
			errContains: "increase",
		},
		{
			name: "class outside storage_classes",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"StorageClass": "COLD"`, `"StorageClass": "DEEP_ARCHIVE"`, 1)
			},
			errContains: "storage_classes",
		},
		{
			name: "class is first element (STANDARD)",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"StorageClass": "COLD"`, `"StorageClass": "STANDARD"`, 1)
			},
			errContains: "first storage class",
		},
		{
			name: "last class not target (target is GLACIER)",
			modifyJSON: func(orig string) string {
				return `{
  "Rules": [
    {
      "ID": "rule-valid",
      "Status": "Enabled",
      "Filter": {"Prefix": ""},
      "Transitions": [
        {"Days": 1, "StorageClass": "COLD"}
      ]
    }
  ]
}`
			},
			errContains: "target_storage_class",
		},
		{
			name: "has Expiration",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"Transitions":`, `"Expiration": {"Days": 30}, "Transitions":`, 1)
			},
			errContains: "unknown field",
		},
		{
			name: "unknown field",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `"ID": "rule-valid"`, `"ID": "rule-valid", "ExtraField": 123`, 1)
			},
			errContains: "unknown field",
		},
		{
			name: "null value",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `{"Prefix": ""}`, `null`, 1)
			},
			errContains: "null value",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jsonStr := tc.modifyJSON(validLCJSON)
			_, err := ParseLifecycleConfig([]byte(jsonStr), storageClasses, targetClass)
			if err == nil {
				t.Fatalf("expected error for case %q, got nil", tc.name)
			}
			var cfgErr *ConfigError
			if !errors.As(err, &cfgErr) || cfgErr.ExitCode() != ExitUsage {
				t.Errorf("expected ConfigError with exit 2, got %v", err)
			}
			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.errContains)) {
				t.Errorf("expected error containing %q, got: %v", tc.errContains, err)
			}
		})
	}
}

// B-SS-01: 2 hosts with ["agent","transitiond"] + 1 ingress host -> valid, AgentHosts() returns 2 hosts in order;
// host with only agent -> error §10.1; host with only transitiond -> error; 0 agents -> at least 1 host error.
func TestSS_B01_MultiAgentHosts(t *testing.T) {
	multiAgentJSON := `{
  "system": "agent",
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080"],
  "s3_region": "default",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 100,
  "put_concurrent": 10,
  "put_tail_duration": "1s",
  "get_duration": "1s",
  "get_concurrent": 10,
  "list_interval_s": 10,
  "settle_timeout_s": 10,
  "stall_window_s": 10,
  "resettle_timeout_s": 10,
  "max_container_age_s": 10,
  "ceph_cmd": ["cephadm", "shell", "--"],
  "docker_cmd": ["docker"],
  "ssh": {"user": "root", "options": []},
  "hosts": [
    {"name": "agent-1", "address": "host-1", "components": ["agent", "transitiond"]},
    {"name": "agent-2", "address": "host-2", "components": ["agent", "transitiond"]},
    {"name": "ingress-1", "address": "host-3", "components": ["ingress"]}
  ],
  "agent_config_in_container": "/etc/rgw-tiering/agent.json",
  "prometheus_step_s": 15,
  "provenance_file": "/root/provenance.json"
}`

	t.Run("valid 2 agents", func(t *testing.T) {
		cfg, err := ParseConfig([]byte(multiAgentJSON))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		agHosts := cfg.AgentHosts()
		if len(agHosts) != 2 {
			t.Fatalf("expected 2 agent hosts, got %d", len(agHosts))
		}
		if agHosts[0].Name != "agent-1" || agHosts[1].Name != "agent-2" {
			t.Errorf("unexpected agent hosts order: %s, %s", agHosts[0].Name, agHosts[1].Name)
		}
	})

	t.Run("host with only agent", func(t *testing.T) {
		badJSON := strings.Replace(multiAgentJSON, `["agent", "transitiond"]`, `["agent"]`, 1)
		_, err := ParseConfig([]byte(badJSON))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "hosts[0] must have both 'agent' and 'transitiond' or neither (agent and transitiond run 1:1)"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got %q", expectedErr, err.Error())
		}
	})

	t.Run("host with only transitiond", func(t *testing.T) {
		badJSON := strings.Replace(multiAgentJSON, `["agent", "transitiond"]`, `["transitiond"]`, 1)
		_, err := ParseConfig([]byte(badJSON))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "hosts[0] must have both 'agent' and 'transitiond' or neither (agent and transitiond run 1:1)"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got %q", expectedErr, err.Error())
		}
	})

	t.Run("0 agent", func(t *testing.T) {
		noAgentJSON := `{
  "system": "agent",
  "evidence_root": "/var/tmp/rgw-tiering-bench",
  "s3_endpoints": ["http://rgw-1:8080"],
  "s3_region": "default",
  "bucket": "bench-it",
  "target_storage_class": "GLACIER",
  "storage_classes": ["STANDARD", "COLD", "GLACIER"],
  "warp_cmd": ["warp"],
  "warp_version": "v1.6.1",
  "object_size": "4KiB",
  "object_count": 100,
  "put_concurrent": 10,
  "put_tail_duration": "1s",
  "get_duration": "1s",
  "get_concurrent": 10,
  "list_interval_s": 10,
  "settle_timeout_s": 10,
  "stall_window_s": 10,
  "resettle_timeout_s": 10,
  "max_container_age_s": 10,
  "ceph_cmd": ["cephadm", "shell", "--"],
  "docker_cmd": ["docker"],
  "ssh": {"user": "root", "options": []},
  "hosts": [
    {"name": "ingress-1", "address": "host-3", "components": ["ingress"]}
  ],
  "agent_config_in_container": "/etc/rgw-tiering/agent.json",
  "prometheus_step_s": 15,
  "provenance_file": "/root/provenance.json"
}`
		_, err := ParseConfig([]byte(noAgentJSON))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		expectedErr := "at least 1 host must have 'agent' component, found 0"
		if !strings.Contains(err.Error(), expectedErr) {
			t.Errorf("expected error %q, got %q", expectedErr, err.Error())
		}
	})
}
