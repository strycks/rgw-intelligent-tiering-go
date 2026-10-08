package config

import (
	"errors"
	"strings"
	"testing"
	"time"
)

const validConfigJSON = `{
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
			errContains: "exactly 1 host must have 'agent' component",
		},
		{
			name: "2 host agent",
			modifyJSON: func(orig string) string {
				return strings.Replace(orig, `{"name": "rgw-2", "address": "rgw-2", "components": ["ingress"]}`, `{"name": "rgw-2", "address": "rgw-2", "components": ["ingress", "agent"]}`, 1)
			},
			errContains: "exactly 1 host must have 'agent' component",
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
