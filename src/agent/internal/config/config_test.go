// Purpose: Unit tests for agent config parsing, validation, and ingress IDs file parsing.
// Spec reference: PLAN_v1.md §21.1 (U-CFG-01, U-IDS-01).
// Key Invariant: Rejects unknown fields, invalid values, and invalid IDs with proper errors.
// Boundary: Unit tests only; uses temp files.

package config

import (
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
