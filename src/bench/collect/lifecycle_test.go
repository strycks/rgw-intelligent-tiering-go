package collect

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/runner"
)

// U-L-09: collect when system=lifecycle:
// no docker command executed; containers_check.json is []; all 5 post/ files exist;
// if one radosgw-admin command fails, recorded in collect_errors.json, other 4 files written.
func TestUL09_CollectLifecycle(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	runDir := filepath.Join(tmpDir, "run_lc")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}

	rec := phases.NewRecorder(runDir)
	if err := rec.StartPhase("put"); err != nil {
		t.Fatal(err)
	}
	if err := rec.EndPhase("put", "ok"); err != nil {
		t.Fatal(err)
	}

	// Fake ceph script
	cephScript := filepath.Join(tmpDir, "ceph_mock.sh")
	scriptContent := `#!/bin/sh
cmd="$*"
if echo "$cmd" | grep -q "docker"; then
  echo "docker called unexpectedly" >&2
  exit 99
fi
if echo "$cmd" | grep -q "lc list"; then
  echo "simulated lc list failure" >&2
  exit 1
fi
if echo "$cmd" | grep -q "lc get"; then
  echo '{"rule":"rule1"}'
  exit 0
fi
if echo "$cmd" | grep -q "bucket stats"; then
  echo '{"usage":{"rgw.main":{"size":1024}}}'
  exit 0
fi
if echo "$cmd" | grep -q "ceph -s"; then
  echo '{"health":{"status":"HEALTH_OK"}}'
  exit 0
fi
if echo "$cmd" | grep -q "ceph health"; then
  echo '{"status":"HEALTH_OK"}'
  exit 0
fi
echo "{}"
exit 0
`
	if err := os.WriteFile(cephScript, []byte(scriptContent), 0o755); err != nil {
		t.Fatal(err)
	}

	dockerScript := filepath.Join(tmpDir, "docker_mock.sh")
	if err := os.WriteFile(dockerScript, []byte("#!/bin/sh\necho docker called >&2\nexit 99\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		System:        "lifecycle",
		EvidenceRoot:  tmpDir,
		Bucket:        "test-bucket",
		S3Endpoints:   []string{"http://127.0.0.1:8000"},
		CephCmd:       []string{cephScript},
		DockerCmd:     []string{dockerScript},
		PrometheusURL: "", // disabled
		Hosts: []config.HostConfig{
			{Name: "host1", Address: "127.0.0.1", Components: []string{}},
		},
	}

	r := runner.NewRunner(runDir)
	err := RunCollect(ctx, cfg, runDir, r)
	if err == nil {
		t.Fatalf("expected collect error due to lc list failure, got nil")
	}

	// 1. Verify containers_check.json is []
	ccData, err := os.ReadFile(filepath.Join(runDir, "post", "containers_check.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(ccData)) != "[]" {
		t.Errorf("expected containers_check.json to be [], got %s", string(ccData))
	}

	// 2. Verify logs/ is empty
	logEntries, err := os.ReadDir(filepath.Join(runDir, "logs"))
	if err != nil {
		t.Fatal(err)
	}
	if len(logEntries) != 0 {
		t.Errorf("expected logs/ to be empty, found %d entries", len(logEntries))
	}

	// 3. Verify collect_errors.json has rgw_lc_list error
	ceData, err := os.ReadFile(filepath.Join(runDir, "post", "collect_errors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ceList []CollectError
	if err := json.Unmarshal(ceData, &ceList); err != nil {
		t.Fatal(err)
	}
	foundLCErr := false
	for _, ce := range ceList {
		if ce.Step == "rgw_lc_list" {
			foundLCErr = true
			break
		}
	}
	if !foundLCErr {
		t.Errorf("expected rgw_lc_list error in collect_errors.json, got: %s", string(ceData))
	}

	// 4. Verify the other 4 post files exist
	expectedFiles := []string{
		"rgw_lc_get.json",
		"bucket_stats.json",
		"ceph_status.json",
		"ceph_health.json",
	}
	for _, f := range expectedFiles {
		p := filepath.Join(runDir, "post", f)
		if _, err := os.Stat(p); err != nil {
			t.Errorf("expected %s to exist, err: %v", f, err)
		}
	}
}

// U-L-10: collect when system=agent but no host has containers -> containers_check.json is [], not null.
func TestUL10_CollectAgentNoContainers(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	runDir := filepath.Join(tmpDir, "run_agent_empty")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}

	rec := phases.NewRecorder(runDir)
	if err := rec.StartPhase("put"); err != nil {
		t.Fatal(err)
	}
	if err := rec.EndPhase("put", "ok"); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		System:        "agent",
		EvidenceRoot:  tmpDir,
		Bucket:        "test-bucket",
		S3Endpoints:   []string{"http://127.0.0.1:8000"},
		PrometheusURL: "",
		Hosts: []config.HostConfig{
			{Name: "host1", Address: "127.0.0.1", Components: []string{}},
		},
	}

	r := runner.NewRunner(runDir)
	if err := RunCollect(ctx, cfg, runDir, r); err != nil {
		t.Fatalf("unexpected collect error: %v", err)
	}

	ccData, err := os.ReadFile(filepath.Join(runDir, "post", "containers_check.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(ccData)) != "[]" {
		t.Errorf("expected containers_check.json to be [], got %s", string(ccData))
	}
}
