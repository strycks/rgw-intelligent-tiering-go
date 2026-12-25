// SPDX-License-Identifier: LGPL-2.1-or-later

package container

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// U-22: container | build-images.sh, build-sender.sh, build-on-vm.sh through bash -n;
// shellcheck if installed, not installed → t.Skip with a reason (the table records NOT_RUN, not PASS).
func TestU22_ContainerScriptsSyntax(t *testing.T) {
	scripts := []string{
		"build-sender.sh",
		"build-images.sh",
		"build-on-vm.sh",
	}

	for _, s := range scripts {
		scriptPath := filepath.Join(".", s)
		cmdBash := exec.Command("bash", "-n", scriptPath)
		if out, err := cmdBash.CombinedOutput(); err != nil {
			t.Fatalf("bash -n failed on %s: %v\nOutput:\n%s", s, err, string(out))
		}
	}

	shellcheckPath, err := exec.LookPath("shellcheck")
	if err != nil || shellcheckPath == "" {
		t.Skip("shellcheck not found in PATH")
	}

	for _, s := range scripts {
		scriptPath := filepath.Join(".", s)
		cmdSC := exec.Command(shellcheckPath, "-s", "bash", "-e", "SC1090,SC1091", scriptPath)
		if out, err := cmdSC.CombinedOutput(); err != nil {
			t.Errorf("shellcheck failed on %s: %v\nOutput:\n%s", s, err, string(out))
		}
	}
}

// U-23: container | replace_trusted_config.py (skip without python3):
// one assignment per key → replaced correctly; key appears twice in the block → exit 1;
// value contains " → exit 2; assignments outside the block are untouched.
func TestU23_ReplaceTrustedConfig(t *testing.T) {
	pyPath, err := exec.LookPath("python3")
	if err != nil || pyPath == "" {
		t.Skip("python3 not found in PATH")
	}

	scriptPath, err := filepath.Abs("replace_trusted_config.py")
	if err != nil {
		t.Fatal(err)
	}

	// 1. One assignment per key → replaced correctly; assignments outside the block are untouched
	t.Run("single_assignment_success", func(t *testing.T) {
		tmpDir := t.TempDir()
		luaFile := filepath.Join(tmpDir, "postrequest.lua")
		luaContent := `-- outside before
socket_path = "/outside/path"

-- BEGIN TRUSTED CONFIG
local native_module_path = "/old/module.so"
local socket_path = "/old/socket.sock"
-- END TRUSTED CONFIG

-- outside after
native_module_path = "/outside/module.so"
`
		if err := os.WriteFile(luaFile, []byte(luaContent), 0o644); err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(pyPath, scriptPath, luaFile, "/new/module.so", "/new/socket.sock")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected exit 0, got err: %v, out: %s", err, string(out))
		}

		resultBytes, err := os.ReadFile(luaFile)
		if err != nil {
			t.Fatal(err)
		}
		result := string(resultBytes)

		// Inside block updated
		if !strings.Contains(result, `native_module_path = "/new/module.so"`) {
			t.Errorf("expected inside native_module_path updated, got:\n%s", result)
		}
		if !strings.Contains(result, `socket_path = "/new/socket.sock"`) {
			t.Errorf("expected inside socket_path updated, got:\n%s", result)
		}

		// Outside block untouched
		if !strings.Contains(result, `socket_path = "/outside/path"`) {
			t.Errorf("expected outside socket_path untouched, got:\n%s", result)
		}
		if !strings.Contains(result, `native_module_path = "/outside/module.so"`) {
			t.Errorf("expected outside native_module_path untouched, got:\n%s", result)
		}
	})

	// 2. Key appears twice in the block → exit 1
	t.Run("duplicate_key_exit_1", func(t *testing.T) {
		tmpDir := t.TempDir()
		luaFile := filepath.Join(tmpDir, "duplicate.lua")
		luaContent := `-- BEGIN TRUSTED CONFIG
native_module_path = "/old/module.so"
native_module_path = "/duplicate/module.so"
socket_path = "/old/socket.sock"
-- END TRUSTED CONFIG
`
		if err := os.WriteFile(luaFile, []byte(luaContent), 0o644); err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(pyPath, scriptPath, luaFile, "/new/module.so", "/new/socket.sock")
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected duplicate key to fail with exit 1, got success")
		}
		if exitErr, ok := err.(*exec.ExitError); ok {
			if exitErr.ExitCode() != 1 {
				t.Errorf("expected exit code 1 for duplicate key, got %d (output: %s)", exitErr.ExitCode(), string(out))
			}
		}
	})

	// 3. Value contains " → exit 2
	t.Run("quote_in_value_exit_2", func(t *testing.T) {
		tmpDir := t.TempDir()
		luaFile := filepath.Join(tmpDir, "quote.lua")
		luaContent := `-- BEGIN TRUSTED CONFIG
native_module_path = "/old/module.so"
socket_path = "/old/socket.sock"
-- END TRUSTED CONFIG
`
		if err := os.WriteFile(luaFile, []byte(luaContent), 0o644); err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(pyPath, scriptPath, luaFile, `bad"path`, "/new/socket.sock")
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected quote in value to fail with exit 2, got success")
		}
		if exitErr, ok := err.(*exec.ExitError); ok {
			if exitErr.ExitCode() != 2 {
				t.Errorf("expected exit code 2 for quote in value, got %d (output: %s)", exitErr.ExitCode(), string(out))
			}
		}
	})
}

// U-24: container | build-images.sh with a non-empty --out (create a decoy file) and a PATH without go/docker/ninja
// → exit ≠ 0, message about --out, decoy file and directory unchanged (compare sha256 before/after).
func TestU24_BuildImagesOutGuard(t *testing.T) {
	scriptPath, err := filepath.Abs("build-images.sh")
	if err != nil {
		t.Fatal(err)
	}

	tmpDir := t.TempDir()
	outDir := filepath.Join(tmpDir, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatal(err)
	}

	baitFile := filepath.Join(outDir, "bait_file.txt")
	baitContent := []byte("critical pre-existing data that must not be deleted or modified")
	if err := os.WriteFile(baitFile, baitContent, 0o644); err != nil {
		t.Fatal(err)
	}

	hashBefore := sha256.Sum256(baitContent)

	// Create a sanitized PATH containing basic shell tools but NO go, docker, or ninja
	sanitizedDir := filepath.Join(tmpDir, "bin")
	_ = os.MkdirAll(sanitizedDir, 0o755)
	for _, tool := range []string{"bash", "sh", "ls", "dirname", "pwd", "mkdir", "stat", "awk", "sed", "grep", "cat"} {
		if p, err := exec.LookPath(tool); err == nil {
			_ = os.Symlink(p, filepath.Join(sanitizedDir, tool))
		}
	}

	cmd := exec.Command(scriptPath,
		"--src", tmpDir,
		"--revision", "0123456789012345678901234567890123456789",
		"--out", outDir,
	)
	cmd.Env = []string{
		"PATH=" + sanitizedDir,
	}

	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected build-images.sh to fail on non-empty --out, got success")
	}

	outStr := string(out)
	if !strings.Contains(outStr, "--out") && !strings.Contains(outStr, "Output directory") && !strings.Contains(outStr, "not empty") {
		t.Errorf("expected error message to mention --out directory not empty, got: %s", outStr)
	}

	// Verify bait file still exists and hash matches exactly
	afterBytes, err := os.ReadFile(baitFile)
	if err != nil {
		t.Fatalf("bait file was removed: %v", err)
	}
	hashAfter := sha256.Sum256(afterBytes)
	if hex.EncodeToString(hashBefore[:]) != hex.EncodeToString(hashAfter[:]) {
		t.Errorf("bait file was modified, hash before=%x, after=%x", hashBefore, hashAfter)
	}
}

// U-24: Provenance Python (run the separable provenance generation part, or run the script with a fake toolchain):
// broken strip.json without --skip-sender → exit ≠ 0, no provenance.json;
// --skip-sender → sender = null, sender_skipped = true.
func TestU24_ProvenancePython(t *testing.T) {
	pyPath, err := exec.LookPath("python3")
	if err != nil || pyPath == "" {
		t.Skip("python3 not found in PATH")
	}

	buildImagesScript, err := os.ReadFile("build-images.sh")
	if err != nil {
		t.Fatal(err)
	}

	s := string(buildImagesScript)
	startMarker := "python3 - <<'EOF' > \"$PROVENANCE_TMP\"\n"
	idx := strings.Index(s, startMarker)
	if idx == -1 {
		t.Fatalf("could not locate python provenance heredoc start in build-images.sh")
	}
	idx += len(startMarker)
	endIdx := strings.Index(s[idx:], "\nEOF")
	if endIdx == -1 {
		t.Fatalf("could not locate python provenance heredoc end in build-images.sh")
	}
	pyScript := s[idx : idx+endIdx]

	baseEnv := []string{
		"PATH=" + os.Getenv("PATH"),
		"PROV_REVISION=0123456789012345678901234567890123456789",
		"PROV_TAG=0123456",
		"PROV_BASELINE=79058fd",
		"PROV_COMPONENT_DIFF_EMPTY=true",
		"PROV_BENCH_UNCOMMITTED=false",
		"PROV_GO_VER=go1.22.0",
		"PROV_DOCKER_VER=24.0.5",
		"PROV_CEPH_BUILD=/tmp/ceph-build",
		"PROV_AGENT_SIZE_BEFORE=100",
		"PROV_AGENT_SHA_BEFORE=abc",
		"PROV_AGENT_SIZE_AFTER=90",
		"PROV_AGENT_SHA_AFTER=def",
		"PROV_INGRESS_SIZE_BEFORE=100",
		"PROV_INGRESS_SHA_BEFORE=abc",
		"PROV_INGRESS_SIZE_AFTER=90",
		"PROV_INGRESS_SHA_AFTER=def",
		"PROV_TRANS_SIZE_BEFORE=100",
		"PROV_TRANS_SHA_BEFORE=abc",
		"PROV_TRANS_SIZE_AFTER=90",
		"PROV_TRANS_SHA_AFTER=def",
		"PROV_LIBRADOS_SIZE_BEFORE=100",
		"PROV_LIBRADOS_SHA_BEFORE=abc",
		"PROV_LIBRADOS_SIZE_AFTER=90",
		"PROV_LIBRADOS_SHA_AFTER=def",
		"PROV_LIBCOMMON_SIZE_BEFORE=100",
		"PROV_LIBCOMMON_SHA_BEFORE=abc",
		"PROV_LIBCOMMON_SIZE_AFTER=90",
		"PROV_LIBCOMMON_SHA_AFTER=def",
		"PROV_BENCH_SIZE=500",
		"PROV_BENCH_SHA=bench123",
		"PROV_AGENT_IMG_ID=sha256:agent1",
		"PROV_AGENT_IMG_SIZE=1000",
		"PROV_AGENT_TAR_SHA=agttar",
		"PROV_AGENT_TAR_SIZE=900",
		"PROV_INGRESS_IMG_ID=sha256:ing1",
		"PROV_INGRESS_IMG_SIZE=1000",
		"PROV_INGRESS_TAR_SHA=ingtar",
		"PROV_INGRESS_TAR_SIZE=900",
		"PROV_TRANS_IMG_ID=sha256:trans1",
		"PROV_TRANS_IMG_SIZE=1000",
		"PROV_TRANS_TAR_SHA=transtar",
		"PROV_TRANS_TAR_SIZE=900",
		"PROV_SENDER_SHA=sendersha",
		"PROV_SENDER_SIZE=250",
	}

	t.Run("corrupt_strip_fails_without_skip_sender", func(t *testing.T) {
		tmpDir := t.TempDir()
		corruptStrip := filepath.Join(tmpDir, "strip.json")
		if err := os.WriteFile(corruptStrip, []byte(`{"size_before": 100}`), 0o644); err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(pyPath, "-c", pyScript)
		env := append([]string{}, baseEnv...)
		env = append(env, "PROV_SKIP_SENDER=false", "PROV_STRIP_FILE="+corruptStrip)
		cmd.Env = env

		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected python script to fail on incomplete strip.json, but succeeded:\n%s", string(out))
		}
	})

	t.Run("skip_sender_has_null_and_flag", func(t *testing.T) {
		cmd := exec.Command(pyPath, "-c", pyScript)
		env := append([]string{}, baseEnv...)
		env = append(env, "PROV_SKIP_SENDER=true", "PROV_STRIP_FILE=/nonexistent/strip.json")
		cmd.Env = env

		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected python script to succeed with skip-sender, got: %v\n%s", err, string(out))
		}

		var parsed map[string]any
		if err := json.Unmarshal(out, &parsed); err != nil {
			t.Fatalf("failed to parse output json: %v\n%s", err, string(out))
		}

		if parsed["sender_skipped"] != true {
			t.Errorf("expected sender_skipped == true, got %v", parsed["sender_skipped"])
		}
		if parsed["sender"] != nil {
			t.Errorf("expected sender == nil, got %v", parsed["sender"])
		}
	})

	t.Run("valid_strip_not_skipped", func(t *testing.T) {
		tmpDir := t.TempDir()
		validStrip := filepath.Join(tmpDir, "strip.json")
		validContent := `{
			"size_before": 100,
			"sha256_before": "abc",
			"size_after": 50,
			"sha256_after": "def"
		}`
		if err := os.WriteFile(validStrip, []byte(validContent), 0o644); err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(pyPath, "-c", pyScript)
		env := append([]string{}, baseEnv...)
		env = append(env, "PROV_SKIP_SENDER=false", "PROV_STRIP_FILE="+validStrip)
		cmd.Env = env

		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected python script to succeed, got: %v\n%s", err, string(out))
		}

		var parsed map[string]any
		if err := json.Unmarshal(out, &parsed); err != nil {
			t.Fatalf("failed to parse output json: %v\n%s", err, string(out))
		}

		if parsed["sender_skipped"] != false {
			t.Errorf("expected sender_skipped == false, got %v", parsed["sender_skipped"])
		}
		senderMap, ok := parsed["sender"].(map[string]any)
		if !ok || senderMap == nil {
			t.Fatalf("expected sender to be map, got %v", parsed["sender"])
		}
		stripMap, ok := senderMap["strip"].(map[string]any)
		if !ok || stripMap == nil {
			t.Fatalf("expected sender.strip to be map, got %v", senderMap["strip"])
		}
		for _, key := range []string{"size_before", "sha256_before", "size_after", "sha256_after"} {
			if _, exists := stripMap[key]; !exists {
				t.Errorf("missing key %q in sender.strip", key)
			}
		}
	})
}

func TestU24_BuildImagesShellSkipSender(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("skipping on non-linux OS")
	}
	for _, tool := range []string{"bash", "python3", "sha256sum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not found in PATH", tool)
		}
	}

	buildImagesScript, err := filepath.Abs("build-images.sh")
	if err != nil {
		t.Fatal(err)
	}

	tmpDir := t.TempDir()

	// 1. Fake toolchain directory
	fakeBinDir := filepath.Join(tmpDir, "fakebin")
	if err := os.MkdirAll(fakeBinDir, 0o755); err != nil {
		t.Fatal(err)
	}

	fakeGo := filepath.Join(fakeBinDir, "go")
	fakeGoCode := `#!/bin/sh
if [ "$1" = "version" ]; then
    echo "go version go1.24.0 linux/amd64"
    exit 0
fi
out=""
prev=""
for arg in "$@"; do
    if [ "$prev" = "-o" ]; then
        out="$arg"
        break
    fi
    prev="$arg"
done
if [ -n "$out" ]; then
    mkdir -p "$(dirname "$out")"
    if echo "$out" | grep -q "rgw-tiering-bench"; then
        printf '#!/bin/sh\nexit 2\n' > "$out"
        chmod +x "$out"
    else
        printf 'dummy-binary\n' > "$out"
        chmod +x "$out"
    fi
fi
exit 0
`
	if err := os.WriteFile(fakeGo, []byte(fakeGoCode), 0o755); err != nil {
		t.Fatal(err)
	}

	fakeStrip := filepath.Join(fakeBinDir, "strip")
	if err := os.WriteFile(fakeStrip, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	fakeNinja := filepath.Join(fakeBinDir, "ninja")
	if err := os.WriteFile(fakeNinja, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	fakeDocker := filepath.Join(fakeBinDir, "docker")
	fakeDockerCode := `#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "Docker version 27.0.0, build abc"
    exit 0
fi
if [ "$1" = "build" ]; then
    echo "built successfully"
    exit 0
fi
if [ "$1" = "run" ]; then
    echo "libc.so.6 => /lib64/libc.so.6 (0x00007ffff7dc0000)"
    exit 0
fi
if [ "$1" = "save" ]; then
    printf "dummy tar content"
    exit 0
fi
if [ "$1" = "inspect" ]; then
    case "$2" in
        *Id*)
            echo "sha256:dummy_image_id_1234567890abcdef"
            ;;
        *Size*)
            echo "12345678"
            ;;
        *)
            echo "dummy"
            ;;
    esac
    exit 0
fi
exit 0
`
	if err := os.WriteFile(fakeDocker, []byte(fakeDockerCode), 0o755); err != nil {
		t.Fatal(err)
	}

	// 2. Fake ceph-build and ceph-source
	cephBuild := filepath.Join(tmpDir, "ceph-build")
	if err := os.MkdirAll(filepath.Join(cephBuild, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(cephBuild, "lib"), 0o755); err != nil {
		t.Fatal(err)
	}
	transBin := filepath.Join(cephBuild, "bin", "rgw-tier-transitiond")
	if err := os.WriteFile(transBin, []byte("dummy transitiond binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cephBuild, "lib", "librados.so.2"), []byte("dummy librados"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cephBuild, "lib", "libceph-common.so.2"), []byte("dummy libceph-common"), 0o755); err != nil {
		t.Fatal(err)
	}

	cephSource := filepath.Join(tmpDir, "ceph-source")
	if err := os.MkdirAll(filepath.Join(cephSource, "src", "include"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 3. Fake src tree containing required Dockerfiles and dirs
	srcDir := filepath.Join(tmpDir, "src")
	if err := os.MkdirAll(filepath.Join(srcDir, "src", "bench", "container", "agent"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "src", "bench", "container", "ingress"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "src", "transition", "container"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "src", "agent", "cmd", "rgw-tiering-agent"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "src", "ingress", "service", "cmd", "rgw-tiering-ingress"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "src", "bench", "container", "agent", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "src", "bench", "container", "ingress", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "src", "transition", "container", "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	env := append([]string{}, os.Environ()...)
	env = append(env, "PATH="+fakeBinDir+":"+os.Getenv("PATH"))

	// 4. Run build-images.sh with --skip-sender -> exit 0
	outDir := filepath.Join(tmpDir, "out")
	revision := "0123456789012345678901234567890123456789"

	cmd := exec.Command("bash", buildImagesScript,
		"--src", srcDir,
		"--revision", revision,
		"--out", outDir,
		"--ceph-build", cephBuild,
		"--ceph-source", cephSource,
		"--skip-sender",
	)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build-images.sh --skip-sender failed: %v\nOutput:\n%s", err, string(out))
	}

	// Verify provenance.json
	provBytes, err := os.ReadFile(filepath.Join(outDir, "provenance.json"))
	if err != nil {
		t.Fatalf("failed to read provenance.json: %v", err)
	}
	var prov map[string]any
	if err := json.Unmarshal(provBytes, &prov); err != nil {
		t.Fatalf("failed to parse provenance.json: %v", err)
	}
	if prov["sender"] != nil {
		t.Errorf("expected sender == nil in provenance.json, got: %v", prov["sender"])
	}
	if prov["sender_skipped"] != true {
		t.Errorf("expected sender_skipped == true in provenance.json, got: %v", prov["sender_skipped"])
	}

	// Verify SHA256SUMS has images/ and bin/, and NO sender/
	shaBytes, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS"))
	if err != nil {
		t.Fatalf("failed to read SHA256SUMS: %v", err)
	}
	shaContent := string(shaBytes)
	if !strings.Contains(shaContent, "images/") {
		t.Errorf("expected SHA256SUMS to contain images/, got:\n%s", shaContent)
	}
	if !strings.Contains(shaContent, "bin/") {
		t.Errorf("expected SHA256SUMS to contain bin/, got:\n%s", shaContent)
	}
	if strings.Contains(shaContent, "sender/") {
		t.Errorf("expected SHA256SUMS NOT to contain sender/, got:\n%s", shaContent)
	}

	// 5. Without skip-sender when sender is not built / sender/ missing -> exit != 0, no provenance.json
	outDir2 := filepath.Join(tmpDir, "out_no_skip")
	cmdNoSkip := exec.Command("bash", buildImagesScript,
		"--src", srcDir,
		"--revision", revision,
		"--out", outDir2,
		"--ceph-build", cephBuild,
		"--ceph-source", cephSource,
	)
	cmdNoSkip.Env = env
	out2, err2 := cmdNoSkip.CombinedOutput()
	if err2 == nil {
		t.Fatalf("expected build-images.sh without --skip-sender and missing sender to fail, but succeeded:\n%s", string(out2))
	}
	if _, statErr := os.Stat(filepath.Join(outDir2, "provenance.json")); !os.IsNotExist(statErr) {
		t.Errorf("provenance.json should NOT exist on failure")
	}
}

// U-25: container | build-sender.sh with a fake docker in PATH (writes four fake output files to the /out mount):
// --out not empty → exit 1, content unchanged (sha256 before/after);
// success → --out has exactly four files, no .sender.tmp.* left;
// broken fake strip.json → exit ≠ 0, --out does not exist;
// --rgw-socket-path contains \" → exit 2 and the fake docker is not called.
func TestU25_BuildSender(t *testing.T) {
	scriptPath, err := filepath.Abs("build-sender.sh")
	if err != nil {
		t.Fatal(err)
	}

	tmpDir := t.TempDir()

	// 1. Setup src directory with mock postrequest.lua
	srcDir := filepath.Join(tmpDir, "src")
	luaDir := filepath.Join(srcDir, "src", "ingress", "lua")
	if err := os.MkdirAll(luaDir, 0o755); err != nil {
		t.Fatal(err)
	}
	luaFile := filepath.Join(luaDir, "postrequest.lua")
	luaContent := `-- mock postrequest.lua
-- BEGIN TRUSTED CONFIG
local native_module_path = "/default/module.so"
local socket_path = "/default/socket.sock"
-- END TRUSTED CONFIG
`
	if err := os.WriteFile(luaFile, []byte(luaContent), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Setup fake docker in a bin dir
	binDir := filepath.Join(tmpDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}

	fakeDockerScript := `#!/usr/bin/env bash
set -euo pipefail

if [[ -n "${DOCKER_CALLED_FILE:-}" ]]; then
  touch "$DOCKER_CALLED_FILE"
fi

out_mount=""
for arg in "$@"; do
  if [[ "$arg" == *":/out"* ]]; then
    out_mount="${arg%%:/out*}"
    break
  fi
done

if [[ -z "$out_mount" ]]; then
  echo "fake docker: no /out mount found" >&2
  exit 1
fi

touch "${out_mount}/rgw_tiering_sender.so"
touch "${out_mount}/build-env.txt"

if [[ "${FAKE_CORRUPT_STRIP:-false}" == "true" ]]; then
  echo "corrupt json" > "${out_mount}/strip.json"
else
  cat <<'EOF' > "${out_mount}/strip.json"
{
  "size_before": 1000,
  "sha256_before": "aaa",
  "size_after": 500,
  "sha256_after": "bbb"
}
EOF
fi
`
	fakeDockerPath := filepath.Join(binDir, "docker")
	if err := os.WriteFile(fakeDockerPath, []byte(fakeDockerScript), 0o755); err != nil {
		t.Fatal(err)
	}

	customPath := binDir + string(filepath.ListSeparator) + os.Getenv("PATH")

	// Case 1: --out not empty → exit 1, content unchanged (sha256 before/after)
	t.Run("non_empty_out_exits_1", func(t *testing.T) {
		outDir := filepath.Join(tmpDir, "out_nonempty")
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			t.Fatal(err)
		}
		baitFile := filepath.Join(outDir, "bait.txt")
		baitData := []byte("important data must not be touched")
		if err := os.WriteFile(baitFile, baitData, 0o644); err != nil {
			t.Fatal(err)
		}
		sumBefore := sha256.Sum256(baitData)

		cmd := exec.Command(scriptPath, "--src", srcDir, "--out", outDir)
		cmd.Env = append(os.Environ(), "PATH="+customPath)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected build-sender.sh to fail on non-empty --out, got success:\n%s", string(out))
		}
		exitErr, ok := err.(*exec.ExitError)
		if !ok || exitErr.ExitCode() != 1 {
			t.Errorf("expected exit code 1, got %v (output: %s)", err, string(out))
		}

		afterData, err := os.ReadFile(baitFile)
		if err != nil {
			t.Fatalf("failed to read bait file: %v", err)
		}
		sumAfter := sha256.Sum256(afterData)
		if sumBefore != sumAfter {
			t.Errorf("bait file was altered! before=%x after=%x", sumBefore, sumAfter)
		}
	})

	// Case 2: success → --out has exactly four files, no .sender.tmp.* left
	t.Run("success_publishes_four_files_and_cleans_tmp", func(t *testing.T) {
		workDir := filepath.Join(tmpDir, "run_success")
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			t.Fatal(err)
		}
		outDir := filepath.Join(workDir, "sender_out")

		cmd := exec.Command(scriptPath, "--src", srcDir, "--out", outDir)
		cmd.Env = append(os.Environ(), "PATH="+customPath)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected build-sender.sh to succeed, got %v:\n%s", err, string(out))
		}

		entries, err := os.ReadDir(outDir)
		if err != nil {
			t.Fatalf("failed to read outDir: %v", err)
		}
		if len(entries) != 4 {
			t.Errorf("expected exactly 4 files in outDir, got %d", len(entries))
		}
		expectedFiles := map[string]bool{
			"rgw_tiering_sender.so": false,
			"postrequest.lua":       false,
			"build-env.txt":         false,
			"strip.json":            false,
		}
		for _, e := range entries {
			if _, ok := expectedFiles[e.Name()]; ok {
				expectedFiles[e.Name()] = true
			} else {
				t.Errorf("unexpected file in outDir: %s", e.Name())
			}
		}
		for name, found := range expectedFiles {
			if !found {
				t.Errorf("missing expected file in outDir: %s", name)
			}
		}

		// Verify no .sender.tmp.* remains in workDir
		parentEntries, err := os.ReadDir(workDir)
		if err != nil {
			t.Fatal(err)
		}
		for _, pe := range parentEntries {
			if strings.HasPrefix(pe.Name(), ".sender.tmp.") {
				t.Errorf("found leftover tmp directory: %s", pe.Name())
			}
		}
	})

	// Case 3: broken fake strip.json → exit ≠ 0, --out does not exist
	t.Run("corrupt_strip_fails_and_leaves_no_out", func(t *testing.T) {
		workDir := filepath.Join(tmpDir, "run_corrupt")
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			t.Fatal(err)
		}
		outDir := filepath.Join(workDir, "sender_out")

		cmd := exec.Command(scriptPath, "--src", srcDir, "--out", outDir)
		cmd.Env = append(os.Environ(), "PATH="+customPath, "FAKE_CORRUPT_STRIP=true")
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected failure with corrupt strip.json, got success:\n%s", string(out))
		}

		if _, err := os.Stat(outDir); !os.IsNotExist(err) {
			t.Errorf("expected outDir to NOT exist, but stat err: %v", err)
		}

		// Verify no .sender.tmp.* remains in workDir
		parentEntries, err := os.ReadDir(workDir)
		if err != nil {
			t.Fatal(err)
		}
		for _, pe := range parentEntries {
			if strings.HasPrefix(pe.Name(), ".sender.tmp.") {
				t.Errorf("found leftover tmp directory: %s", pe.Name())
			}
		}
	})

	// Case 4: --rgw-socket-path contains \" → exit 2 and the fake docker is not called
	t.Run("quote_in_socket_path_exits_2_no_docker", func(t *testing.T) {
		workDir := filepath.Join(tmpDir, "run_quote")
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			t.Fatal(err)
		}
		outDir := filepath.Join(workDir, "sender_out")
		dockerMarker := filepath.Join(workDir, "docker_called")

		cmd := exec.Command(scriptPath,
			"--src", srcDir,
			"--out", outDir,
			"--rgw-socket-path", `/path/with"quote/sock.sock`,
		)
		cmd.Env = append(os.Environ(), "PATH="+customPath, "DOCKER_CALLED_FILE="+dockerMarker)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected build-sender.sh to fail on quote in socket path, got success:\n%s", string(out))
		}
		exitErr, ok := err.(*exec.ExitError)
		if !ok || exitErr.ExitCode() != 2 {
			t.Errorf("expected exit code 2, got %v (output: %s)", err, string(out))
		}

		if _, err := os.Stat(dockerMarker); !os.IsNotExist(err) {
			t.Errorf("docker was called but should NOT have been called when validation fails")
		}
	})
}
