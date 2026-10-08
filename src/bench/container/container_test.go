package container

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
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
