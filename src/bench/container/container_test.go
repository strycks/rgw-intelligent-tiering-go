package container

import (
	"os/exec"
	"path/filepath"
	"testing"
)

// U-B-25: container | build-images.sh and build-sender.sh through bash -n and shellcheck (if installed; not installed → NOT_RUN)
func TestUB25_ContainerScriptsSyntax(t *testing.T) {
	scripts := []string{
		"build-sender.sh",
		"build-images.sh",
		"build-on-vm.sh",
	}

	shellcheckPath, hasShellcheck := exec.LookPath("shellcheck")

	for _, s := range scripts {
		scriptPath := filepath.Join(".", s)

		// 1. bash -n syntax check
		cmdBash := exec.Command("bash", "-n", scriptPath)
		if out, err := cmdBash.CombinedOutput(); err != nil {
			t.Errorf("bash -n failed on %s: %v\nOutput:\n%s", s, err, string(out))
		}

		// 2. shellcheck if available
		if hasShellcheck == nil && shellcheckPath != "" {
			cmdSC := exec.Command(shellcheckPath, "-s", "bash", "-e", "SC1090,SC1091", scriptPath)
			if out, err := cmdSC.CombinedOutput(); err != nil {
				t.Errorf("shellcheck failed on %s: %v\nOutput:\n%s", s, err, string(out))
			}
		} else {
			t.Logf("NOT_RUN: shellcheck not found for %s", s)
		}
	}
}
