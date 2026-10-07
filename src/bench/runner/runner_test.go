package runner

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// U-B-11: Transcript records argv, exit code, large stdout is split into a file; a failing command returns an error, not swallowed
func TestUB11_RunnerTranscript(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "runner-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	r := NewRunner(tmpDir)
	ctx := context.Background()

	// 1. Normal command
	res, err := r.Run(ctx, "echo-test", []string{"echo", "hello-world"})
	if err != nil {
		t.Fatalf("unexpected error running echo: %v", err)
	}
	if res.ExitCode != 0 {
		t.Errorf("expected exit code 0, got %d", res.ExitCode)
	}

	tPath := filepath.Join(tmpDir, "commands", "001-echo-test.json")
	data, err := os.ReadFile(tPath)
	if err != nil {
		t.Fatalf("transcript file not found: %v", err)
	}
	var t1 CommandTranscript
	if err := json.Unmarshal(data, &t1); err != nil {
		t.Fatalf("failed to parse transcript: %v", err)
	}
	if t1.Seq != 1 || t1.ExitCode != 0 || len(t1.Argv) != 2 || t1.Argv[1] != "hello-world" {
		t.Errorf("unexpected transcript content: %+v", t1)
	}
	if !strings.Contains(t1.Stdout, "hello-world") {
		t.Errorf("expected stdout in transcript, got %q", t1.Stdout)
	}

	// 2. Failing command -> must return error, not swallowed!
	_, err = r.Run(ctx, "fail-cmd", []string{"bash", "-c", "echo 'failed msg' >&2; exit 42"})
	if err == nil {
		t.Fatalf("expected error from failing command, got nil")
	}
	if !strings.Contains(err.Error(), "exited with code 42") {
		t.Errorf("expected error message to mention exit code 42, got %v", err)
	}

	tPath2 := filepath.Join(tmpDir, "commands", "002-fail-cmd.json")
	data2, err := os.ReadFile(tPath2)
	if err != nil {
		t.Fatalf("transcript file not found for failed command: %v", err)
	}
	var t2 CommandTranscript
	if err := json.Unmarshal(data2, &t2); err != nil {
		t.Fatalf("failed to parse transcript: %v", err)
	}
	if t2.ExitCode != 42 {
		t.Errorf("expected transcript exit code 42, got %d", t2.ExitCode)
	}

	// 3. Large stdout > 1 MiB -> stdout_file written, not inline
	largeScript := "head -c 1050000 /dev/zero | tr '\\0' 'A'"
	_, err = r.Run(ctx, "large-stdout", []string{"bash", "-c", largeScript})
	if err != nil {
		t.Fatalf("unexpected error running large-stdout: %v", err)
	}

	tPath3 := filepath.Join(tmpDir, "commands", "003-large-stdout.json")
	data3, err := os.ReadFile(tPath3)
	if err != nil {
		t.Fatalf("transcript file not found for large command: %v", err)
	}
	var t3 CommandTranscript
	if err := json.Unmarshal(data3, &t3); err != nil {
		t.Fatalf("failed to parse transcript: %v", err)
	}
	if t3.Stdout != "" {
		t.Errorf("expected inline stdout to be empty for > 1 MiB, got %d chars", len(t3.Stdout))
	}
	if t3.StdoutFile != "003-large-stdout.out" {
		t.Errorf("expected stdout_file '003-large-stdout.out', got %q", t3.StdoutFile)
	}

	outData, err := os.ReadFile(filepath.Join(tmpDir, "commands", t3.StdoutFile))
	if err != nil {
		t.Fatalf("failed to read external stdout file: %v", err)
	}
	if len(outData) != 1050000 {
		t.Errorf("expected 1050000 bytes in external file, got %d", len(outData))
	}
}
