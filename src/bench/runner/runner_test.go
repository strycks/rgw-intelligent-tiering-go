// SPDX-License-Identifier: LGPL-2.1-or-later

package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// U-13: Transcript records argv, exit code, large stdout is split into .out; a failing command returns an error; two Runners created in turn on the same run dir run the same name → no file is overwritten, number of transcript files = total number of commands, seq increases continuously
func TestU13_RunnerTranscriptAndSequences(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "runner-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()

	// Runner 1 runs normal command, failed command, and large stdout command
	r1 := NewRunner(tmpDir)

	// 1. Normal command
	res, err := r1.Run(ctx, "cmd", []string{"echo", "hello-world"})
	if err != nil {
		t.Fatalf("unexpected error running echo: %v", err)
	}
	if res.ExitCode != 0 {
		t.Errorf("expected exit code 0, got %d", res.ExitCode)
	}

	tPath1 := filepath.Join(tmpDir, "commands", "0001-cmd.json")
	data1, err := os.ReadFile(tPath1)
	if err != nil {
		t.Fatalf("transcript file 0001-cmd.json not found: %v", err)
	}
	var t1 CommandTranscript
	if err := json.Unmarshal(data1, &t1); err != nil {
		t.Fatalf("failed to parse transcript: %v", err)
	}
	if t1.Seq != 1 || t1.ExitCode != 0 || len(t1.Argv) != 2 || t1.Argv[1] != "hello-world" {
		t.Errorf("unexpected transcript 1 content: %+v", t1)
	}
	if !strings.Contains(t1.Stdout, "hello-world") {
		t.Errorf("expected stdout in transcript, got %q", t1.Stdout)
	}

	// 2. Failing command -> must return error, not swallowed!
	_, err = r1.Run(ctx, "cmd", []string{"bash", "-c", "echo 'failed msg' >&2; exit 42"})
	if err == nil {
		t.Fatalf("expected error from failing command, got nil")
	}
	if !strings.Contains(err.Error(), "exited with code 42") {
		t.Errorf("expected error message to mention exit code 42, got %v", err)
	}

	tPath2 := filepath.Join(tmpDir, "commands", "0002-cmd.json")
	data2, err := os.ReadFile(tPath2)
	if err != nil {
		t.Fatalf("transcript file 0002-cmd.json not found: %v", err)
	}
	var t2 CommandTranscript
	if err := json.Unmarshal(data2, &t2); err != nil {
		t.Fatalf("failed to parse transcript: %v", err)
	}
	if t2.Seq != 2 || t2.ExitCode != 42 {
		t.Errorf("expected transcript 2 seq 2 exit code 42, got seq %d exit %d", t2.Seq, t2.ExitCode)
	}

	// 3. Large stdout > 1 MiB -> stdout_file written with .out, not inline
	largeScript := "head -c 1050000 /dev/zero | tr '\\0' 'A'"
	_, err = r1.Run(ctx, "cmd", []string{"bash", "-c", largeScript})
	if err != nil {
		t.Fatalf("unexpected error running large-stdout: %v", err)
	}

	tPath3 := filepath.Join(tmpDir, "commands", "0003-cmd.json")
	data3, err := os.ReadFile(tPath3)
	if err != nil {
		t.Fatalf("transcript file 0003-cmd.json not found: %v", err)
	}
	var t3 CommandTranscript
	if err := json.Unmarshal(data3, &t3); err != nil {
		t.Fatalf("failed to parse transcript: %v", err)
	}
	if t3.Stdout != "" {
		t.Errorf("expected inline stdout to be empty for > 1 MiB, got %d chars", len(t3.Stdout))
	}
	if t3.StdoutFile != "0003-cmd.out" {
		t.Errorf("expected stdout_file '0003-cmd.out', got %q", t3.StdoutFile)
	}
	outData, err := os.ReadFile(filepath.Join(tmpDir, "commands", t3.StdoutFile))
	if err != nil {
		t.Fatalf("failed to read external stdout file: %v", err)
	}
	if len(outData) != 1050000 {
		t.Errorf("expected 1050000 bytes in external file, got %d", len(outData))
	}

	// 4. Second Runner created anew on the SAME run dir, running with the same name "cmd"
	r2 := NewRunner(tmpDir)
	_, err = r2.Run(ctx, "cmd", []string{"echo", "fourth command"})
	if err != nil {
		t.Fatalf("unexpected error running fourth command: %v", err)
	}
	_, err = r2.Run(ctx, "cmd", []string{"echo", "fifth command"})
	if err != nil {
		t.Fatalf("unexpected error running fifth command: %v", err)
	}

	// Verify all 5 transcripts exist, none overwritten, sequence continuous 0001..0005
	cmdsDir := filepath.Join(tmpDir, "commands")
	entries, err := os.ReadDir(cmdsDir)
	if err != nil {
		t.Fatalf("failed to read commands dir: %v", err)
	}

	var jsonFiles []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".json") {
			jsonFiles = append(jsonFiles, e.Name())
		}
	}
	sort.Strings(jsonFiles)

	if len(jsonFiles) != 5 {
		t.Fatalf("expected 5 transcript json files, found %d: %v", len(jsonFiles), jsonFiles)
	}

	for i := 1; i <= 5; i++ {
		expectedName := fmt.Sprintf("%04d-cmd.json", i)
		if jsonFiles[i-1] != expectedName {
			t.Errorf("expected file[%d] %q, got %q", i-1, expectedName, jsonFiles[i-1])
		}
	}
}
