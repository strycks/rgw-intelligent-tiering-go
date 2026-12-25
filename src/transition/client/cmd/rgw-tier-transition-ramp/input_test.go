// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestLoadItems_ValidAndBlank(t *testing.T) {
	input := `
{"bucket":"b1","bucket_id":"id1","object":"o1","target":"COLD"}

{"bucket":"b2","bucket_id":"id2","object":"o2","version_id":"v2","target":"COLD"}

{"bucket":"b3","bucket_id":"id3","object":"o3","target":"HOT"}
`
	items, err := loadItems(strings.NewReader(input), maxInputLineBytes)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 items, got %d", len(items))
	}
	if items[0].Bucket != "b1" || items[1].VersionID != "v2" || items[2].Target != "HOT" {
		t.Fatalf("items mismatch: %+v", items)
	}
}

func TestLoadItems_OversizedLine1(t *testing.T) {
	// A valid JSON object that is ~70KB long
	padding := strings.Repeat("a", 70*1024)
	line := fmt.Sprintf(`{"bucket":"b","bucket_id":"bi","object":"%s","target":"COLD"}`+"\n", padding)

	items, err := loadItems(strings.NewReader(line), 64*1024)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if items != nil {
		t.Fatalf("expected nil items, got %v", items)
	}
	if !strings.Contains(err.Error(), "line 1") || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected error mentioning line 1 and exceeds, got: %v", err)
	}
}

func TestLoadItems_OversizedMiddleLine(t *testing.T) {
	line1 := `{"bucket":"b1","bucket_id":"id1","object":"o1","target":"COLD"}` + "\n"
	line2 := `{"bucket":"b2","bucket_id":"id2","object":"o2","target":"COLD"}` + "\n"
	padding := strings.Repeat("x", 70*1024)
	line3 := fmt.Sprintf(`{"bucket":"b3","bucket_id":"id3","object":"%s","target":"COLD"}`+"\n", padding)
	line4 := `{"bucket":"b4","bucket_id":"id4","object":"o4","target":"COLD"}` + "\n"

	input := line1 + line2 + line3 + line4
	items, err := loadItems(strings.NewReader(input), 64*1024)
	if err == nil {
		t.Fatalf("expected error on line 3, got nil")
	}
	if items != nil {
		t.Fatalf("expected nil items on error, got %v", items)
	}
	if !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("expected error on line 3, got: %v", err)
	}
}

func TestLoadItems_Boundary(t *testing.T) {
	const maxLine = 256

	// Construct line exactly 256 bytes without \n
	// Prefix: {"bucket":"b","bucket_id":"bi","object":"
	// Suffix: ","target":"COLD"}
	prefix := `{"bucket":"b","bucket_id":"bi","object":"`
	suffix := `","target":"COLD"}`
	padLen := maxLine - len(prefix) - len(suffix)
	exact256 := prefix + strings.Repeat("z", padLen) + suffix
	if len(exact256) != 256 {
		t.Fatalf("expected length 256, got %d", len(exact256))
	}

	items, err := loadItems(strings.NewReader(exact256+"\n"), maxLine)
	if err != nil {
		t.Fatalf("expected 256-byte line to be accepted, got error: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(items))
	}

	// Now 257 bytes
	exact257 := exact256[:len(exact256)-len(suffix)] + "z" + suffix
	if len(exact257) != 257 {
		t.Fatalf("expected length 257, got %d", len(exact257))
	}

	_, err257 := loadItems(strings.NewReader(exact257+"\n"), maxLine)
	if err257 == nil {
		t.Fatalf("expected error for 257-byte line, got nil")
	}
	if !strings.Contains(err257.Error(), "line 1") || !strings.Contains(err257.Error(), "exceeds 256 bytes") {
		t.Fatalf("expected error mentioning line 1 exceeds 256 bytes, got: %v", err257)
	}
}

func TestLoadItems_ReadError(t *testing.T) {
	valid2lines := `{"bucket":"b1","bucket_id":"id1","object":"o1","target":"COLD"}
{"bucket":"b2","bucket_id":"id2","object":"o2","target":"COLD"}
`
	errX := errors.New("simulated I/O failure")
	reader := io.MultiReader(strings.NewReader(valid2lines), iotest.ErrReader(errX))

	_, err := loadItems(reader, maxInputLineBytes)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !errors.Is(err, errX) {
		t.Fatalf("expected errors.Is errX, got: %v", err)
	}
	if !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("expected error to name line 2, got: %v", err)
	}
}

func TestLoadItems_MalformedJSON(t *testing.T) {
	input := `{"bucket":"b1","bucket_id":"id1","object":"o1","target":"COLD"}
{"bucket":
`
	_, err := loadItems(strings.NewReader(input), maxInputLineBytes)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("expected line 2 error, got: %v", err)
	}
}

func TestLoadItems_UnknownField(t *testing.T) {
	input := `{"bucket":"b","bucket_id":"bi","object":"o","trget":"COLD"}`
	_, err := loadItems(strings.NewReader(input), maxInputLineBytes)
	if err == nil {
		t.Fatalf("expected error for unknown field, got nil")
	}
	if !strings.Contains(err.Error(), "line 1") || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("expected line 1 unknown field error, got: %v", err)
	}
}

func TestLoadItems_MissingField(t *testing.T) {
	input := `{"bucket":"b","bucket_id":"bi","object":"o"}`
	_, err := loadItems(strings.NewReader(input), maxInputLineBytes)
	if err == nil {
		t.Fatalf("expected error for missing target, got nil")
	}
	if !strings.Contains(err.Error(), "line 1") || !strings.Contains(err.Error(), "target is required") {
		t.Fatalf("expected line 1 target is required error, got: %v", err)
	}
}

func TestLoadItems_MultipleObjectsOneLine(t *testing.T) {
	input := `{"bucket":"b1","bucket_id":"id1","object":"o1","target":"COLD"}{"bucket":"b2","bucket_id":"id2","object":"o2","target":"COLD"}`
	_, err := loadItems(strings.NewReader(input), maxInputLineBytes)
	if err == nil {
		t.Fatalf("expected error for multiple objects on one line, got nil")
	}
	if !strings.Contains(err.Error(), "line 1") || !strings.Contains(err.Error(), "unexpected extra token") {
		t.Fatalf("expected unexpected extra token error, got: %v", err)
	}
}

func TestLoadItems_Empty(t *testing.T) {
	for _, in := range []string{"", "\n\n"} {
		_, err := loadItems(strings.NewReader(in), maxInputLineBytes)
		if err == nil || err.Error() != "no items in input" {
			t.Fatalf("expected 'no items in input', got: %v", err)
		}
	}
}

func TestValidateFlags(t *testing.T) {
	cases := []struct {
		concurrency int
		timeout     time.Duration
		wantErr     bool
	}{
		{0, 1 * time.Second, true},
		{-1, 1 * time.Second, true},
		{4097, 1 * time.Second, true},
		{2, 0, true},
		{2, -1 * time.Second, true},
		{2, 1 * time.Second, false},
		{1, 100 * time.Millisecond, false},
		{4096, 5 * time.Minute, false},
	}

	for _, tc := range cases {
		err := validateFlags(tc.concurrency, tc.timeout)
		if (err != nil) != tc.wantErr {
			t.Errorf("validateFlags(%d, %v) got error %v, wantErr %v", tc.concurrency, tc.timeout, err, tc.wantErr)
		}
	}
}

func TestRunner_RunPanicOnZeroConcurrency(t *testing.T) {
	r := &runner{}
	defer func() {
		if rec := recover(); rec == nil {
			t.Fatalf("expected panic on concurrency=0, did not panic")
		} else {
			msg, ok := rec.(string)
			if !ok || !strings.Contains(msg, "concurrency must be >= 1") {
				t.Fatalf("unexpected panic message: %v", rec)
			}
		}
	}()
	r.run(0, []itemSpec{{Bucket: "b", BucketID: "bi", Object: "o", Target: "COLD"}})
}

func TestCLI_OversizedInput_ExitCode2(t *testing.T) {
	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "ramp")

	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Skipf("skipping CLI e2e test: go build failed: %v\nOutput: %s", err, string(out))
	}

	inputFile := filepath.Join(binDir, "input.jsonl")
	summaryFile := filepath.Join(binDir, "summary.json")

	padding := strings.Repeat("y", 1100*1024)
	content := fmt.Sprintf(`{"bucket":"b","bucket_id":"bi","object":"%s","target":"COLD"}`+"\n", padding)
	if err := os.WriteFile(inputFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write input file: %v", err)
	}

	runCmd := exec.Command(binPath, "--input", inputFile, "--summary-json", summaryFile)
	out, err := runCmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit code, got success")
	}

	exitErr, ok := err.(*exec.ExitError)
	if !ok {
		t.Fatalf("expected *exec.ExitError, got %T: %v", err, err)
	}
	if exitErr.ExitCode() != 2 {
		t.Fatalf("expected exit code 2, got %d. Output:\n%s", exitErr.ExitCode(), string(out))
	}

	if strings.Contains(string(out), "Loaded") {
		t.Fatalf("output should not contain 'Loaded', got: %s", string(out))
	}

	if _, err := os.Stat(summaryFile); !os.IsNotExist(err) {
		t.Fatalf("summary JSON file should not have been created")
	}
}
