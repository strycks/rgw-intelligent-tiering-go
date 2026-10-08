// Package trace tests canonical trace parsing and validation invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.1, docs/PLANS/algo/FIX_v1.md §5.3, §11.2
// Key Invariant: Fail-closed reading with line-numbered errors and UTC day boundary calculations.
// Boundary: Unit tests for trace reader, Counted/EndsLife predicates, and DayOf.

package trace_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_TR_01 verifies fail-closed parsing with line-numbered errors.
// Spec: §14.1 U-TR-01, FIX_v1 §5.3, §11.2.
func TestU_TR_01(t *testing.T) {
	cases := []struct {
		name        string
		csvData     string
		errSubstr   string
		needLineNum bool
	}{
		{
			name:        "invalid_header",
			csvData:     "ts_ms,obj,op,code,size\n100,o1,GET,200,10\n",
			errSubstr:   "invalid header",
			needLineNum: true,
		},
		{
			name:        "unknown_op",
			csvData:     trace.ExpectedHeader + "\n100,o1,FOOBAR,200,10\n",
			errSubstr:   "unknown op",
			needLineNum: true,
		},
		{
			name:        "negative_ts",
			csvData:     trace.ExpectedHeader + "\n-100,o1,GET,200,10\n",
			errSubstr:   "negative ts_unix_ms",
			needLineNum: true,
		},
		{
			name:        "decreasing_ts",
			csvData:     trace.ExpectedHeader + "\n200,o1,GET,200,10\n100,o1,GET,200,10\n",
			errSubstr:   "non-decreasing ts_unix_ms violated",
			needLineNum: true,
		},
		{
			name:        "size_less_than_minus_one",
			csvData:     trace.ExpectedHeader + "\n100,o1,GET,200,-2\n",
			errSubstr:   "invalid size_bytes < -1",
			needLineNum: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := trace.NewCSVReader(strings.NewReader(tc.csvData), nil, trace.Meta{})
			var err error
			for {
				_, err = r.Next()
				if err != nil {
					break
				}
			}
			if err == nil || err == io.EOF {
				t.Fatalf("expected error for case %s, got nil / EOF", tc.name)
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Errorf("error %q does not contain expected substring %q", err.Error(), tc.errSubstr)
			}
			if tc.needLineNum && !strings.Contains(err.Error(), "line ") {
				t.Errorf("error %q does not contain line number context", err.Error())
			}
		})
	}

	// Sub-test for empty file -> line 1: missing header
	t.Run("empty_file", func(t *testing.T) {
		r := trace.NewCSVReader(strings.NewReader(""), nil, trace.Meta{})
		_, err := r.Next()
		if err == nil {
			t.Fatal("expected error on empty file, got nil")
		}
		if !strings.HasPrefix(err.Error(), "line 1: missing header") {
			t.Errorf("expected error starting with 'line 1: missing header', got: %v", err)
		}
	})

	// Sub-test for sha256 mismatch -> line 0: trace_sha256 mismatch
	t.Run("sha256_mismatch", func(t *testing.T) {
		tmpDir := t.TempDir()
		traceFile := filepath.Join(tmpDir, "trace.csv")
		metaFile := filepath.Join(tmpDir, "trace.meta.json")

		content := trace.ExpectedHeader + "\n100,o1,GET,200,10\n"
		if err := os.WriteFile(traceFile, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}

		metaJSON := `{"schema":"rgw-tiering-algo/trace/v1","source":"test","day_seconds":86400,"start_day":0,"n_days":1,"initial_storage_class":"STANDARD","trace_sha256":"0000000000000000000000000000000000000000000000000000000000000000"}`
		if err := os.WriteFile(metaFile, []byte(metaJSON), 0644); err != nil {
			t.Fatal(err)
		}

		_, err := trace.OpenCanonical(traceFile, metaFile)
		if err == nil {
			t.Fatal("expected sha256 mismatch error, got nil")
		}
		if !strings.HasPrefix(err.Error(), "line 0: trace_sha256 mismatch") {
			t.Errorf("expected error starting with 'line 0: trace_sha256 mismatch', got: %v", err)
		}
	})
}

// TestU_TR_02 verifies Counted and EndsLife predicates across op x status combinations.
func TestU_TR_02(t *testing.T) {
	ops := []trace.Op{
		trace.OpGet,
		trace.OpPut,
		trace.OpCopyDest,
		trace.OpCompleteMPU,
		trace.OpHead,
		trace.OpList,
		trace.OpDelete,
		trace.OpOther,
	}
	statuses := []int{200, 206, 204, 304, 404, 500}

	for _, op := range ops {
		for _, st := range statuses {
			counted := trace.Counted(op, st)
			endsLife := trace.EndsLife(op, st)

			expectedCounted := false
			switch op {
			case trace.OpGet:
				expectedCounted = (st == 200 || st == 206)
			case trace.OpPut, trace.OpCopyDest, trace.OpCompleteMPU:
				expectedCounted = (st == 200)
			}

			expectedEndsLife := (op == trace.OpDelete && st >= 200 && st < 300)

			if counted != expectedCounted {
				t.Errorf("Counted(%v, %d) = %v; want %v", op, st, counted, expectedCounted)
			}
			if endsLife != expectedEndsLife {
				t.Errorf("EndsLife(%v, %d) = %v; want %v", op, st, endsLife, expectedEndsLife)
			}
		}
	}
}

// TestU_TR_03 verifies DayOf UTC boundaries and arbitrary daySeconds.
func TestU_TR_03(t *testing.T) {
	if got := trace.DayOf(86_399_999, 86400); got != 0 {
		t.Errorf("DayOf(86_399_999, 86400) = %d; want 0", got)
	}
	if got := trace.DayOf(86_400_000, 86400); got != 1 {
		t.Errorf("DayOf(86_400_000, 86400) = %d; want 1", got)
	}

	if got := trace.DayOf(3_599_999, 3600); got != 0 {
		t.Errorf("DayOf(3_599_999, 3600) = %d; want 0", got)
	}
	if got := trace.DayOf(3_600_000, 3600); got != 1 {
		t.Errorf("DayOf(3_600_000, 3600) = %d; want 1", got)
	}
}

// TestU_TR_04 verifies identical event stream from plain CSV and gzip CSV.
func TestU_TR_04(t *testing.T) {
	csvData := trace.ExpectedHeader + "\n" +
		"1000,obj1,PUT,200,4096\n" +
		"2000,obj1,GET,200,4096\n" +
		"3000,obj2,PUT,200,8192\n"

	plainR := trace.NewCSVReader(strings.NewReader(csvData), nil, trace.Meta{})

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write([]byte(csvData)); err != nil {
		t.Fatal(err)
	}
	gw.Close()

	gr, err := gzip.NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer gr.Close()

	gzR := trace.NewCSVReader(gr, nil, trace.Meta{})

	for {
		e1, err1 := plainR.Next()
		e2, err2 := gzR.Next()

		if err1 != err2 {
			t.Fatalf("mismatched errors: plain=%v, gz=%v", err1, err2)
		}
		if err1 == io.EOF {
			break
		}
		if err1 != nil {
			t.Fatalf("unexpected read error: %v", err1)
		}

		if e1 != e2 {
			t.Errorf("event mismatch: plain=%+v, gz=%+v", e1, e2)
		}
	}
}

// TestU_TR_05 tests fail-closed validation of trace metadata, labels, and event boundaries.
// Spec: FIX_v1 §5.3, §11.2.
func TestU_TR_05(t *testing.T) {
	validMeta := `{
  "schema": "rgw-tiering-algo/trace/v1",
  "source": "synthetic",
  "day_seconds": 86400,
  "start_day": 10,
  "n_days": 5,
  "initial_storage_class": "STANDARD",
  "trace_sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
}`

	mutateMeta := func(fn func(m map[string]any)) string {
		var m map[string]any
		if err := json.Unmarshal([]byte(validMeta), &m); err != nil {
			panic(err)
		}
		fn(m)
		out, err := json.Marshal(m)
		if err != nil {
			panic(err)
		}
		return string(out)
	}

	testMetaErr := func(name, jsonContent string) {
		t.Run("meta_"+name, func(t *testing.T) {
			tmpDir := t.TempDir()
			metaPath := filepath.Join(tmpDir, "trace.meta.json")
			if err := os.WriteFile(metaPath, []byte(jsonContent), 0644); err != nil {
				t.Fatal(err)
			}
			_, err := trace.LoadMeta(metaPath)
			if err == nil {
				t.Fatalf("case %s: expected error, got nil", name)
			}
		})
	}

	// 1. Missing each required field
	reqFields := []string{"schema", "source", "day_seconds", "start_day", "n_days", "initial_storage_class", "trace_sha256"}
	for _, f := range reqFields {
		testMetaErr("missing_"+f, mutateMeta(func(m map[string]any) { delete(m, f) }))
	}

	// 2. Invalid schema
	testMetaErr("invalid_schema", mutateMeta(func(m map[string]any) { m["schema"] = "wrong/v1" }))

	// 3. n_days = 0
	testMetaErr("zero_n_days", mutateMeta(func(m map[string]any) { m["n_days"] = 0 }))

	// 4. trace_sha256 empty or invalid format (uppercase or wrong length)
	testMetaErr("empty_sha256", mutateMeta(func(m map[string]any) { m["trace_sha256"] = "" }))
	testMetaErr("short_sha256", mutateMeta(func(m map[string]any) { m["trace_sha256"] = "abcd" }))
	testMetaErr("upper_sha256", mutateMeta(func(m map[string]any) {
		m["trace_sha256"] = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	}))

	// 5. Unknown key in meta
	testMetaErr("unknown_key", mutateMeta(func(m map[string]any) { m["bogus_key"] = "bad" }))

	// 6. labels_file containing '/'
	testMetaErr("labels_file_slash", mutateMeta(func(m map[string]any) { m["labels_file"] = "sub/labels.csv" }))

	// 7. Event with day outside [start, end)
	t.Run("event_day_outside_bounds", func(t *testing.T) {
		meta := trace.Meta{
			DaySeconds: 86400,
			StartDay:   10,
			NDays:      5, // window [10, 15)
		}
		// Day 9 is outside [10, 15)
		csvBefore := trace.ExpectedHeader + "\n" +
			"777600000,obj1,PUT,200,1024\n" // ts 777600000 ms = day 9
		rBefore := trace.NewCSVReader(strings.NewReader(csvBefore), nil, meta)
		_, errBefore := rBefore.Next()
		if errBefore == nil || !strings.Contains(errBefore.Error(), "line 2:") || !strings.Contains(errBefore.Error(), "outside trace window") {
			t.Errorf("expected line-numbered window error for event before start, got: %v", errBefore)
		}

		// Day 15 is outside [10, 15)
		csvAfter := trace.ExpectedHeader + "\n" +
			"1296000000,obj1,PUT,200,1024\n" // ts 1296000000 ms = day 15
		rAfter := trace.NewCSVReader(strings.NewReader(csvAfter), nil, meta)
		_, errAfter := rAfter.Next()
		if errAfter == nil || !strings.Contains(errAfter.Error(), "line 2:") || !strings.Contains(errAfter.Error(), "outside trace window") {
			t.Errorf("expected line-numbered window error for event after end, got: %v", errAfter)
		}
	})

	// 8. Labels file tests: invalid header, duplicate id, invalid class
	t.Run("labels_validation", func(t *testing.T) {
		tmpDir := t.TempDir()

		// Bad header
		os.WriteFile(filepath.Join(tmpDir, "bad_hdr.csv"), []byte("id,type\no1,decay\n"), 0644)
		if _, err := trace.LoadLabels(tmpDir, "bad_hdr.csv"); err == nil || !strings.Contains(err.Error(), "line 1:") {
			t.Errorf("expected line 1 header error, got: %v", err)
		}

		// Duplicate ID
		os.WriteFile(filepath.Join(tmpDir, "dup_id.csv"), []byte("object_id,class\no1,decay\no1,steady\n"), 0644)
		if _, err := trace.LoadLabels(tmpDir, "dup_id.csv"); err == nil || !strings.Contains(err.Error(), "line 3: duplicate") {
			t.Errorf("expected line 3 duplicate error, got: %v", err)
		}

		// Invalid class format (uppercase, invalid chars, too long)
		os.WriteFile(filepath.Join(tmpDir, "bad_class.csv"), []byte("object_id,class\no1,DECAY\n"), 0644)
		if _, err := trace.LoadLabels(tmpDir, "bad_class.csv"); err == nil || !strings.Contains(err.Error(), "line 2: invalid class") {
			t.Errorf("expected line 2 class error, got: %v", err)
		}

		// Valid labels
		os.WriteFile(filepath.Join(tmpDir, "valid.csv"), []byte("object_id,class\no1,decay\no2,steady\n"), 0644)
		lbls, err := trace.LoadLabels(tmpDir, "valid.csv")
		if err != nil {
			t.Fatalf("valid labels failed: %v", err)
		}
		if len(lbls) != 2 || lbls["o1"] != "decay" || lbls["o2"] != "steady" {
			t.Errorf("labels content mismatch: %+v", lbls)
		}
	})
}
