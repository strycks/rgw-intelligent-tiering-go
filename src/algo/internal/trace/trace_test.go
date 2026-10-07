// Package trace tests canonical trace parsing and validation invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.1
// Key Invariant: Fail-closed reading with line-numbered errors and UTC day boundary calculations.
// Boundary: Unit tests for trace reader, Counted/EndsLife predicates, and DayOf.

package trace_test

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_TR_01 verifies fail-closed parsing with line-numbered errors.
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

	// Sub-test for sha256 mismatch
	t.Run("sha256_mismatch", func(t *testing.T) {
		tmpDir := t.TempDir()
		traceFile := filepath.Join(tmpDir, "trace.csv")
		metaFile := filepath.Join(tmpDir, "trace.meta.json")

		content := trace.ExpectedHeader + "\n100,o1,GET,200,10\n"
		if err := os.WriteFile(traceFile, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}

		metaJSON := `{"schema":"rgw-tiering-algo/trace/v1","day_seconds":86400,"trace_sha256":"0000000000000000000000000000000000000000000000000000000000000000"}`
		if err := os.WriteFile(metaFile, []byte(metaJSON), 0644); err != nil {
			t.Fatal(err)
		}

		_, err := trace.OpenCanonical(traceFile, metaFile)
		if err == nil {
			t.Fatal("expected sha256 mismatch error, got nil")
		}
		if !strings.Contains(err.Error(), "checksum mismatch") {
			t.Errorf("expected checksum mismatch error, got: %v", err)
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

			// Expected counted
			expectedCounted := false
			switch op {
			case trace.OpGet:
				expectedCounted = (st == 200 || st == 206)
			case trace.OpPut, trace.OpCopyDest, trace.OpCompleteMPU:
				expectedCounted = (st == 200)
			}

			// Expected endsLife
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
	// Standard 86400 UTC boundaries
	if got := trace.DayOf(86_399_999, 86400); got != 0 {
		t.Errorf("DayOf(86_399_999, 86400) = %d; want 0", got)
	}
	if got := trace.DayOf(86_400_000, 86400); got != 1 {
		t.Errorf("DayOf(86_400_000, 86400) = %d; want 1", got)
	}

	// 3600 seconds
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

	// Plain reader
	plainR := trace.NewCSVReader(strings.NewReader(csvData), nil, trace.Meta{})

	// Gzip reader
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

func calcSHA(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
