// SPDX-License-Identifier: LGPL-2.1-or-later

// Package trace tests count trace parsing and validation invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.1, docs/PLANS/algo/FIX_v1.md §5.3, §11.2, docs/PLANS/algo/FIX_v2.md §5.1, §10.2
// Key Invariant: Fail-closed reading with line-numbered errors and sha256 verification.
// Boundary: Unit tests for trace reader, metadata, and gzip parity.

package trace_test

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

func writeTraceFixture(t *testing.T, dir string, traceName string, traceBytes []byte, metaJSON string) string {
	t.Helper()
	tracePath := filepath.Join(dir, traceName)
	if err := os.WriteFile(tracePath, traceBytes, 0644); err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(dir, "trace.meta.json")
	if err := os.WriteFile(metaPath, []byte(metaJSON), 0644); err != nil {
		t.Fatal(err)
	}
	return tracePath
}

// TestU_TR_01 verifies fail-closed parsing with line-numbered errors per FIX_v2 §5.1 and §10.2.
func TestU_TR_01(t *testing.T) {
	cases := []struct {
		name         string
		header       string
		dataLines    []string
		nDays        int64
		nObjects     int64
		maxObjects   int
		badSHA       bool
		emptyFile    bool
		expectPrefix string
	}{
		{
			name:         "header_missing_col",
			header:       "object_id,class,y_0",
			dataLines:    []string{"obj_0000001,decay,1,2"},
			nDays:        2,
			nObjects:     1,
			expectPrefix: "line 1:",
		},
		{
			name:         "header_wrong_name",
			header:       "object_id,class,x_0,y_1",
			dataLines:    []string{"obj_0000001,decay,1,2"},
			nDays:        2,
			nObjects:     1,
			expectPrefix: "line 1:",
		},
		{
			name:         "header_wrong_col_count",
			header:       "object_id,class,y_0,y_1,y_2",
			dataLines:    []string{"obj_0000001,decay,1,2,3"},
			nDays:        2,
			nObjects:     1,
			expectPrefix: "line 1:",
		},
		{
			name:         "empty_file",
			emptyFile:    true,
			nDays:        2,
			nObjects:     1,
			expectPrefix: "line 1: missing header",
		},
		{
			name:         "sha256_mismatch",
			header:       "object_id,class,y_0,y_1",
			dataLines:    []string{"obj_0000001,decay,1,2"},
			nDays:        2,
			nObjects:     1,
			badSHA:       true,
			expectPrefix: "line 0: trace_sha256 mismatch",
		},
		{
			name:         "max_objects_exceeded_meta",
			header:       "object_id,class,y_0,y_1",
			dataLines:    []string{"obj_0000001,decay,1,2"},
			nDays:        2,
			nObjects:     10,
			maxObjects:   5,
			expectPrefix: "line 0: n_objects 10 exceeds max_objects 5",
		},
		{
			name:         "max_objects_exceeded_data",
			header:       "object_id,class,y_0,y_1",
			dataLines:    []string{"obj_0000001,decay,1,2", "obj_0000002,decay,3,4"},
			nDays:        2,
			nObjects:     2,
			maxObjects:   1,
			expectPrefix: "line 0: n_objects 2 exceeds max_objects 1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()

			var traceBuf bytes.Buffer
			if !tc.emptyFile {
				traceBuf.WriteString(tc.header + "\n")
				for _, line := range tc.dataLines {
					traceBuf.WriteString(line + "\n")
				}
			}
			traceBytes := traceBuf.Bytes()

			h := sha256.Sum256(traceBytes)
			shaStr := hex.EncodeToString(h[:])
			if tc.badSHA {
				shaStr = "0000000000000000000000000000000000000000000000000000000000000000"
			}

			metaJSON := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/trace/v2",
  "source": "test",
  "n_days": %d,
  "n_objects": %d,
  "trace_sha256": "%s"
}`, tc.nDays, tc.nObjects, shaStr)

			tracePath := writeTraceFixture(t, tmpDir, "trace.csv", traceBytes, metaJSON)

			maxObj := tc.maxObjects
			if maxObj == 0 {
				maxObj = 100000
			}
			_, err := trace.Load(tracePath, maxObj)
			if err == nil {
				t.Fatalf("expected error starting with %q, got nil", tc.expectPrefix)
			}
			if !strings.HasPrefix(err.Error(), tc.expectPrefix) {
				t.Fatalf("expected error starting with %q, got: %v", tc.expectPrefix, err)
			}
		})
	}
}

// TestU_TR_04 verifies identical CountTrace from plain CSV and gzip CSV per FIX_v2 §10.2.
func TestU_TR_04(t *testing.T) {
	tmpDir := t.TempDir()

	csvContent := "object_id,class,y_0,y_1,y_2\n" +
		"obj_0000001,decay,5,2,0\n" +
		"obj_0000002,steady,1,1,1\n"
	csvBytes := []byte(csvContent)

	hPlain := sha256.Sum256(csvBytes)
	shaPlain := hex.EncodeToString(hPlain[:])

	metaPlain := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/trace/v2",
  "source": "test",
  "n_days": 3,
  "n_objects": 2,
  "trace_sha256": "%s"
}`, shaPlain)

	plainDir := filepath.Join(tmpDir, "plain")
	os.MkdirAll(plainDir, 0755)
	plainPath := writeTraceFixture(t, plainDir, "trace.csv", csvBytes, metaPlain)

	// Create gzip
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	gw.Header.Comment = ""
	gw.Header.Extra = nil
	gw.Header.ModTime = time.Time{}
	gw.Header.Name = ""
	gw.Header.OS = 255
	if _, err := gw.Write(csvBytes); err != nil {
		t.Fatal(err)
	}
	gw.Close()
	gzBytes := gzBuf.Bytes()

	hGz := sha256.Sum256(gzBytes)
	shaGz := hex.EncodeToString(hGz[:])

	metaGz := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/trace/v2",
  "source": "test",
  "n_days": 3,
  "n_objects": 2,
  "trace_sha256": "%s"
}`, shaGz)

	gzDir := filepath.Join(tmpDir, "gz")
	os.MkdirAll(gzDir, 0755)
	gzPath := writeTraceFixture(t, gzDir, "trace.csv.gz", gzBytes, metaGz)

	trPlain, err := trace.Load(plainPath, 100)
	if err != nil {
		t.Fatalf("load plain: %v", err)
	}

	trGz, err := trace.Load(gzPath, 100)
	if err != nil {
		t.Fatalf("load gz: %v", err)
	}

	if !reflect.DeepEqual(trPlain.Rows, trGz.Rows) {
		t.Fatalf("Rows mismatch between plain and gzip:\nplain=%+v\ngz=%+v", trPlain.Rows, trGz.Rows)
	}
	if trPlain.Meta.NDays != trGz.Meta.NDays || trPlain.Meta.NObjects != trGz.Meta.NObjects {
		t.Fatalf("Meta dimension mismatch: plain=%+v, gz=%+v", trPlain.Meta, trGz.Meta)
	}
}

// TestU_TR_05 tests fail-closed validation of trace v2 metadata per FIX_v2 §10.2.
func TestU_TR_05(t *testing.T) {
	validMeta := `{
  "schema": "rgw-tiering-algo/trace/v2",
  "source": "synthetic",
  "n_days": 5,
  "n_objects": 10,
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
		t.Run(name, func(t *testing.T) {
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
	reqFields := []string{"schema", "source", "n_days", "n_objects", "trace_sha256"}
	for _, f := range reqFields {
		testMetaErr("missing_"+f, mutateMeta(func(m map[string]any) { delete(m, f) }))
	}

	// 2. Null for each field
	for _, f := range reqFields {
		testMetaErr("null_"+f, mutateMeta(func(m map[string]any) { m[f] = nil }))
	}

	// 3. Unknown keys (including obsolete v1 keys)
	testMetaErr("unknown_day_seconds", mutateMeta(func(m map[string]any) { m["day_seconds"] = 86400 }))
	testMetaErr("unknown_labels_file", mutateMeta(func(m map[string]any) { m["labels_file"] = "labels.csv" }))
	testMetaErr("unknown_random_key", mutateMeta(func(m map[string]any) { m["extra_key"] = "extra" }))

	// 4. Invalid schema
	testMetaErr("invalid_schema_v1", mutateMeta(func(m map[string]any) { m["schema"] = "rgw-tiering-algo/trace/v1" }))
	testMetaErr("invalid_schema_other", mutateMeta(func(m map[string]any) { m["schema"] = "unknown/v2" }))

	// 5. Bounds on n_days
	testMetaErr("n_days_zero", mutateMeta(func(m map[string]any) { m["n_days"] = 0 }))
	testMetaErr("n_days_too_large", mutateMeta(func(m map[string]any) { m["n_days"] = 100001 }))

	// 6. Bounds on n_objects
	testMetaErr("n_objects_zero", mutateMeta(func(m map[string]any) { m["n_objects"] = 0 }))

	// 7. SHA format
	testMetaErr("sha_short", mutateMeta(func(m map[string]any) { m["trace_sha256"] = "abc123" }))
	testMetaErr("sha_uppercase", mutateMeta(func(m map[string]any) {
		m["trace_sha256"] = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	}))
}
