// SPDX-License-Identifier: LGPL-2.1-or-later

// Package aggregate tests trace aggregation invariants and memory bounds.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §14.1, docs/PLANS/algo/FIX_v1.md §5.4, §11.2, docs/PLANS/algo/FIX_v2.md §5.2, §10.2
// Key Invariant: L2: Every object created by PUT on day 0, lives in [0, n); fail-closed on limits.
// Boundary: Unit tests for Dataset construction from count trace.

package aggregate_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

// TestU_AGG_01 tests aggregate.Build on trace with zero-count days per FIX_v2 §5.2, §10.2.
func TestU_AGG_01(t *testing.T) {
	tr := &trace.CountTrace{
		Meta: trace.Meta{
			Schema:      "rgw-tiering-algo/trace/v2",
			Source:      "test",
			NDays:       5,
			NObjects:    2,
			TraceSHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		},
		Rows: []trace.Row{
			{
				ID:     "obj_0000001",
				Class:  "decay",
				Counts: []uint32{3, 0, 1, 0, 4},
			},
			{
				ID:     "obj_0000002",
				Class:  "steady",
				Counts: []uint32{1, 2, 0, 0, 0},
			},
		},
	}

	sizeBytes := int64(4096)
	ds, err := aggregate.Build(tr, sizeBytes)
	if err != nil {
		t.Fatalf("aggregate.Build failed: %v", err)
	}

	if len(ds.Objects) != 2 {
		t.Fatalf("expected 2 objects, got %d", len(ds.Objects))
	}

	// Object 1 checks
	obj1 := ds.Objects[0]
	if obj1.ID != "obj_0000001" {
		t.Errorf("obj1 ID = %q, want obj_0000001", obj1.ID)
	}
	if obj1.Index != 0 {
		t.Errorf("obj1 Index = %d, want 0", obj1.Index)
	}
	if obj1.Class != "decay" {
		t.Errorf("obj1 Class = %q, want decay", obj1.Class)
	}
	if obj1.CreateDay != 0 {
		t.Errorf("obj1 CreateDay = %d, want 0", obj1.CreateDay)
	}
	if obj1.EndDay != 5 {
		t.Errorf("obj1 EndDay = %d, want 5", obj1.EndDay)
	}
	if obj1.Size != sizeBytes {
		t.Errorf("obj1 Size = %d, want %d", obj1.Size, sizeBytes)
	}
	// Accesses only for y_d > 0
	expectedAccesses1 := []aggregate.DayCount{
		{Day: 0, Count: 3},
		{Day: 2, Count: 1},
		{Day: 4, Count: 4},
	}
	if len(obj1.Accesses) != len(expectedAccesses1) {
		t.Fatalf("obj1 accesses len = %d, want %d", len(obj1.Accesses), len(expectedAccesses1))
	}
	for j, acc := range obj1.Accesses {
		if acc != expectedAccesses1[j] {
			t.Errorf("obj1 access[%d] = %+v, want %+v", j, acc, expectedAccesses1[j])
		}
	}

	// Object 2 checks
	obj2 := ds.Objects[1]
	if obj2.ID != "obj_0000002" {
		t.Errorf("obj2 ID = %q, want obj_0000002", obj2.ID)
	}
	if obj2.Index != 1 {
		t.Errorf("obj2 Index = %d, want 1", obj2.Index)
	}
	if obj2.Class != "steady" {
		t.Errorf("obj2 Class = %q, want steady", obj2.Class)
	}
	if obj2.CreateDay != 0 {
		t.Errorf("obj2 CreateDay = %d, want 0", obj2.CreateDay)
	}
	if obj2.EndDay != 5 {
		t.Errorf("obj2 EndDay = %d, want 5", obj2.EndDay)
	}
	if obj2.Size != sizeBytes {
		t.Errorf("obj2 Size = %d, want %d", obj2.Size, sizeBytes)
	}
	expectedAccesses2 := []aggregate.DayCount{
		{Day: 0, Count: 1},
		{Day: 1, Count: 2},
	}
	if len(obj2.Accesses) != len(expectedAccesses2) {
		t.Fatalf("obj2 accesses len = %d, want %d", len(obj2.Accesses), len(expectedAccesses2))
	}
	for j, acc := range obj2.Accesses {
		if acc != expectedAccesses2[j] {
			t.Errorf("obj2 access[%d] = %+v, want %+v", j, acc, expectedAccesses2[j])
		}
	}

	// sizeBytes = 0 -> error
	if _, err := aggregate.Build(tr, 0); err == nil {
		t.Fatalf("expected error for sizeBytes=0, got nil")
	}
}

// TestU_AGG_03 tests enforcement of max_objects limit and row count mismatch per FIX_v2 §10.2.
func TestU_AGG_03(t *testing.T) {
	tmpDir := t.TempDir()

	csvContent := "object_id,class,y_0,y_1\n" +
		"obj_0000001,decay,1,2\n" +
		"obj_0000002,decay,3,4\n"
	csvBytes := []byte(csvContent)
	h := sha256.Sum256(csvBytes)
	shaHex := hex.EncodeToString(h[:])

	// Case 1: maxObjects smaller than meta.n_objects -> error before reading rows
	metaJSON1 := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/trace/v2",
  "source": "test",
  "n_days": 2,
  "n_objects": 10,
  "trace_sha256": "%s"
}`, shaHex)

	dir1 := filepath.Join(tmpDir, "case1")
	os.MkdirAll(dir1, 0755)
	os.WriteFile(filepath.Join(dir1, "trace.csv"), csvBytes, 0644)
	os.WriteFile(filepath.Join(dir1, "trace.meta.json"), []byte(metaJSON1), 0644)

	_, err1 := trace.Load(filepath.Join(dir1, "trace.csv"), 5)
	if err1 == nil {
		t.Fatal("expected error when maxObjects < meta.n_objects, got nil")
	}
	if !strings.HasPrefix(err1.Error(), "line 0: n_objects 10 exceeds max_objects 5") {
		t.Fatalf("expected error at line 0, got: %v", err1)
	}

	// Case 2: meta.n_objects is smaller than actual lines in file -> error during counting
	metaJSON2 := fmt.Sprintf(`{
  "schema": "rgw-tiering-algo/trace/v2",
  "source": "test",
  "n_days": 2,
  "n_objects": 1,
  "trace_sha256": "%s"
}`, shaHex)

	dir2 := filepath.Join(tmpDir, "case2")
	os.MkdirAll(dir2, 0755)
	os.WriteFile(filepath.Join(dir2, "trace.csv"), csvBytes, 0644)
	os.WriteFile(filepath.Join(dir2, "trace.meta.json"), []byte(metaJSON2), 0644)

	_, err2 := trace.Load(filepath.Join(dir2, "trace.csv"), 100)
	if err2 == nil {
		t.Fatal("expected error when actual lines > meta.n_objects, got nil")
	}
	if !strings.HasPrefix(err2.Error(), "line 3: object count exceeds meta.n_objects 1") {
		t.Fatalf("expected error at line 3, got: %v", err2)
	}
}
