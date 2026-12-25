// SPDX-License-Identifier: LGPL-2.1-or-later

// Package trace implements count trace reading and fail-closed validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6.2, docs/PLANS/algo/FIX_v1.md §5.3, docs/PLANS/algo/FIX_v2.md §5.1
// Key Invariant: Fail-closed reading with line-numbered error reporting and sha256 verification.
// Boundary: Sequential count matrix reader over CSV or gzip-compressed CSV.

package trace

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func checkNoNulls(v any, path string) error {
	switch val := v.(type) {
	case nil:
		return fmt.Errorf("field %s cannot be null", path)
	case map[string]any:
		for k, child := range val {
			if child == nil {
				return fmt.Errorf("field %s.%s cannot be null", path, k)
			}
			if err := checkNoNulls(child, path+"."+k); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range val {
			if child == nil {
				return fmt.Errorf("element %s[%d] cannot be null", path, i)
			}
			if err := checkNoNulls(child, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// LoadMeta loads and strictly parses trace.meta.json per FIX_v2 §5.1.
func LoadMeta(path string) (Meta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Meta{}, fmt.Errorf("read meta %s: %w", path, err)
	}

	var raw map[string]any
	decRaw := json.NewDecoder(bytes.NewReader(data))
	decRaw.UseNumber()
	if err := decRaw.Decode(&raw); err != nil {
		return Meta{}, fmt.Errorf("parse meta %s: %w", path, err)
	}
	if decRaw.More() {
		return Meta{}, fmt.Errorf("meta %s has trailing data", path)
	}
	var extra any
	if err := decRaw.Decode(&extra); err != io.EOF {
		return Meta{}, fmt.Errorf("meta %s has trailing data", path)
	}

	if err := checkNoNulls(raw, "$"); err != nil {
		return Meta{}, fmt.Errorf("meta %s: %w", path, err)
	}

	allowedKeys := map[string]bool{
		"schema": true, "source": true, "n_days": true, "n_objects": true,
		"trace_sha256": true, "generator_config_sha256": true, "seed": true,
	}
	for k := range raw {
		if !allowedKeys[k] {
			return Meta{}, fmt.Errorf("meta %s: unknown field %q", path, k)
		}
	}

	reqKeys := []string{"schema", "source", "n_days", "n_objects", "trace_sha256"}
	for _, k := range reqKeys {
		val, exists := raw[k]
		if !exists || val == nil {
			return Meta{}, fmt.Errorf("meta %s: missing required field %q", path, k)
		}
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var m Meta
	if err := dec.Decode(&m); err != nil {
		return Meta{}, fmt.Errorf("parse meta %s: %w", path, err)
	}

	if m.Schema != "rgw-tiering-algo/trace/v2" {
		return Meta{}, fmt.Errorf("meta %s: invalid schema %q, expected 'rgw-tiering-algo/trace/v2'", path, m.Schema)
	}
	if strings.TrimSpace(m.Source) == "" {
		return Meta{}, fmt.Errorf("meta %s: missing source", path)
	}
	if m.NDays < 1 || m.NDays > 100000 {
		return Meta{}, fmt.Errorf("meta %s: n_days must be in [1, 100000], got %d", path, m.NDays)
	}
	if m.NObjects < 1 {
		return Meta{}, fmt.Errorf("meta %s: n_objects must be >= 1, got %d", path, m.NObjects)
	}

	if len(m.TraceSHA256) != 64 {
		return Meta{}, fmt.Errorf("meta %s: trace_sha256 must be 64 characters, got %d", path, len(m.TraceSHA256))
	}
	for _, ch := range m.TraceSHA256 {
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return Meta{}, fmt.Errorf("meta %s: trace_sha256 contains invalid character %q (must be lowercase hex)", path, ch)
		}
	}

	if m.GeneratorConfigSHA256 != nil {
		if len(*m.GeneratorConfigSHA256) != 64 {
			return Meta{}, fmt.Errorf("meta %s: generator_config_sha256 must be 64 characters", path)
		}
		for _, ch := range *m.GeneratorConfigSHA256 {
			if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
				return Meta{}, fmt.Errorf("meta %s: generator_config_sha256 contains invalid character %q", path, ch)
			}
		}
	}

	return m, nil
}

// Load loads and strictly parses a count trace file per FIX_v2 §5.1.
func Load(tracePath string, maxObjects int) (*CountTrace, error) {
	metaPath := filepath.Join(filepath.Dir(tracePath), "trace.meta.json")
	meta, err := LoadMeta(metaPath)
	if err != nil {
		return nil, err
	}

	if maxObjects > 0 && int(meta.NObjects) > maxObjects {
		return nil, fmt.Errorf("line 0: n_objects %d exceeds max_objects %d", meta.NObjects, maxObjects)
	}

	actualSHA, err := FileSHA256(tracePath)
	if err != nil {
		return nil, fmt.Errorf("line 0: hash trace file %s: %w", tracePath, err)
	}
	if actualSHA != meta.TraceSHA256 {
		return nil, fmt.Errorf("line 0: trace_sha256 mismatch: expected %s, got %s", meta.TraceSHA256, actualSHA)
	}

	f, err := os.Open(tracePath)
	if err != nil {
		return nil, fmt.Errorf("line 0: open trace %s: %w", tracePath, err)
	}
	defer f.Close()

	var r io.Reader = f
	if strings.HasSuffix(tracePath, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return nil, fmt.Errorf("line 0: open gzip trace %s: %w", tracePath, err)
		}
		defer gz.Close()
		r = gz
	}

	reader := bufio.NewReader(r)

	// Build expected header: object_id,class,y_0,y_1,...,y_{n-1}
	var sb strings.Builder
	sb.WriteString("object_id,class")
	for d := int64(0); d < meta.NDays; d++ {
		fmt.Fprintf(&sb, ",y_%d", d)
	}
	expectedHeader := sb.String()

	firstLine, err := reader.ReadString('\n')
	if err == io.EOF && len(firstLine) == 0 {
		return nil, fmt.Errorf("line 1: missing header")
	}
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("line 1: read error: %w", err)
	}
	header := strings.TrimRight(firstLine, "\r\n")
	if header != expectedHeader {
		return nil, fmt.Errorf("line 1: invalid header: expected %q, got %q", expectedHeader, header)
	}

	rows := make([]Row, 0, meta.NObjects)
	lineNum := 1

	for {
		rawLine, readErr := reader.ReadString('\n')
		if readErr != nil && readErr != io.EOF {
			return nil, fmt.Errorf("line %d: read error: %w", lineNum+1, readErr)
		}
		if len(rawLine) == 0 && readErr == io.EOF {
			break
		}

		lineNum++
		line := strings.TrimRight(rawLine, "\r\n")
		if line == "" {
			return nil, fmt.Errorf("line %d: unexpected empty line", lineNum)
		}

		if int64(len(rows)) >= meta.NObjects {
			return nil, fmt.Errorf("line %d: object count exceeds meta.n_objects %d", lineNum, meta.NObjects)
		}
		if maxObjects > 0 && len(rows) >= maxObjects {
			return nil, fmt.Errorf("line %d: object count exceeds max_objects %d", lineNum, maxObjects)
		}

		parts := strings.Split(line, ",")
		expectedCols := int(meta.NDays) + 2
		if len(parts) != expectedCols {
			return nil, fmt.Errorf("line %d: expected %d columns, got %d", lineNum, expectedCols, len(parts))
		}

		id := parts[0]
		if !ValidateObjectID(id) {
			return nil, fmt.Errorf("line %d: invalid object_id %q", lineNum, id)
		}
		if len(rows) > 0 {
			prevID := rows[len(rows)-1].ID
			if id == prevID {
				return nil, fmt.Errorf("line %d: duplicate object_id %q", lineNum, id)
			}
			if id < prevID {
				return nil, fmt.Errorf("line %d: decreasing object_id %q <= %q", lineNum, id, prevID)
			}
		}

		class := parts[1]
		if !labelClassPattern.MatchString(class) {
			return nil, fmt.Errorf("line %d: invalid class %q", lineNum, class)
		}

		counts := make([]uint32, meta.NDays)
		for d := int64(0); d < meta.NDays; d++ {
			colStr := parts[2+d]
			if colStr == "" || strings.ContainsAny(colStr, "+-.") {
				return nil, fmt.Errorf("line %d: invalid count %q: must be unsigned integer", lineNum, colStr)
			}
			if len(colStr) > 1 && colStr[0] == '0' {
				return nil, fmt.Errorf("line %d: invalid count %q: leading zero not allowed", lineNum, colStr)
			}
			for _, ch := range colStr {
				if ch < '0' || ch > '9' {
					return nil, fmt.Errorf("line %d: invalid count %q: must be unsigned integer", lineNum, colStr)
				}
			}
			val, pErr := strconv.ParseUint(colStr, 10, 64)
			if pErr != nil || val > 4294967295 {
				return nil, fmt.Errorf("line %d: invalid count %q: exceeds 4294967295", lineNum, colStr)
			}
			if d == 0 && val == 0 {
				return nil, fmt.Errorf("line %d: y_0 must be >= 1, got 0", lineNum)
			}
			counts[d] = uint32(val)
		}

		rows = append(rows, Row{ID: id, Class: class, Counts: counts})

		if readErr == io.EOF {
			break
		}
	}

	if len(rows) == 0 {
		return nil, fmt.Errorf("line 2: no data rows")
	}
	if int64(len(rows)) != meta.NObjects {
		return nil, fmt.Errorf("line %d: object count %d does not match meta %d", lineNum+1, len(rows), meta.NObjects)
	}

	return &CountTrace{
		Meta: meta,
		Rows: rows,
	}, nil
}
