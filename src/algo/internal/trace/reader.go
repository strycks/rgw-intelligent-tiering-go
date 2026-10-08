// Package trace implements canonical trace reading and validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6.2, docs/PLANS/algo/FIX_v1.md §5.3, §11.2
// Key Invariant: Fail-closed reading with line-numbered error reporting and sha256 verification.
// Boundary: Sequential event source parser over CSV or gzip-compressed CSV.

package trace

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

const ExpectedHeader = "ts_unix_ms,object_id,op,status,size_bytes"

// CSVReader reads events sequentially from a canonical CSV stream.
type CSVReader struct {
	scanner   *bufio.Scanner
	closer    io.Closer
	meta      Meta
	lineNum   int
	lastTsMs  int64
	hasHeader bool
}

// NewCSVReader creates a new CSVReader over an io.Reader with given metadata.
func NewCSVReader(r io.Reader, closer io.Closer, meta Meta) *CSVReader {
	return &CSVReader{
		scanner:  bufio.NewScanner(r),
		closer:   closer,
		meta:     meta,
		lineNum:  0,
		lastTsMs: -1,
	}
}

// OpenCanonical opens a canonical trace file (.csv or .csv.gz) and its meta file.
func OpenCanonical(tracePath string, metaPath string) (*CSVReader, error) {
	meta, err := LoadMeta(metaPath)
	if err != nil {
		return nil, fmt.Errorf("load meta %s: %w", metaPath, err)
	}

	actualSHA, err := FileSHA256(tracePath)
	if err != nil {
		return nil, fmt.Errorf("hash trace file %s: %w", tracePath, err)
	}
	if actualSHA != meta.TraceSHA256 {
		return nil, fmt.Errorf("line 0: trace_sha256 mismatch: expected %s, got %s", meta.TraceSHA256, actualSHA)
	}

	f, err := os.Open(tracePath)
	if err != nil {
		return nil, fmt.Errorf("open trace %s: %w", tracePath, err)
	}

	var reader io.Reader = f
	var closer io.Closer = f

	if strings.HasSuffix(tracePath, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("open gzip trace %s: %w", tracePath, err)
		}
		reader = gz
		closer = &multiCloser{c1: gz, c2: f}
	}

	return NewCSVReader(reader, closer, meta), nil
}

type multiCloser struct {
	c1 io.Closer
	c2 io.Closer
}

func (m *multiCloser) Close() error {
	err1 := m.c1.Close()
	err2 := m.c2.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

// Close closes the underlying reader stream.
func (r *CSVReader) Close() error {
	if r.closer != nil {
		return r.closer.Close()
	}
	return nil
}

// Meta returns the trace metadata.
func (r *CSVReader) Meta() Meta {
	return r.meta
}

// Next returns the next canonical Event or io.EOF.
func (r *CSVReader) Next() (Event, error) {
	for {
		if !r.scanner.Scan() {
			if err := r.scanner.Err(); err != nil {
				return Event{}, fmt.Errorf("line %d: read error: %w", r.lineNum+1, err)
			}
			if !r.hasHeader {
				return Event{}, fmt.Errorf("line 1: missing header")
			}
			return Event{}, io.EOF
		}

		r.lineNum++
		line := strings.TrimRight(r.scanner.Text(), "\r\n")

		if !r.hasHeader {
			r.hasHeader = true
			if line != ExpectedHeader {
				return Event{}, fmt.Errorf("line %d: invalid header: expected %q, got %q", r.lineNum, ExpectedHeader, line)
			}
			continue
		}

		if line == "" {
			return Event{}, fmt.Errorf("line %d: unexpected empty line", r.lineNum)
		}

		parts := strings.Split(line, ",")
		if len(parts) != 5 {
			return Event{}, fmt.Errorf("line %d: expected 5 columns, got %d", r.lineNum, len(parts))
		}

		tsMs, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return Event{}, fmt.Errorf("line %d: invalid ts_unix_ms %q: %w", r.lineNum, parts[0], err)
		}
		if tsMs < 0 {
			return Event{}, fmt.Errorf("line %d: negative ts_unix_ms: %d", r.lineNum, tsMs)
		}
		if r.lastTsMs >= 0 && tsMs < r.lastTsMs {
			return Event{}, fmt.Errorf("line %d: non-decreasing ts_unix_ms violated: %d < %d", r.lineNum, tsMs, r.lastTsMs)
		}
		r.lastTsMs = tsMs

		// Day range validation if metadata specifies n_days > 0
		if r.meta.NDays > 0 {
			day := DayOf(tsMs, r.meta.DaySeconds)
			start := r.meta.StartDay
			end := r.meta.StartDay + r.meta.NDays
			if day < start || day >= end {
				return Event{}, fmt.Errorf("line %d: timestamp day %d outside trace window [%d, %d)", r.lineNum, day, start, end)
			}
		}

		objectID := parts[1]
		if !ValidateObjectID(objectID) {
			return Event{}, fmt.Errorf("line %d: invalid object_id %q", r.lineNum, objectID)
		}

		op, err := ParseOp(parts[2])
		if err != nil {
			return Event{}, fmt.Errorf("line %d: %w", r.lineNum, err)
		}

		status, err := strconv.Atoi(parts[3])
		if err != nil {
			return Event{}, fmt.Errorf("line %d: invalid status %q: %w", r.lineNum, parts[3], err)
		}

		sizeBytes, err := strconv.ParseInt(parts[4], 10, 64)
		if err != nil {
			return Event{}, fmt.Errorf("line %d: invalid size_bytes %q: %w", r.lineNum, parts[4], err)
		}
		if sizeBytes < -1 {
			return Event{}, fmt.Errorf("line %d: invalid size_bytes < -1: %d", r.lineNum, sizeBytes)
		}

		return Event{
			LineNum:   r.lineNum,
			TsUnixMs:  tsMs,
			ObjectID:  objectID,
			Op:        op,
			Status:    status,
			SizeBytes: sizeBytes,
		}, nil
	}
}
