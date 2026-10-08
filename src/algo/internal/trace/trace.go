// Package trace defines canonical access trace primitives, interfaces, and validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6, §14.1, docs/PLANS/algo/FIX_v1.md §5.3, §11.2
// Key Invariant: A2: Day index is computed solely via trace.DayOf; fail-closed reader.
// Boundary: Ingestion abstraction; does not perform cost modeling or policy evaluation.

package trace

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Op represents the operation type in the canonical trace.
type Op uint8

const (
	OpGet Op = iota
	OpPut
	OpCopyDest
	OpCompleteMPU
	OpHead
	OpList
	OpDelete
	OpOther
)

var opNames = [...]string{
	OpGet:         "GET",
	OpPut:         "PUT",
	OpCopyDest:    "COPY_DEST",
	OpCompleteMPU: "COMPLETE_MPU",
	OpHead:        "HEAD",
	OpList:        "LIST",
	OpDelete:      "DELETE",
	OpOther:       "OTHER",
}

func (o Op) String() string {
	if int(o) < len(opNames) {
		return opNames[o]
	}
	return "UNKNOWN"
}

// ParseOp parses string to Op; returns error if unrecognized.
func ParseOp(s string) (Op, error) {
	switch strings.TrimSpace(s) {
	case "GET":
		return OpGet, nil
	case "PUT":
		return OpPut, nil
	case "COPY_DEST":
		return OpCopyDest, nil
	case "COMPLETE_MPU":
		return OpCompleteMPU, nil
	case "HEAD":
		return OpHead, nil
	case "LIST":
		return OpList, nil
	case "DELETE":
		return OpDelete, nil
	case "OTHER":
		return OpOther, nil
	default:
		return OpOther, fmt.Errorf("unknown op %q", s)
	}
}

// Event represents an individual operation record in canonical form.
type Event struct {
	LineNum   int
	TsUnixMs  int64
	ObjectID  string
	Op        Op
	Status    int
	SizeBytes int64 // -1 = unknown
}

// Meta holds the trace metadata parsed from trace.meta.json.
type Meta struct {
	Schema                string `json:"schema"`
	Source                string `json:"source"`
	GeneratorConfigSHA256 string `json:"generator_config_sha256,omitempty"`
	Seed                  int64  `json:"seed,omitempty"`
	DaySeconds            int64  `json:"day_seconds"`
	StartDay              int64  `json:"start_day"`
	NDays                 int64  `json:"n_days"`
	InitialStorageClass   string `json:"initial_storage_class"`
	TraceSHA256           string `json:"trace_sha256"`
	LabelsFile            string `json:"labels_file,omitempty"`
}

// Source yields events in non-decreasing TsUnixMs order; io.EOF at end.
type Source interface {
	Next() (Event, error)
	Meta() Meta
}

// DayOf calculates the day index from milliseconds and day duration in seconds.
// Invariant: A2: Day index is computed solely via trace.DayOf(tsMs, daySeconds).
func DayOf(tsMs int64, daySeconds int64) int64 {
	if daySeconds <= 0 {
		daySeconds = 86400
	}
	return (tsMs / 1000) / daySeconds
}

// Counted determines if an event is counted according to §6.3.
func Counted(op Op, status int) bool {
	switch op {
	case OpGet:
		return status == 200 || status == 206
	case OpPut, OpCopyDest, OpCompleteMPU:
		return status == 200
	default:
		return false
	}
}

// EndsLife determines if an event ends the object's lifecycle according to §6.3.
func EndsLife(op Op, status int) bool {
	return op == OpDelete && status >= 200 && status < 300
}

var objectIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,256}$`)

// ValidateObjectID checks whether an object_id adheres to canonical trace constraints.
func ValidateObjectID(id string) bool {
	return objectIDPattern.MatchString(id)
}

var labelClassPattern = regexp.MustCompile(`^[a-z_]{1,32}$`)

// LoadMeta loads and strictly parses trace.meta.json from disk per FIX_v1 §5.3.
func LoadMeta(path string) (Meta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Meta{}, fmt.Errorf("read meta %s: %w", path, err)
	}

	var raw map[string]any
	decRaw := json.NewDecoder(bytes.NewReader(data))
	if err := decRaw.Decode(&raw); err != nil {
		return Meta{}, fmt.Errorf("parse meta %s: %w", path, err)
	}
	reqKeys := []string{"schema", "source", "day_seconds", "start_day", "n_days", "initial_storage_class", "trace_sha256"}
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
	if dec.More() {
		return Meta{}, fmt.Errorf("meta %s has trailing data", path)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Meta{}, fmt.Errorf("meta %s has trailing data", path)
	}

	if m.Schema != "rgw-tiering-algo/trace/v1" {
		return Meta{}, fmt.Errorf("meta %s: invalid schema %q, expected 'rgw-tiering-algo/trace/v1'", path, m.Schema)
	}
	if strings.TrimSpace(m.Source) == "" {
		return Meta{}, fmt.Errorf("meta %s: missing source", path)
	}
	if m.DaySeconds <= 0 {
		return Meta{}, fmt.Errorf("meta %s: day_seconds must be positive, got %d", path, m.DaySeconds)
	}
	if m.StartDay < 0 {
		return Meta{}, fmt.Errorf("meta %s: start_day cannot be negative, got %d", path, m.StartDay)
	}
	if m.NDays < 1 {
		return Meta{}, fmt.Errorf("meta %s: n_days must be >= 1, got %d", path, m.NDays)
	}
	if strings.TrimSpace(m.InitialStorageClass) == "" {
		return Meta{}, fmt.Errorf("meta %s: initial_storage_class cannot be empty", path)
	}

	if len(m.TraceSHA256) != 64 {
		return Meta{}, fmt.Errorf("meta %s: trace_sha256 must be 64 characters, got %d", path, len(m.TraceSHA256))
	}
	for _, ch := range m.TraceSHA256 {
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return Meta{}, fmt.Errorf("meta %s: trace_sha256 contains invalid character %q (must be lowercase hex)", path, ch)
		}
	}

	if m.LabelsFile != "" && strings.Contains(m.LabelsFile, "/") {
		return Meta{}, fmt.Errorf("meta %s: labels_file %q cannot contain '/'", path, m.LabelsFile)
	}

	return m, nil
}

// LoadLabels reads labels file in the meta directory per FIX_v1 §5.3.
func LoadLabels(metaDir string, labelsFile string) (map[string]string, error) {
	path := filepath.Join(metaDir, labelsFile)
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open labels %s: %w", path, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	labels := make(map[string]string)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimRight(scanner.Text(), "\r\n")
		if lineNum == 1 {
			if line != "object_id,class" {
				return nil, fmt.Errorf("line 1: invalid labels header: expected 'object_id,class', got %q", line)
			}
			continue
		}
		if line == "" {
			return nil, fmt.Errorf("line %d: unexpected empty line", lineNum)
		}
		parts := strings.Split(line, ",")
		if len(parts) != 2 {
			return nil, fmt.Errorf("line %d: expected 2 columns in labels, got %d", lineNum, len(parts))
		}
		id := parts[0]
		if !ValidateObjectID(id) {
			return nil, fmt.Errorf("line %d: invalid object_id %q in labels", lineNum, id)
		}
		cls := parts[1]
		if !labelClassPattern.MatchString(cls) {
			return nil, fmt.Errorf("line %d: invalid class %q in labels", lineNum, cls)
		}
		if _, exists := labels[id]; exists {
			return nil, fmt.Errorf("line %d: duplicate object_id %q in labels", lineNum, id)
		}
		labels[id] = cls
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read labels %s: %w", path, err)
	}

	if lineNum == 0 {
		return nil, fmt.Errorf("line 1: missing header in labels file")
	}

	return labels, nil
}

// FileSHA256 returns the hex-encoded sha256 hash of a file.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
