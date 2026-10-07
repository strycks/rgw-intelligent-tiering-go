// Package trace defines canonical access trace primitives, interfaces, and validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6, §14.1
// Key Invariant: A2: Day index is computed solely via trace.DayOf; fail-closed reader.
// Boundary: Ingestion abstraction; does not perform cost modeling or policy evaluation.

package trace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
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

// LoadMeta loads and parses trace.meta.json from disk.
func LoadMeta(path string) (Meta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Meta{}, fmt.Errorf("read meta %s: %w", path, err)
	}
	var m Meta
	if err := json.Unmarshal(data, &m); err != nil {
		return Meta{}, fmt.Errorf("parse meta %s: %w", path, err)
	}
	if m.DaySeconds <= 0 {
		m.DaySeconds = 86400
	}
	if m.InitialStorageClass == "" {
		m.InitialStorageClass = "STANDARD"
	}
	return m, nil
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
