// SPDX-License-Identifier: LGPL-2.1-or-later

// Package trace defines access count trace primitives, metadata, and validation.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §6, docs/PLANS/algo/FIX_v1.md §5.3, docs/PLANS/algo/FIX_v2.md §5.1
// Key Invariant: L1, L2 (FIX_v2 §2): Daily access count matrix; y_0 >= 1; strictly increasing object_id.
// Boundary: Ingestion abstraction; does not perform cost modeling or policy evaluation.

package trace

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"regexp"
)

// Meta holds the trace metadata parsed from trace.meta.json per FIX_v2 §5.1.
type Meta struct {
	Schema                string  `json:"schema"`
	Source                string  `json:"source"`
	NDays                 int64   `json:"n_days"`
	NObjects              int64   `json:"n_objects"`
	TraceSHA256           string  `json:"trace_sha256"`
	GeneratorConfigSHA256 *string `json:"generator_config_sha256,omitempty"`
	Seed                  *int64  `json:"seed,omitempty"`
}

// Row represents an object's daily access count profile.
type Row struct {
	ID     string
	Class  string
	Counts []uint32 // len(Counts) == Meta.NDays
}

// CountTrace represents the entire daily count matrix in memory.
type CountTrace struct {
	Meta Meta
	Rows []Row // Rows in file order
}

var objectIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:/-]{1,256}$`)

// ValidateObjectID checks whether an object_id adheres to canonical trace constraints.
func ValidateObjectID(id string) bool {
	return objectIDPattern.MatchString(id)
}

var labelClassPattern = regexp.MustCompile(`^[a-z_]{1,32}$`)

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
