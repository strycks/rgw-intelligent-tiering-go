// SPDX-License-Identifier: LGPL-2.1-or-later

package phases

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// PhaseRecord represents a line in phases.jsonl
type PhaseRecord struct {
	Phase  string    `json:"phase"`            // put, settle, get, quiet, mark
	Event  string    `json:"event,omitempty"`  // start, end (empty for mark)
	Ts     time.Time `json:"ts"`               // UTC timestamp
	Status string    `json:"status,omitempty"` // OK, FAILED, SETTLED, QUIET, STALLED, TIMEOUT, INTERRUPTED
	Name   string    `json:"name,omitempty"`   // for mark events
}

type Recorder struct {
	mu   sync.Mutex
	path string
}

func NewRecorder(runDir string) *Recorder {
	return &Recorder{
		path: filepath.Join(runDir, "phases.jsonl"),
	}
}

func (r *Recorder) Record(rec PhaseRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if rec.Ts.IsZero() {
		rec.Ts = time.Now().UTC()
	} else {
		rec.Ts = rec.Ts.UTC()
	}

	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("failed to marshal phase record: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
		return err
	}

	f, err := os.OpenFile(r.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("failed to open phases.jsonl: %w", err)
	}
	defer f.Close()

	if _, err := f.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("failed to write to phases.jsonl: %w", err)
	}
	return nil
}

func (r *Recorder) StartPhase(phase string) error {
	return r.Record(PhaseRecord{
		Phase: phase,
		Event: "start",
	})
}

func (r *Recorder) EndPhase(phase, status string) error {
	return r.Record(PhaseRecord{
		Phase:  phase,
		Event:  "end",
		Status: status,
	})
}

func (r *Recorder) Mark(name string) error {
	return r.Record(PhaseRecord{
		Phase: "mark",
		Name:  name,
	})
}

// ReadAll reads all phase records from phases.jsonl.
// Per FIX_v2 §2.3: scanner buffer up to 16 MiB; parse error returns <path>:<line>: <err>;
// scanner error returns path with error. Non-existent file returns nil, nil.
func ReadAll(path string) ([]PhaseRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	defer f.Close()

	var records []PhaseRecord
	scanner := bufio.NewScanner(f)
	buf := make([]byte, 64*1024)
	scanner.Buffer(buf, 16*1024*1024)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := scanner.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var rec PhaseRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, lineNum, err)
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return records, nil
}

// GetLastPhaseBounds returns the last (start, end) timestamps and status for a given phase.
func GetLastPhaseBounds(records []PhaseRecord, phase string) (start time.Time, end time.Time, status string, found bool) {
	var lastStart time.Time
	var lastEnd time.Time
	var lastStatus string
	hasStart := false
	hasEnd := false

	for _, r := range records {
		if r.Phase != phase {
			continue
		}
		if r.Event == "start" {
			lastStart = r.Ts
			hasStart = true
			hasEnd = false
			lastEnd = time.Time{}
			lastStatus = ""
		} else if r.Event == "end" {
			if hasStart {
				lastEnd = r.Ts
				lastStatus = r.Status
				hasEnd = true
			}
		}
	}

	if hasStart && hasEnd {
		return lastStart, lastEnd, lastStatus, true
	}
	return time.Time{}, time.Time{}, "", false
}
