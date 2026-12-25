// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

// maxInputLineBytes bounds one JSON Lines record, including no trailing newline.
const maxInputLineBytes = 1 << 20

// loadItems reads JSON Lines items. Blank lines are skipped. Any read error, oversized line,
// malformed JSON, unknown field, or invalid item aborts the whole load; no partial result is
// returned. Errors name the 1-based line number.
func loadItems(r io.Reader, maxLine int) ([]itemSpec, error) {
	if maxLine < 1 {
		return nil, errors.New("maxLine must be at least 1")
	}

	scanner := bufio.NewScanner(r)
	initBuf := 64 * 1024
	if initBuf > maxLine+2 {
		initBuf = maxLine + 2
	}
	scanner.Buffer(make([]byte, initBuf), maxLine+2)

	var items []itemSpec
	lineNo := 0

	for scanner.Scan() {
		lineNo++
		line := scanner.Bytes()
		if len(line) > maxLine {
			return nil, fmt.Errorf("line %d exceeds %d bytes", lineNo, maxLine)
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}

		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()

		var item itemSpec
		if err := dec.Decode(&item); err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}

		var trailing any
		if err := dec.Decode(&trailing); err != io.EOF {
			return nil, fmt.Errorf("line %d: unexpected extra token after JSON object", lineNo)
		}

		if err := validateItem(item); err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}

		items = append(items, item)
	}

	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			lineNo++
			return nil, fmt.Errorf("line %d exceeds %d bytes", lineNo, maxLine)
		}
		return nil, fmt.Errorf("read input after line %d: %w", lineNo, err)
	}

	if len(items) == 0 {
		return nil, errors.New("no items in input")
	}

	return items, nil
}

// validateItem checks required fields and that the storage key can be built.
func validateItem(it itemSpec) error {
	if it.Bucket == "" {
		return errors.New("bucket is required")
	}
	if it.BucketID == "" {
		return errors.New("bucket_id is required")
	}
	if it.Object == "" {
		return errors.New("object is required")
	}
	if it.Target == "" {
		return errors.New("target is required")
	}
	if _, err := protocol.StorageKey(it.Object, it.VersionID); err != nil {
		return fmt.Errorf("storage key: %w", err)
	}
	return nil
}

// validateFlags rejects values the runner would otherwise misinterpret.
func validateFlags(concurrency int, timeout time.Duration) error {
	if concurrency < 1 || concurrency > 4096 {
		return fmt.Errorf("concurrency must be between 1 and 4096, got %d", concurrency)
	}
	if timeout <= 0 {
		return fmt.Errorf("timeout must be greater than 0, got %v", timeout)
	}
	return nil
}
