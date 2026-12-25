// SPDX-License-Identifier: LGPL-2.1-or-later

package logparse

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
)

type ParsedLogEntry struct {
	Timestamp time.Time      `json:"timestamp"`
	Component string         `json:"component"`
	Event     string         `json:"event"`
	Payload   map[string]any `json:"payload"`
	Raw       string         `json:"raw"`
	LineNum   int            `json:"line_num"`
}

type UnparsableLine struct {
	LineNum int    `json:"line_num"`
	Raw     string `json:"raw"`
	Reason  string `json:"reason"`
}

type ParseResult struct {
	Entries    []*ParsedLogEntry `json:"entries"`
	Unparsable []UnparsableLine  `json:"unparsable"`
}

var ingressLogRegex = regexp.MustCompile(`^\[([0-9TZ:.\-+]+)\]\s+INGRESS_METRICS:\s*(\{.*\})$`)

// ParseLogLine parses a single line from docker logs --timestamps.
func ParseLogLine(line string, component string, lineNum int) (*ParsedLogEntry, *UnparsableLine) {
	line = strings.TrimRight(line, "\r\n")
	if len(strings.TrimSpace(line)) == 0 {
		return nil, nil // ignore empty lines
	}

	// docker logs format: <RFC3339Nano> <payload>
	spaceIdx := strings.IndexByte(line, ' ')
	if spaceIdx == -1 {
		return nil, &UnparsableLine{
			LineNum: lineNum,
			Raw:     line,
			Reason:  "missing space separating docker timestamp from payload",
		}
	}

	tsStr := line[:spaceIdx]
	payloadStr := strings.TrimSpace(line[spaceIdx+1:])

	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return nil, &UnparsableLine{
			LineNum: lineNum,
			Raw:     line,
			Reason:  fmt.Sprintf("invalid timestamp %q: %v", tsStr, err),
		}
	}

	switch component {
	case "ingress":
		matches := ingressLogRegex.FindStringSubmatch(payloadStr)
		if len(matches) != 3 {
			return nil, &UnparsableLine{
				LineNum: lineNum,
				Raw:     line,
				Reason:  "does not match INGRESS_METRICS format",
			}
		}
		jsonStr := matches[2]
		var payload map[string]any
		if err := json.Unmarshal([]byte(jsonStr), &payload); err != nil {
			return nil, &UnparsableLine{
				LineNum: lineNum,
				Raw:     line,
				Reason:  fmt.Sprintf("invalid JSON in ingress payload: %v", err),
			}
		}
		return &ParsedLogEntry{
			Timestamp: ts,
			Component: component,
			Event:     "ingress_metrics",
			Payload:   payload,
			Raw:       line,
			LineNum:   lineNum,
		}, nil

	case "agent", "transitiond":
		var payload map[string]any
		if err := json.Unmarshal([]byte(payloadStr), &payload); err != nil {
			return nil, &UnparsableLine{
				LineNum: lineNum,
				Raw:     line,
				Reason:  fmt.Sprintf("invalid JSON payload: %v", err),
			}
		}
		eventVal, ok := payload["event"]
		if !ok {
			return nil, &UnparsableLine{
				LineNum: lineNum,
				Raw:     line,
				Reason:  "missing 'event' field in JSON payload",
			}
		}
		eventStr, ok := eventVal.(string)
		if !ok || eventStr == "" {
			return nil, &UnparsableLine{
				LineNum: lineNum,
				Raw:     line,
				Reason:  "'event' field is not a non-empty string",
			}
		}
		return &ParsedLogEntry{
			Timestamp: ts,
			Component: component,
			Event:     eventStr,
			Payload:   payload,
			Raw:       line,
			LineNum:   lineNum,
		}, nil

	default:
		return nil, &UnparsableLine{
			LineNum: lineNum,
			Raw:     line,
			Reason:  fmt.Sprintf("unknown component %q", component),
		}
	}
}

// ParseReader parses all lines from a reader (stdout log).
func ParseReader(r io.Reader, component string) (*ParseResult, error) {
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 64*1024)
	scanner.Buffer(buf, 16*1024*1024)

	res := &ParseResult{}
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := scanner.Text()
		entry, unparsable := ParseLogLine(line, component, lineNum)
		if entry != nil {
			res.Entries = append(res.Entries, entry)
		}
		if unparsable != nil {
			res.Unparsable = append(res.Unparsable, *unparsable)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return res, nil
}
