// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: No-op stub for test hooks when compiled without testhooks build tag.
// Spec reference: PLAN_v1.md section 21.3; docs/PLANS/gc/FIX_v1.md section 5.5; docs/PLANS/gc/FIX_v2.md §5.
// Key Invariant: In production builds, test hooks are compiled out completely and have zero overhead.
// Boundary: In-process test execution hook stub.

//go:build !testhooks

package testhooks

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

const (
	PointAfterCasCommit  = "after_cas_commit"
	PointAfterCas1       = "after_cas1"
	PointGCAfterCounters = "gc_after_counters"

	ActionExit  = "exit"
	ActionPause = "pause"

	EnvVar          = "RGW_TIERING_AGENT_TEST_HOOK"
	KeyFilterEnvVar = "RGW_TIERING_AGENT_TEST_HOOK_KEY_HEX"
)

var ErrInvalidHook = errors.New("invalid test hook specification")

// ParseKeyFilterHex parses the optional key filter. Only "" means no filter: ("", false, nil).
// Any other value must be an even-length hex string (upper or lower case) with no other characters,
// including whitespace; it returns the decoded raw key bytes as a string. Anything else wraps ErrInvalidHook.
func ParseKeyFilterHex(s string) (key string, set bool, err error) {
	if s == "" {
		return "", false, nil
	}
	if len(s)%2 != 0 {
		return "", false, fmt.Errorf("%w: key filter hex must have even length, got %q", ErrInvalidHook, s)
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return "", false, fmt.Errorf("%w: invalid key filter hex %q: %v", ErrInvalidHook, s, err)
	}
	return string(raw), true, nil
}

// ParseHookSpec parses `<point>:<action>[:<arg>]`.
func ParseHookSpec(spec string) (point, action, arg string, err error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return "", "", "", nil
	}

	parts := strings.Split(spec, ":")
	if len(parts) < 2 {
		return "", "", "", fmt.Errorf("%w: expected at least <point>:<action>, got %q", ErrInvalidHook, spec)
	}

	point = parts[0]
	if point != PointAfterCasCommit && point != PointAfterCas1 && point != PointGCAfterCounters {
		return "", "", "", fmt.Errorf("%w: unknown hook point %q", ErrInvalidHook, point)
	}

	action = parts[1]
	switch action {
	case ActionExit:
		if len(parts) != 2 {
			return "", "", "", fmt.Errorf("%w: action 'exit' does not take arguments: %q", ErrInvalidHook, spec)
		}
		return point, action, "", nil
	case ActionPause:
		if len(parts) != 3 || strings.TrimSpace(parts[2]) == "" {
			return "", "", "", fmt.Errorf("%w: action 'pause' requires non-empty path: %q", ErrInvalidHook, spec)
		}
		return point, action, parts[2], nil
	default:
		return "", "", "", fmt.Errorf("%w: unknown action %q", ErrInvalidHook, action)
	}
}

// InitFromEnv is a no-op when compiled without testhooks tag.
func InitFromEnv() error {
	return nil
}

// TriggerKey is a no-op when compiled without testhooks tag.
func TriggerKey(point, key string) {}

// Trigger is a no-op when compiled without testhooks tag.
func Trigger(point string) {}

// IsEnabled returns false for non-testhooks builds.
func IsEnabled() bool {
	return false
}
