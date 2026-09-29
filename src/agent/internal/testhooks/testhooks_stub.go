// Purpose: No-op stub for test hooks when compiled without testhooks build tag.
// Spec reference: PLAN_v1.md §21.3.
// Key Invariant: In production builds, test hooks are compiled out completely and have zero overhead.
// Boundary: In-process test execution hook stub.

//go:build !testhooks

package testhooks

import (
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
)

var ErrInvalidHook = errors.New("invalid test hook specification")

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

// Trigger is a no-op when compiled without testhooks tag.
func Trigger(point string) {}

// IsEnabled returns false for non-testhooks builds.
func IsEnabled() bool {
	return false
}
