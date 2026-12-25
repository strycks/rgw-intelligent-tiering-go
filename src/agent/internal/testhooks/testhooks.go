// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Crash injection and pause test hooks for concurrency and crash-recovery verification.
// Spec reference: PLAN_v1.md section 21.3; docs/PLANS/gc/FIX_v1.md section 5.5; docs/PLANS/gc/FIX_v2.md §5.
// Key Invariant: Triggers at most once for the first matching job in the process; parses env strictly.
// Boundary: In-process test execution hook controller.

//go:build testhooks

package testhooks

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"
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

var (
	ErrInvalidHook = errors.New("invalid test hook specification")

	activePoint  string
	activeAction string
	activeArg    string
	keyFilter    string
	keyFilterSet bool
	hasHook      bool
	triggered    int32
)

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
	case ActionPause:
		if len(parts) != 3 || parts[2] == "" {
			return "", "", "", fmt.Errorf("%w: action 'pause' requires file path argument: %q", ErrInvalidHook, spec)
		}
		arg = parts[2]
	default:
		return "", "", "", fmt.Errorf("%w: unknown action %q", ErrInvalidHook, action)
	}

	return point, action, arg, nil
}

// InitFromEnv parses RGW_TIERING_AGENT_TEST_HOOK and optional RGW_TIERING_AGENT_TEST_HOOK_KEY_HEX.
func InitFromEnv() error {
	spec := os.Getenv(EnvVar)
	keyHex := os.Getenv(KeyFilterEnvVar)

	k, kSet, kErr := ParseKeyFilterHex(keyHex)
	if kErr != nil {
		return kErr
	}

	if spec == "" {
		if kSet {
			return fmt.Errorf("%w: %s specified without %s", ErrInvalidHook, KeyFilterEnvVar, EnvVar)
		}
		hasHook = false
		keyFilterSet = false
		keyFilter = ""
		return nil
	}

	p, a, arg, err := ParseHookSpec(spec)
	if err != nil {
		return err
	}

	if kSet && p != PointGCAfterCounters {
		return fmt.Errorf("%w: %s is only supported for hook point %q, got %q", ErrInvalidHook, KeyFilterEnvVar, PointGCAfterCounters, p)
	}

	activePoint = p
	activeAction = a
	activeArg = arg
	keyFilter = k
	keyFilterSet = kSet
	hasHook = true
	atomic.StoreInt32(&triggered, 0)
	return nil
}

// IsEnabled returns true if a test hook is configured.
func IsEnabled() bool {
	return hasHook
}

// TriggerKey is Trigger for points that support a key filter. When a filter is configured and key
// differs from it, the call is ignored and does not consume the single trigger of the process.
func TriggerKey(point, key string) {
	if keyFilterSet && key != keyFilter {
		return
	}
	Trigger(point)
}

// Trigger executes the hook action if the current point matches and has not triggered before.
func Trigger(point string) {
	if !hasHook || point != activePoint {
		return
	}
	// Trigger only once per process
	if !atomic.CompareAndSwapInt32(&triggered, 0, 1) {
		return
	}

	switch activeAction {
	case ActionExit:
		os.Exit(86)
	case ActionPause:
		// Create <file>.reached
		reachedFile := activeArg + ".reached"
		_ = os.WriteFile(reachedFile, []byte("reached\n"), 0644)

		start := time.Now()
		for {
			if _, err := os.Stat(activeArg); os.IsNotExist(err) {
				// Paused file removed, continue
				return
			}
			if time.Since(start) > 120*time.Second {
				os.Exit(87)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}
