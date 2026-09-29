// Purpose: Crash injection and pause test hooks for concurrency and crash-recovery verification.
// Spec reference: PLAN_v1.md §21.3.
// Key Invariant: Triggers at most once for the first matching job in the process; parses env strictly.
// Boundary: In-process test execution hook controller.

//go:build testhooks

package testhooks

import (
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

	EnvVar = "RGW_TIERING_AGENT_TEST_HOOK"
)

var (
	ErrInvalidHook = errors.New("invalid test hook specification")

	activePoint  string
	activeAction string
	activeArg    string
	hasHook      bool
	triggered    int32
)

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

// InitFromEnv parses RGW_TIERING_AGENT_TEST_HOOK.
func InitFromEnv() error {
	spec := os.Getenv(EnvVar)
	if spec == "" {
		hasHook = false
		return nil
	}
	p, a, arg, err := ParseHookSpec(spec)
	if err != nil {
		return err
	}
	activePoint = p
	activeAction = a
	activeArg = arg
	hasHook = true
	atomic.StoreInt32(&triggered, 0)
	return nil
}

// IsEnabled returns true if a test hook is configured.
func IsEnabled() bool {
	return hasHook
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
