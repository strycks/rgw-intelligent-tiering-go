// Purpose: Unit tests for test hooks parsing and stub behavior (U-HOOK-01).
// Spec reference: PLAN_v1.md §21.1 (U-HOOK-01), §21.3.
// Key Invariant: Valid specs parse correctly, invalid specs reject, stub is no-op.
// Boundary: In-process unit test.

//go:build !testhooks

package testhooks

import (
	"errors"
	"os"
	"testing"
)

func TestU_HOOK_01(t *testing.T) {
	// Under default build (no testhooks tag), InitFromEnv is always nil and Trigger is no-op
	os.Setenv("RGW_TIERING_AGENT_TEST_HOOK", "invalid_point_syntax")
	defer os.Unsetenv("RGW_TIERING_AGENT_TEST_HOOK")

	err := InitFromEnv()
	if err != nil {
		t.Fatalf("expected stub InitFromEnv to return nil, got: %v", err)
	}

	// Calling Trigger must not panic or exit
	Trigger(PointAfterCasCommit)
	Trigger(PointAfterCas1)
	Trigger(PointGCAfterCounters)
}

// U-HOOK-02: ParseHookSpec("gc_after_counters:exit"), ("gc_after_counters:pause:/x"), ("gc_after_counter:exit")
// Assert: the first 2 are valid; the last one gives ErrInvalidHook
func TestU_HOOK_02(t *testing.T) {
	point, action, arg, err := ParseHookSpec("gc_after_counters:exit")
	if err != nil || point != PointGCAfterCounters || action != ActionExit || arg != "" {
		t.Fatalf("expected valid exit hook, got point=%q action=%q arg=%q err=%v", point, action, arg, err)
	}

	point, action, arg, err = ParseHookSpec("gc_after_counters:pause:/x")
	if err != nil || point != PointGCAfterCounters || action != ActionPause || arg != "/x" {
		t.Fatalf("expected valid pause hook, got point=%q action=%q arg=%q err=%v", point, action, arg, err)
	}

	_, _, _, err = ParseHookSpec("gc_after_counter:exit")
	if !errors.Is(err, ErrInvalidHook) {
		t.Fatalf("expected ErrInvalidHook, got %v", err)
	}
}
