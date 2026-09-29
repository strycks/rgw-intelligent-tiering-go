// Purpose: Unit tests for test hooks parsing under testhooks build tag.
// Spec reference: PLAN_v1.md §21.1 (U-HOOK-01), §21.3.
// Key Invariant: Strict syntax enforcement for test hook specifications.
// Boundary: In-process unit test.

//go:build testhooks

package testhooks

import (
	"errors"
	"testing"
)

func TestU_HOOK_01(t *testing.T) {
	// Valid cases
	p, a, arg, err := ParseHookSpec("after_cas_commit:exit")
	if err != nil || p != PointAfterCasCommit || a != ActionExit || arg != "" {
		t.Fatalf("failed to parse valid exit spec: %v", err)
	}

	p, a, arg, err = ParseHookSpec("after_cas1:exit")
	if err != nil || p != PointAfterCas1 || a != ActionExit || arg != "" {
		t.Fatalf("failed to parse valid exit spec: %v", err)
	}

	p, a, arg, err = ParseHookSpec("after_cas1:pause:/tmp/test_file")
	if err != nil || p != PointAfterCas1 || a != ActionPause || arg != "/tmp/test_file" {
		t.Fatalf("failed to parse valid pause spec: %v", err)
	}

	// Invalid cases
	invalidSpecs := []string{
		"bad_point:exit",
		"after_cas1:unknown",
		"after_cas1:pause",              // missing path
		"after_cas1:pause:",             // empty path
		"after_cas_commit:exit:extra",   // unexpected extra argument
		"incomplete",
	}

	for _, spec := range invalidSpecs {
		_, _, _, err := ParseHookSpec(spec)
		if !errors.Is(err, ErrInvalidHook) {
			t.Fatalf("expected ErrInvalidHook for %q, got: %v", spec, err)
		}
	}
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
