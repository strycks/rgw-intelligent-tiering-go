// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for test hooks parsing under testhooks build tag.
// Spec reference: PLAN_v1.md section 21.1 (U-HOOK-01), section 21.3.
// Key Invariant: Strict syntax enforcement for test hook specifications.
// Boundary: In-process unit test.

//go:build testhooks

package testhooks

import (
	"errors"
	"os"
	"path/filepath"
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
// Assert: first 2 are valid; last is ErrInvalidHook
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

// U-HOOK-03: Filter hook by key hex: parse, config error, TriggerKey triggers only target key and once per FIX_v1 section 5.5, section 6.2.
func TestU_HOOK_03(t *testing.T) {
	// (a) ParseKeyFilterHex with "", "6b31", "6B31", "6b3", "zz"
	k, set, err := ParseKeyFilterHex("")
	if err != nil || set || k != "" {
		t.Fatalf("expected (\"\", false, nil), got (%q, %v, %v)", k, set, err)
	}

	k, set, err = ParseKeyFilterHex("6b31")
	if err != nil || !set || k != "k1" {
		t.Fatalf("expected (\"k1\", true, nil), got (%q, %v, %v)", k, set, err)
	}

	k, set, err = ParseKeyFilterHex("6B31")
	if err != nil || !set || k != "k1" {
		t.Fatalf("expected (\"k1\", true, nil), got (%q, %v, %v)", k, set, err)
	}

	_, _, err = ParseKeyFilterHex("6b3")
	if !errors.Is(err, ErrInvalidHook) {
		t.Fatalf("expected ErrInvalidHook for odd length, got %v", err)
	}

	_, _, err = ParseKeyFilterHex("zz")
	if !errors.Is(err, ErrInvalidHook) {
		t.Fatalf("expected ErrInvalidHook for invalid hex, got %v", err)
	}

	// (b) InitFromEnv (using t.Setenv)
	// Case 1: empty hook + filter "6b31"
	t.Setenv(EnvVar, "")
	t.Setenv(KeyFilterEnvVar, "6b31")
	err = InitFromEnv()
	if !errors.Is(err, ErrInvalidHook) {
		t.Fatalf("expected ErrInvalidHook when filter set without hook, got %v", err)
	}

	// Case 2: hook after_cas1:exit + filter "6b31"
	t.Setenv(EnvVar, "after_cas1:exit")
	t.Setenv(KeyFilterEnvVar, "6b31")
	err = InitFromEnv()
	if !errors.Is(err, ErrInvalidHook) {
		t.Fatalf("expected ErrInvalidHook when filter set for after_cas1, got %v", err)
	}

	// Case 3: hook gc_after_counters:pause:<tmp>/p + filter "6b31"
	tmpDir := t.TempDir()
	pPath := filepath.Join(tmpDir, "p")
	pReached := pPath + ".reached"

	t.Setenv(EnvVar, "gc_after_counters:pause:"+pPath)
	t.Setenv(KeyFilterEnvVar, "6b31")
	err = InitFromEnv()
	if err != nil {
		t.Fatalf("expected nil error for valid gc_after_counters hook with filter, got %v", err)
	}

	// (c) After valid init in (b), file <tmp>/p does not exist
	// 1. TriggerKey with "k2" (mismatched key)
	TriggerKey(PointGCAfterCounters, "k2")
	if _, err := os.Stat(pReached); !os.IsNotExist(err) {
		t.Fatalf("expected %s not to exist after mismatched key k2", pReached)
	}

	// 2. TriggerKey with "k1" (matching key)
	TriggerKey(PointGCAfterCounters, "k1")
	if _, err := os.Stat(pReached); err != nil {
		t.Fatalf("expected %s to exist after matching key k1, err=%v", pReached, err)
	}

	// 3. Remove .reached and TriggerKey with "k1" again (should not trigger a second time)
	if err := os.Remove(pReached); err != nil {
		t.Fatalf("failed to remove %s: %v", pReached, err)
	}
	TriggerKey(PointGCAfterCounters, "k1")
	if _, err := os.Stat(pReached); !os.IsNotExist(err) {
		t.Fatalf("expected %s not to be recreated on second trigger of k1", pReached)
	}
}

// U-HOOK-04: Key filter with whitespace rejected in testhooks build; InitFromEnv errors and does not enable hook.
func TestU_HOOK_04(t *testing.T) {
	bad := []string{" ", "\t\n", " 6b31", "6b31 ", "6b 31", "\n6b31"}
	// (a) ParseKeyFilterHex with all bad strings
	for _, s := range bad {
		k, set, err := ParseKeyFilterHex(s)
		if !errors.Is(err, ErrInvalidHook) || set || k != "" {
			t.Fatalf("expected ErrInvalidHook, set=false, key=\"\" for %q, got (%q, %v, %v)", s, k, set, err)
		}
	}

	// (b) Reset state
	t.Setenv(EnvVar, "")
	t.Setenv(KeyFilterEnvVar, "")
	if err := InitFromEnv(); err != nil {
		t.Fatalf("expected nil on reset, got %v", err)
	}

	tmpDir := t.TempDir()
	pPath := filepath.Join(tmpDir, "p")
	pReached := pPath + ".reached"

	for _, f := range []string{" ", "\t\n"} {
		t.Setenv(EnvVar, "gc_after_counters:pause:"+pPath)
		t.Setenv(KeyFilterEnvVar, f)
		err := InitFromEnv()
		if !errors.Is(err, ErrInvalidHook) {
			t.Fatalf("expected ErrInvalidHook for filter %q, got %v", f, err)
		}
		if IsEnabled() {
			t.Fatalf("expected IsEnabled()==false for filter %q", f)
		}
		TriggerKey(PointGCAfterCounters, "k9")
		if _, err := os.Stat(pReached); !os.IsNotExist(err) {
			t.Fatalf("expected %s not to exist after TriggerKey with invalid filter %q", pReached, f)
		}
	}
}
