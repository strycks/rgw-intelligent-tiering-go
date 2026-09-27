// Purpose: Unit tests for test hooks parsing and stub behavior (U-HOOK-01).
// Spec reference: PLAN_v1.md §21.1 (U-HOOK-01), §21.3.
// Key Invariant: Valid specs parse correctly, invalid specs reject, stub is no-op.
// Boundary: In-process unit test.

//go:build !testhooks

package testhooks

import (
	"os"
	"testing"
)

func TestU_HOOK_01_Stub(t *testing.T) {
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
}
