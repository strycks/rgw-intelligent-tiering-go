package wait

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// U-B-09: Fake listing: target reached → SETTLED; no change within the window → STALLED; over the timeout → TIMEOUT; total differs from N → error
func TestUB09_WaitSettledConditions(t *testing.T) {
	t0 := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	const expectedN int64 = 100
	const targetClass = "GLACIER"
	quietWindow := 10 * time.Minute
	timeout := 60 * time.Minute

	// 1. Total count mismatch -> error fail-closed
	sMismatch := &ListingSample{
		Total:   99, // != 100
		Classes: map[string]int64{"STANDARD": 99},
	}
	state := NewWaitState(t0)
	_, _, err := state.CheckSample(sMismatch, "settled", targetClass, expectedN, quietWindow, timeout, t0)
	if err == nil {
		t.Fatalf("expected error on total objects mismatch, got nil")
	}
	if !strings.Contains(err.Error(), "listing total objects 99 != expected 100") {
		t.Errorf("expected error message mentioning mismatch, got: %v", err)
	}

	// 2. Target reached -> SETTLED
	sSettled := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"GLACIER": 100},
	}
	state2 := NewWaitState(t0)
	status, complete, err := state2.CheckSample(sSettled, "settled", targetClass, expectedN, quietWindow, timeout, t0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !complete || status != "SETTLED" {
		t.Errorf("expected SETTLED complete, got status=%q complete=%v", status, complete)
	}

	// 3. Stalled: no change in class distribution for >= quietWindow
	state3 := NewWaitState(t0)
	sPending := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"COLD": 50, "STANDARD": 50},
	}
	// First sample at t0 records baseline
	status, complete, err = state3.CheckSample(sPending, "settled", targetClass, expectedN, quietWindow, timeout, t0)
	if complete || err != nil {
		t.Fatalf("expected ongoing wait at t0")
	}
	// Next sample at t0 + 11 minutes (exceeds quietWindow 10m) with same distribution -> STALLED
	status, complete, err = state3.CheckSample(sPending, "settled", targetClass, expectedN, quietWindow, timeout, t0.Add(11*time.Minute))
	if complete {
		t.Errorf("expected not complete on stalled")
	}
	var condErr *WaitConditionError
	if !errors.As(err, &condErr) || condErr.Status != "STALLED" || condErr.ExitCode() != 3 {
		t.Errorf("expected WaitConditionError STALLED exit code 3, got: %v", err)
	}

	// 4. Timeout: exceeded timeout
	state4 := NewWaitState(t0)
	// Sample changing at 50m, but total time reaches 61m
	sChanging := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"COLD": 60, "STANDARD": 40},
	}
	_, _, _ = state4.CheckSample(sChanging, "settled", targetClass, expectedN, quietWindow, timeout, t0.Add(50*time.Minute))
	status, complete, err = state4.CheckSample(sChanging, "settled", targetClass, expectedN, quietWindow, timeout, t0.Add(61*time.Minute))
	if !errors.As(err, &condErr) || condErr.Status != "TIMEOUT" || condErr.ExitCode() != 3 {
		t.Errorf("expected WaitConditionError TIMEOUT exit code 3, got: %v", err)
	}
}

// U-B-10: quiet: distribution changes then stays still for the whole window → QUIET
func TestUB10_WaitQuietCondition(t *testing.T) {
	t0 := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	const expectedN int64 = 100
	quietWindow := 5 * time.Minute
	timeout := 30 * time.Minute

	state := NewWaitState(t0)

	// Sample 1 at t0: COLD 90, GLACIER 10
	s1 := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"COLD": 90, "GLACIER": 10},
	}
	_, complete, err := state.CheckSample(s1, "quiet", "", expectedN, quietWindow, timeout, t0)
	if complete || err != nil {
		t.Fatalf("unexpected complete at t0")
	}

	// Sample 2 at t0 + 2m: Distribution changed to COLD 80, GLACIER 20 (promotion happening)
	s2 := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"COLD": 80, "GLACIER": 20},
	}
	_, complete, err = state.CheckSample(s2, "quiet", "", expectedN, quietWindow, timeout, t0.Add(2*time.Minute))
	if complete || err != nil {
		t.Fatalf("unexpected complete at t0+2m")
	}

	// Sample 3 at t0 + 4m: Same distribution, but quietWindow (5m) not yet satisfied (only 2m passed since change)
	_, complete, err = state.CheckSample(s2, "quiet", "", expectedN, quietWindow, timeout, t0.Add(4*time.Minute))
	if complete || err != nil {
		t.Fatalf("unexpected complete at t0+4m")
	}

	// Sample 4 at t0 + 7.5m: Still same distribution, 5.5m passed since change at t0+2m >= quietWindow (5m) -> QUIET!
	status, complete, err := state.CheckSample(s2, "quiet", "", expectedN, quietWindow, timeout, t0.Add(7*time.Minute+30*time.Second))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !complete || status != "QUIET" {
		t.Errorf("expected QUIET complete, got status=%q complete=%v", status, complete)
	}
}
