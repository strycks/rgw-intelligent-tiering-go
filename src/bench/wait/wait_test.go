// SPDX-License-Identifier: LGPL-2.1-or-later

package wait

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/runner"
)

type mockSampler struct {
	sampleFunc func(ctx context.Context) (*ListingSample, error)
}

func (m *mockSampler) Sample(ctx context.Context) (*ListingSample, error) {
	return m.sampleFunc(ctx)
}

// U-09: settle: fake sampler reaches the target → SETTLED;
// still for ≥ stall_window_s → STALLED exit 3;
// sampler hangs past the deadline → TIMEOUT exit 3;
// total ≠ N → FAILED exit 1;
// N comes from the manifest (config object_count differs from the manifest, the test follows the manifest);
// manifest missing n_observed → error, no phase is written.
func TestU09_WaitSettledConditions(t *testing.T) {
	t0 := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	const nObserved int64 = 100
	const targetClass = "GLACIER"
	stallWindow := 10 * time.Minute
	timeout := 60 * time.Minute

	// 1. Total count mismatch -> FAILED exit 1 (regular error)
	sMismatch := &ListingSample{
		Total:   99, // != 100
		Classes: map[string]int64{"STANDARD": 99},
	}
	state := NewWaitState(t0)
	status, complete, err := state.CheckSample(sMismatch, "settle", targetClass, nObserved, stallWindow, timeout, t0)
	if err == nil {
		t.Fatalf("expected error on total objects mismatch, got nil")
	}
	if status != "FAILED" || complete {
		t.Errorf("expected status FAILED and complete=false, got status=%q complete=%v", status, complete)
	}
	var condErr *WaitConditionError
	if errors.As(err, &condErr) {
		t.Errorf("total mismatch should be a regular runtime error, not WaitConditionError")
	}
	if !strings.Contains(err.Error(), "listing total objects 99 != expected n_observed 100") {
		t.Errorf("expected error message mentioning n_observed mismatch, got: %v", err)
	}

	// 2. Target reached -> SETTLED exit 0
	sSettled := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"GLACIER": 100},
	}
	state2 := NewWaitState(t0)
	status, complete, err = state2.CheckSample(sSettled, "settle", targetClass, nObserved, stallWindow, timeout, t0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !complete || status != "SETTLED" {
		t.Errorf("expected SETTLED complete, got status=%q complete=%v", status, complete)
	}

	// 3. Stalled: no change in class distribution for >= stallWindow -> STALLED exit 3
	state3 := NewWaitState(t0)
	sPending := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"COLD": 50, "STANDARD": 50},
	}
	status, complete, err = state3.CheckSample(sPending, "settle", targetClass, nObserved, stallWindow, timeout, t0)
	if complete || err != nil {
		t.Fatalf("expected ongoing wait at t0")
	}
	status, complete, err = state3.CheckSample(sPending, "settle", targetClass, nObserved, stallWindow, timeout, t0.Add(11*time.Minute))
	if complete {
		t.Errorf("expected not complete on stalled")
	}
	if !errors.As(err, &condErr) || condErr.Status != "STALLED" || condErr.ExitCode() != 3 {
		t.Errorf("expected WaitConditionError STALLED exit code 3, got status=%v err=%v", status, err)
	}

	// 4. Timeout: exceeded timeout -> TIMEOUT exit 3
	state4 := NewWaitState(t0)
	sChanging := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"COLD": 60, "STANDARD": 40},
	}
	_, _, _ = state4.CheckSample(sChanging, "settle", targetClass, nObserved, stallWindow, timeout, t0.Add(50*time.Minute))
	status, complete, err = state4.CheckSample(sChanging, "settle", targetClass, nObserved, stallWindow, timeout, t0.Add(61*time.Minute))
	if !errors.As(err, &condErr) || condErr.Status != "TIMEOUT" || condErr.ExitCode() != 3 {
		t.Errorf("expected WaitConditionError TIMEOUT exit code 3, got status=%v err=%v", status, err)
	}

	// 5. RunWait with manifest checks:
	// 5a. Missing manifest / missing n_observed -> error, NO phase recorded
	tmpDir := t.TempDir()
	r := runner.NewRunner(tmpDir)
	rec := phases.NewRecorder(tmpDir)
	cfg := &config.Config{
		Bucket:             "test-bucket",
		TargetStorageClass: "GLACIER",
		ObjectCount:        999, // config object_count differs
		SettleTimeoutS:     5,
		ResettleTimeoutS:   5,
		StallWindowS:       2,
		ListIntervalS:      1,
	}

	dummySampler := &mockSampler{
		sampleFunc: func(ctx context.Context) (*ListingSample, error) {
			return &ListingSample{Total: 100, Classes: map[string]int64{"GLACIER": 100}}, nil
		},
	}

	err = RunWait(context.Background(), cfg, tmpDir, r, rec, dummySampler, "settle")
	if err == nil {
		t.Fatalf("expected error when manifest is missing")
	}
	phasesPath := filepath.Join(tmpDir, "phases.jsonl")
	if _, statErr := os.Stat(phasesPath); !os.IsNotExist(statErr) {
		t.Errorf("expected phases.jsonl NOT to exist when n_observed missing, got stat err: %v", statErr)
	}

	// 5b. Manifest has n_observed = 200, but cfg.ObjectCount = 999.
	// Sampler returns 200 items in GLACIER. RunWait must succeed with SETTLED following manifest.
	manifestData := map[string]any{
		"run_id":     "run-u09",
		"n_observed": int64(200),
	}
	mBytes, _ := json.Marshal(manifestData)
	_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mBytes, 0o644)

	nObservedSampler := &mockSampler{
		sampleFunc: func(ctx context.Context) (*ListingSample, error) {
			return &ListingSample{Total: 200, Classes: map[string]int64{"GLACIER": 200}}, nil
		},
	}
	err = RunWait(context.Background(), cfg, tmpDir, r, rec, nObservedSampler, "settle")
	if err != nil {
		t.Fatalf("expected RunWait to succeed following manifest n_observed, got: %v", err)
	}
	evs, err := phases.ReadAll(phasesPath)
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}
	start, end, status, found := phases.GetLastPhaseBounds(evs, "settle")
	if !found {
		t.Fatalf("expected settle phase bounds, found=false")
	}
	if status != "SETTLED" {
		t.Errorf("expected SETTLED status in phases.jsonl, got %q", status)
	}
	if !start.Before(end) && !start.Equal(end) {
		t.Errorf("expected start <= end, got start=%v end=%v", start, end)
	}

	// 5c. Sampler hanging past deadline -> TIMEOUT exit 3
	tmpDirTimeout := t.TempDir()
	rTimeout := runner.NewRunner(tmpDirTimeout)
	recTimeout := phases.NewRecorder(tmpDirTimeout)
	_ = os.WriteFile(filepath.Join(tmpDirTimeout, "manifest.json"), mBytes, 0o644)
	cfgTimeout := &config.Config{
		Bucket:             "test-bucket",
		TargetStorageClass: "GLACIER",
		ObjectCount:        200,
		SettleTimeoutS:     1, // 1s timeout
		ResettleTimeoutS:   1,
		StallWindowS:       2,
		ListIntervalS:      1,
	}
	hangingSampler := &mockSampler{
		sampleFunc: func(ctx context.Context) (*ListingSample, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	err = RunWait(context.Background(), cfgTimeout, tmpDirTimeout, rTimeout, recTimeout, hangingSampler, "settle")
	if !errors.As(err, &condErr) || condErr.Status != "TIMEOUT" || condErr.ExitCode() != 3 {
		t.Fatalf("expected TIMEOUT WaitConditionError with exit code 3, got: %v", err)
	}
	evsT, err := phases.ReadAll(filepath.Join(tmpDirTimeout, "phases.jsonl"))
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}
	_, _, statusT, foundT := phases.GetLastPhaseBounds(evsT, "settle")
	if !foundT {
		t.Fatalf("expected settle bounds for timeout, found=false")
	}
	if statusT != "TIMEOUT" {
		t.Errorf("expected end status TIMEOUT in phases.jsonl, got %q", statusT)
	}

	// 6. FIX_v2 / FIX_v3: Sampler returns a sample at full target with nil error after the deadline (fake clock) → TIMEOUT, exit 3, the listing line is still written
	t.Run("sampler_target_after_deadline_times_out", func(t *testing.T) {
		for _, baseTime := range []time.Time{
			time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
		} {
			t.Run(fmt.Sprintf("year_%d", baseTime.Year()), func(t *testing.T) {
				tmpDir := t.TempDir()
				r := runner.NewRunner(tmpDir)
				rec := phases.NewRecorder(tmpDir)

				manifestData := map[string]any{"n_observed": int64(100)}
				mBytes, _ := json.Marshal(manifestData)
				_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mBytes, 0o644)

				cfg := &config.Config{
					Bucket:             "test-bucket",
					TargetStorageClass: "GLACIER",
					ObjectCount:        100,
					SettleTimeoutS:     10, // timeout = 10s
					StallWindowS:       5,
					ListIntervalS:      1,
				}

				var curTime time.Time
				curTime = baseTime
				SetNowFunc(func() time.Time { return curTime })
				defer SetNowFunc(nil)

				sampler := &mockSampler{
					sampleFunc: func(ctx context.Context) (*ListingSample, error) {
						// During sample execution, fake clock advances past deadline (e.g. 15s)
						curTime = curTime.Add(15 * time.Second)
						return &ListingSample{Total: 100, Classes: map[string]int64{"GLACIER": 100}}, nil
					},
				}

				err := RunWait(context.Background(), cfg, tmpDir, r, rec, sampler, "settle")
				if err == nil {
					t.Fatalf("expected TIMEOUT error, got nil")
				}
				var condErr *WaitConditionError
				if !errors.As(err, &condErr) || condErr.Status != "TIMEOUT" || condErr.ExitCode() != 3 {
					t.Fatalf("expected WaitConditionError TIMEOUT with exit code 3, got: %v", err)
				}

				// Listing line MUST still be written
				listingPath := filepath.Join(tmpDir, "wait", "settle", "listing.jsonl")
				lines, readErr := os.ReadFile(listingPath)
				if readErr != nil || len(strings.TrimSpace(string(lines))) == 0 {
					t.Fatalf("expected listing sample to be written to listing.jsonl despite timeout: %v", readErr)
				}
			})
		}
	})

	// 7. FIX_v2 / FIX_v3: Slow sampler: fake clock advances stall_window_s during listing, distribution unchanged → STALLED right at that evaluation
	t.Run("slow_sampler_stalls_immediately_using_time_after_listing", func(t *testing.T) {
		for _, baseTime := range []time.Time{
			time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
		} {
			t.Run(fmt.Sprintf("year_%d", baseTime.Year()), func(t *testing.T) {
				tmpDir := t.TempDir()
				r := runner.NewRunner(tmpDir)
				rec := phases.NewRecorder(tmpDir)

				manifestData := map[string]any{"n_observed": int64(100)}
				mBytes, _ := json.Marshal(manifestData)
				_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mBytes, 0o644)

				cfg := &config.Config{
					Bucket:             "test-bucket",
					TargetStorageClass: "GLACIER",
					ObjectCount:        100,
					SettleTimeoutS:     60,
					StallWindowS:       10, // stallWindow 10s
					ListIntervalS:      1,
				}

				var curTime time.Time
				curTime = baseTime
				SetNowFunc(func() time.Time { return curTime })
				defer SetNowFunc(nil)

				callCount := 0
				sampler := &mockSampler{
					sampleFunc: func(ctx context.Context) (*ListingSample, error) {
						callCount++
						if callCount > 1 {
							// Second sample took 10s
							curTime = curTime.Add(10 * time.Second)
						}
						// Same distribution: STANDARD 100 (target GLACIER is 0)
						return &ListingSample{Total: 100, Classes: map[string]int64{"STANDARD": 100}}, nil
					},
				}

				err := RunWait(context.Background(), cfg, tmpDir, r, rec, sampler, "settle")
				if err == nil {
					t.Fatalf("expected STALLED error, got nil")
				}
				var condErr *WaitConditionError
				if !errors.As(err, &condErr) || condErr.Status != "STALLED" || condErr.ExitCode() != 3 {
					t.Fatalf("expected WaitConditionError STALLED with exit code 3, got: %v", err)
				}
			})
		}
	})

	// 8. FIX_v2: Phase end target is not writable in the SETTLED branch → exit 1, does not return success
	t.Run("phase_end_unwritable_on_settled", func(t *testing.T) {
		tmpDir := t.TempDir()
		r := runner.NewRunner(tmpDir)
		rec := phases.NewRecorder(tmpDir)

		manifestData := map[string]any{"n_observed": int64(100)}
		mBytes, _ := json.Marshal(manifestData)
		_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mBytes, 0o644)

		cfg := &config.Config{
			Bucket:             "test-bucket",
			TargetStorageClass: "GLACIER",
			ObjectCount:        100,
			SettleTimeoutS:     10,
			StallWindowS:       5,
			ListIntervalS:      1,
		}

		phasesPath := filepath.Join(tmpDir, "phases.jsonl")
		sampler := &mockSampler{
			sampleFunc: func(ctx context.Context) (*ListingSample, error) {
				// Make phases.jsonl a directory during sample execution so EndPhase fails
				_ = os.Remove(phasesPath)
				if err := os.MkdirAll(phasesPath, 0o755); err != nil {
					return nil, err
				}
				return &ListingSample{Total: 100, Classes: map[string]int64{"GLACIER": 100}}, nil
			},
		}

		err := RunWait(context.Background(), cfg, tmpDir, r, rec, sampler, "settle")
		if err == nil {
			t.Fatalf("expected error when phase end cannot be written on SETTLED, got nil")
		}
		var condErr *WaitConditionError
		if errors.As(err, &condErr) {
			t.Errorf("error must NOT be WaitConditionError (must be runtime error exit 1), got %v", condErr)
		}
	})
}

// U-10: resettle: sequence full N → fewer (promotion) → full N → SETTLED only at the full N that follows a drop;
// always full N throughout stall_window_s → NO_PROMOTION exit 3.
func TestU10_WaitResettleConditions(t *testing.T) {
	t0 := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	const nObserved int64 = 100
	const targetClass = "GLACIER"
	stallWindow := 5 * time.Minute
	timeout := 30 * time.Minute

	// Sequence 1: Full N -> Missing (promotion) -> Full N -> SETTLED
	state := NewWaitState(t0)

	// Step 1: Initial sample at t0: Full N at GLACIER
	s1 := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"GLACIER": 100},
	}
	status, complete, err := state.CheckSample(s1, "resettle", targetClass, nObserved, stallWindow, timeout, t0)
	if err != nil {
		t.Fatalf("unexpected error at t0: %v", err)
	}
	if complete || status != "" {
		t.Fatalf("resettle should NOT complete on first sample with full N before promotion, got complete=%v status=%q", complete, status)
	}
	if state.SeenPromotion {
		t.Errorf("expected SeenPromotion=false after initial full N sample")
	}

	// Step 2: Sample at t0 + 1m: Promotion occurred (GLACIER 80, STANDARD 20 < 100)
	s2 := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"GLACIER": 80, "STANDARD": 20},
	}
	status, complete, err = state.CheckSample(s2, "resettle", targetClass, nObserved, stallWindow, timeout, t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("unexpected error at t0+1m: %v", err)
	}
	if complete || status != "" {
		t.Fatalf("resettle should not complete during promotion, got complete=%v status=%q", complete, status)
	}
	if !state.SeenPromotion {
		t.Errorf("expected SeenPromotion=true after targetCount < nObserved")
	}

	// Step 3: Sample at t0 + 2m: Full N back at GLACIER -> SETTLED!
	s3 := &ListingSample{
		Total:   100,
		Classes: map[string]int64{"GLACIER": 100},
	}
	status, complete, err = state.CheckSample(s3, "resettle", targetClass, nObserved, stallWindow, timeout, t0.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("unexpected error at t0+2m: %v", err)
	}
	if !complete || status != "SETTLED" {
		t.Fatalf("expected SETTLED on full N after promotion, got complete=%v status=%q", complete, status)
	}

	// Sequence 2: Always full N throughout stall_window_s -> NO_PROMOTION exit 3
	state2 := NewWaitState(t0)
	_, complete, err = state2.CheckSample(s1, "resettle", targetClass, nObserved, stallWindow, timeout, t0)
	if complete || err != nil {
		t.Fatalf("unexpected state at t0")
	}
	// Check at t0 + 6m (exceeds stallWindow 5m) with all listings remaining at target
	status, complete, err = state2.CheckSample(s1, "resettle", targetClass, nObserved, stallWindow, timeout, t0.Add(6*time.Minute))
	if complete {
		t.Errorf("expected complete=false for NO_PROMOTION")
	}
	var condErr *WaitConditionError
	if !errors.As(err, &condErr) || condErr.Status != "NO_PROMOTION" || condErr.ExitCode() != 3 {
		t.Fatalf("expected WaitConditionError NO_PROMOTION exit code 3, got status=%v err=%v", status, err)
	}

	// Sequence 3: Promotion occurred (GLACIER 80), but stalled without reaching target -> STALLED exit 3
	state3 := NewWaitState(t0)
	_, _, _ = state3.CheckSample(s2, "resettle", targetClass, nObserved, stallWindow, timeout, t0)
	// Check at t0 + 6m with same distribution
	status, complete, err = state3.CheckSample(s2, "resettle", targetClass, nObserved, stallWindow, timeout, t0.Add(6*time.Minute))
	if complete {
		t.Errorf("expected complete=false for STALLED")
	}
	if !errors.As(err, &condErr) || condErr.Status != "STALLED" || condErr.ExitCode() != 3 {
		t.Fatalf("expected WaitConditionError STALLED exit code 3, got status=%v err=%v", status, err)
	}
}

// U-11: Cancel the context while the sampler is running (sampler blocks until ctx is done then returns a fake SDK error)
// → phase end INTERRUPTED, exit 1;
// rerun the same phase → new start, ends SETTLED, GetLastPhaseBounds returns the new pair.
func TestU11_WaitInterruptedAndRerun(t *testing.T) {
	tmpDir := t.TempDir()
	r := runner.NewRunner(tmpDir)
	rec := phases.NewRecorder(tmpDir)

	manifestData := map[string]any{
		"run_id":     "run-u11",
		"n_observed": int64(50),
	}
	mBytes, _ := json.Marshal(manifestData)
	_ = os.WriteFile(filepath.Join(tmpDir, "manifest.json"), mBytes, 0o644)

	cfg := &config.Config{
		Bucket:             "test-bucket",
		TargetStorageClass: "GLACIER",
		ObjectCount:        50,
		SettleTimeoutS:     10,
		ResettleTimeoutS:   10,
		StallWindowS:       5,
		ListIntervalS:      1,
	}

	// Step 1: Cancel context while sampler is running
	ctx, cancel := context.WithCancel(context.Background())
	samplerStarted := make(chan struct{})

	blockingSampler := &mockSampler{
		sampleFunc: func(sCtx context.Context) (*ListingSample, error) {
			select {
			case <-samplerStarted:
			default:
				close(samplerStarted)
			}
			<-sCtx.Done()
			return nil, errors.New("simulated aws sdk request canceled")
		},
	}

	go func() {
		<-samplerStarted
		// Give RunWait a moment to be inside blocking sampler call
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	err := RunWait(ctx, cfg, tmpDir, r, rec, blockingSampler, "resettle")
	if err == nil {
		t.Fatalf("expected error from canceled wait, got nil")
	}
	var condErr *WaitConditionError
	if errors.As(err, &condErr) {
		t.Errorf("canceled wait should not be WaitConditionError, got %v", condErr)
	}

	// Verify phases.jsonl has INTERRUPTED for resettle
	phasesPath := filepath.Join(tmpDir, "phases.jsonl")
	evs, err := phases.ReadAll(phasesPath)
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}
	if len(evs) < 2 {
		t.Fatalf("expected at least 2 events in phases.jsonl, got %d", len(evs))
	}
	lastEv := evs[len(evs)-1]
	if lastEv.Event != "end" || lastEv.Phase != "resettle" || lastEv.Status != "INTERRUPTED" {
		t.Errorf("expected last event end INTERRUPTED, got %+v", lastEv)
	}

	// Step 2: Rerun same phase on same runDir -> new start, ends SETTLED
	var callIdx int
	rerunSampler := &mockSampler{
		sampleFunc: func(sCtx context.Context) (*ListingSample, error) {
			callIdx++
			if callIdx == 1 {
				// Initial sample has promotion: 40 at GLACIER, 10 at STANDARD (< 50)
				return &ListingSample{Total: 50, Classes: map[string]int64{"GLACIER": 40, "STANDARD": 10}}, nil
			}
			// Second sample settles back to target: 50 at GLACIER
			return &ListingSample{Total: 50, Classes: map[string]int64{"GLACIER": 50}}, nil
		},
	}

	errRerun := RunWait(context.Background(), cfg, tmpDir, r, rec, rerunSampler, "resettle")
	if errRerun != nil {
		t.Fatalf("expected rerun to succeed, got: %v", errRerun)
	}

	// Step 3: GetLastPhaseBounds must return the new pair!
	evs2, err := phases.ReadAll(phasesPath)
	if err != nil {
		t.Fatalf("failed to read phases: %v", err)
	}
	startTs, endTs, status2, found := phases.GetLastPhaseBounds(evs2, "resettle")
	if !found {
		t.Fatalf("expected found=true from GetLastPhaseBounds, found=false")
	}
	if status2 != "SETTLED" {
		t.Errorf("expected end status SETTLED, got %q", status2)
	}
	if !startTs.Before(endTs) && !startTs.Equal(endTs) {
		t.Errorf("expected start <= end, got start=%v end=%v", startTs, endTs)
	}
	if !startTs.After(lastEv.Ts) && !startTs.Equal(lastEv.Ts) {
		t.Errorf("expected new startTs (%v) >= interrupted end.Ts (%v)", startTs, lastEv.Ts)
	}

	// Step 4: FIX_v2: Sampler cancels the parent context then returns a sample at full target with nil error → INTERRUPTED, exit 1, the listing line is still written
	t.Run("sampler_cancels_parent_ctx_then_returns_target_sample", func(t *testing.T) {
		dir := t.TempDir()
		r4 := runner.NewRunner(dir)
		rec4 := phases.NewRecorder(dir)

		_ = os.WriteFile(filepath.Join(dir, "manifest.json"), mBytes, 0o644)

		parentCtx, cancelParent := context.WithCancel(context.Background())
		sampler := &mockSampler{
			sampleFunc: func(ctx context.Context) (*ListingSample, error) {
				cancelParent()
				return &ListingSample{Total: 50, Classes: map[string]int64{"GLACIER": 50}}, nil
			},
		}

		err := RunWait(parentCtx, cfg, dir, r4, rec4, sampler, "settle")
		if err == nil {
			t.Fatalf("expected INTERRUPTED error, got nil")
		}
		var condErr *WaitConditionError
		if errors.As(err, &condErr) {
			t.Errorf("expected runtime error (exit 1), not WaitConditionError: %v", err)
		}

		// Listing line MUST still be written!
		listingPath := filepath.Join(dir, "wait", "settle", "listing.jsonl")
		lines, readErr := os.ReadFile(listingPath)
		if readErr != nil || len(strings.TrimSpace(string(lines))) == 0 {
			t.Fatalf("expected listing sample to be written to listing.jsonl despite interruption: %v", readErr)
		}

		// Phase end in phases.jsonl must have status INTERRUPTED
		records, phasesErr := phases.ReadAll(filepath.Join(dir, "phases.jsonl"))
		if phasesErr != nil {
			t.Fatal(phasesErr)
		}
		foundInterrupted := false
		for _, pr := range records {
			if pr.Phase == "settle" && pr.Event == "end" && pr.Status == "INTERRUPTED" {
				foundInterrupted = true
			}
		}
		if !foundInterrupted {
			t.Errorf("expected phase end INTERRUPTED in phases.jsonl, got: %+v", records)
		}
	})
}
