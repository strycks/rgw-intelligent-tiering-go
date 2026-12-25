// SPDX-License-Identifier: LGPL-2.1-or-later

package wait

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/warp"
)

var (
	clockMu sync.RWMutex
	nowFunc = func() time.Time { return time.Now().UTC() }
)

// SetNowFunc allows injecting a fake clock for testing per FIX_v2 §2.5.
func SetNowFunc(fn func() time.Time) {
	clockMu.Lock()
	defer clockMu.Unlock()
	if fn == nil {
		nowFunc = func() time.Time { return time.Now().UTC() }
	} else {
		nowFunc = fn
	}
}

func getNow() time.Time {
	clockMu.RLock()
	defer clockMu.RUnlock()
	return nowFunc()
}

// WaitConditionError represents exit code 3 when condition is not reached (STALLED, TIMEOUT, or NO_PROMOTION).
type WaitConditionError struct {
	Status string
	Msg    string
}

func (e *WaitConditionError) Error() string {
	return e.Msg
}

func (e *WaitConditionError) ExitCode() int {
	return config.ExitCondition // 3
}

type ListingSample struct {
	TsStart time.Time        `json:"ts_start"`
	TsEnd   time.Time        `json:"ts_end"`
	Total   int64            `json:"total"`
	Classes map[string]int64 `json:"classes"`
}

type ListingSampler interface {
	Sample(ctx context.Context) (*ListingSample, error)
}

type DefaultListingSampler struct {
	lister warp.S3Lister
	bucket string
}

func NewDefaultListingSampler(lister warp.S3Lister, bucket string) *DefaultListingSampler {
	return &DefaultListingSampler{lister: lister, bucket: bucket}
}

func (s *DefaultListingSampler) Sample(ctx context.Context) (*ListingSample, error) {
	tsStart := getNow()
	objs, err := s.lister.ListAllObjects(ctx, s.bucket)
	tsEnd := getNow()
	if err != nil {
		return nil, err
	}
	classes := make(map[string]int64)
	for _, o := range objs {
		classes[o.StorageClass]++
	}
	return &ListingSample{
		TsStart: tsStart,
		TsEnd:   tsEnd,
		Total:   int64(len(objs)),
		Classes: classes,
	}, nil
}

// ReadNObserved reads n_observed from manifest.json in runDir.
func ReadNObserved(runDir string) (int64, error) {
	manifestPath := filepath.Join(runDir, "manifest.json")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return 0, fmt.Errorf("failed to read manifest %s: %w", manifestPath, err)
	}
	var m struct {
		NObserved *int64 `json:"n_observed"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return 0, fmt.Errorf("failed to parse manifest %s: %w", manifestPath, err)
	}
	if m.NObserved == nil || *m.NObserved <= 0 {
		return 0, fmt.Errorf("manifest %s missing or non-positive n_observed", manifestPath)
	}
	return *m.NObserved, nil
}

// WaitState tracks state machine progress across samples.
type WaitState struct {
	StartTime       time.Time
	LastChangedTime time.Time
	LastClasses     map[string]int64
	SeenPromotion   bool
}

func NewWaitState(now time.Time) *WaitState {
	return &WaitState{
		StartTime:       now,
		LastChangedTime: now,
	}
}

// CheckSample evaluates a new listing sample against wait conditions.
// Returns (status, isComplete, error).
func (s *WaitState) CheckSample(sample *ListingSample, phase string, targetClass string, nObserved int64, stallWindow, timeout time.Duration, now time.Time) (string, bool, error) {
	if sample.Total != nObserved {
		return "FAILED", false, fmt.Errorf("listing total objects %d != expected n_observed %d (bucket modified outside test)", sample.Total, nObserved)
	}

	classesChanged := false
	if s.LastClasses == nil || !reflect.DeepEqual(s.LastClasses, sample.Classes) {
		classesChanged = true
		s.LastClasses = make(map[string]int64)
		for k, v := range sample.Classes {
			s.LastClasses[k] = v
		}
		s.LastChangedTime = now
	}

	timeSinceChange := now.Sub(s.LastChangedTime)
	timeSinceStart := now.Sub(s.StartTime)
	targetCount := sample.Classes[targetClass]

	if phase == "settle" {
		// 1. Target reached
		if targetCount == nObserved {
			return "SETTLED", true, nil
		}
		// 2. Timeout
		if timeSinceStart >= timeout {
			return "TIMEOUT", false, &WaitConditionError{
				Status: "TIMEOUT",
				Msg:    fmt.Sprintf("wait settle TIMEOUT: exceeded %v", timeout),
			}
		}
		// 3. Stalled: no change for >= stallWindow
		if !classesChanged && timeSinceChange >= stallWindow {
			return "STALLED", false, &WaitConditionError{
				Status: "STALLED",
				Msg:    fmt.Sprintf("wait settle STALLED: no class distribution change for %v", timeSinceChange),
			}
		}
		return "", false, nil
	}

	if phase == "resettle" {
		if targetCount < nObserved {
			s.SeenPromotion = true
		}

		// 1. Target reached after seeing promotion
		if s.SeenPromotion && targetCount == nObserved {
			return "SETTLED", true, nil
		}

		// 2. Timeout
		if timeSinceStart >= timeout {
			return "TIMEOUT", false, &WaitConditionError{
				Status: "TIMEOUT",
				Msg:    fmt.Sprintf("wait resettle TIMEOUT: exceeded %v", timeout),
			}
		}

		// 3. No promotion: all listings remained at target throughout stallWindow
		if !s.SeenPromotion && timeSinceStart >= stallWindow {
			return "NO_PROMOTION", false, &WaitConditionError{
				Status: "NO_PROMOTION",
				Msg:    fmt.Sprintf("wait resettle NO_PROMOTION: all listings remained at target for %v", timeSinceStart),
			}
		}

		// 4. Stalled: promotion happened, but distribution hasn't changed for >= stallWindow
		if s.SeenPromotion && !classesChanged && timeSinceChange >= stallWindow {
			return "STALLED", false, &WaitConditionError{
				Status: "STALLED",
				Msg:    fmt.Sprintf("wait resettle STALLED: no class distribution change for %v", timeSinceChange),
			}
		}

		return "", false, nil
	}

	return "FAILED", false, fmt.Errorf("unknown wait phase: %s", phase)
}

func finishPhase(rec *phases.Recorder, phase, status string, origErr error) error {
	endErr := rec.EndPhase(phase, status)
	if endErr != nil {
		if status == "SETTLED" || origErr == nil {
			return fmt.Errorf("phase %s reached %s but failed to record end: %w", phase, status, endErr)
		}
		var condErr *WaitConditionError
		if errors.As(origErr, &condErr) {
			// Per FIX_v2 §2.0: if origErr was wait condition (exit 3) but phase end fails -> exit 1
			return fmt.Errorf("wait condition %s reached but failed to record phase end (%w): %s", status, endErr, condErr.Msg)
		}
		return errors.Join(origErr, endErr)
	}
	if status == "SETTLED" {
		return nil
	}
	return origErr
}

// RunWait executes the wait loop, logging listing.jsonl in wait/<phase>/.
func RunWait(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, rec *phases.Recorder, sampler ListingSampler, phase string) error {
	if phase != "settle" && phase != "resettle" {
		return fmt.Errorf("invalid wait phase %q, must be settle or resettle", phase)
	}

	// 1. Read n_observed from manifest.json; fail closed before writing phase
	nObserved, err := ReadNObserved(runDir)
	if err != nil {
		return fmt.Errorf("failed to read n_observed from manifest: %w", err)
	}

	var timeout time.Duration
	if phase == "settle" {
		timeout = time.Duration(cfg.SettleTimeoutS) * time.Second
	} else {
		timeout = time.Duration(cfg.ResettleTimeoutS) * time.Second
	}
	stallWindow := time.Duration(cfg.StallWindowS) * time.Second
	listInterval := time.Duration(cfg.ListIntervalS) * time.Second

	startTime := getNow()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := rec.StartPhase(phase); err != nil {
		return err
	}

	waitDir := filepath.Join(runDir, "wait", phase)
	if err := os.MkdirAll(waitDir, 0o755); err != nil {
		return finishPhase(rec, phase, "FAILED", err)
	}

	listingFile, err := os.OpenFile(filepath.Join(waitDir, "listing.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return finishPhase(rec, phase, "FAILED", err)
	}
	defer listingFile.Close()

	state := NewWaitState(startTime)

	// Step-by-step handler per FIX_v2 §2.5
	processSample := func(s *ListingSample, sampleErr error) (done bool, resErr error) {
		// 1. If Sample returns a valid sample, write its line to listing.jsonl first
		if s != nil {
			sBytes, marshalErr := json.Marshal(s)
			if marshalErr != nil {
				return true, finishPhase(rec, phase, "FAILED", fmt.Errorf("failed to marshal listing sample: %w", marshalErr))
			}
			if _, writeErr := listingFile.Write(append(sBytes, '\n')); writeErr != nil {
				return true, finishPhase(rec, phase, "FAILED", fmt.Errorf("failed to write listing sample: %w", writeErr))
			}
		}

		// 2. ctx.Err() != nil (context cha, signal) → INTERRUPTED, exit 1
		if ctx.Err() != nil {
			return true, finishPhase(rec, phase, "INTERRUPTED", ctx.Err())
		}

		// 3. The wait deadline has passed (waitCtx.Err() == DeadlineExceeded or clock ≥ deadline) → TIMEOUT, exit 3
		curNow := getNow()
		if waitCtx.Err() == context.DeadlineExceeded || curNow.Sub(startTime) >= timeout {
			return true, finishPhase(rec, phase, "TIMEOUT", &WaitConditionError{
				Status: "TIMEOUT",
				Msg:    fmt.Sprintf("wait %s TIMEOUT: exceeded %v", phase, timeout),
			})
		}

		// 4. Sample returns an error → FAILED, exit 1
		if sampleErr != nil {
			return true, finishPhase(rec, phase, "FAILED", sampleErr)
		}

		// 5. Only after 1–4 call CheckSample, passing the time after Sample returns
		st, isComplete, checkErr := state.CheckSample(s, phase, cfg.TargetStorageClass, nObserved, stallWindow, timeout, curNow)
		if isComplete {
			return true, finishPhase(rec, phase, st, nil)
		}
		if checkErr != nil {
			return true, finishPhase(rec, phase, st, checkErr)
		}
		return false, nil
	}

	// Perform initial sample immediately
	initialSample, sampleErr := sampler.Sample(waitCtx)
	if finished, err := processSample(initialSample, sampleErr); finished {
		return err
	}

	ticker := time.NewTicker(listInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return finishPhase(rec, phase, "INTERRUPTED", ctx.Err())

		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return finishPhase(rec, phase, "INTERRUPTED", ctx.Err())
			}
			if waitCtx.Err() == context.DeadlineExceeded || getNow().Sub(startTime) >= timeout {
				return finishPhase(rec, phase, "TIMEOUT", &WaitConditionError{
					Status: "TIMEOUT",
					Msg:    fmt.Sprintf("wait %s TIMEOUT: exceeded %v", phase, timeout),
				})
			}
			return finishPhase(rec, phase, "INTERRUPTED", waitCtx.Err())

		case <-ticker.C:
			s, err := sampler.Sample(waitCtx)
			if finished, procErr := processSample(s, err); finished {
				return procErr
			}
		}
	}
}
