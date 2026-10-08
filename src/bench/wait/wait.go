package wait

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/strycks/rgw-tiering-bench/config"
	"github.com/strycks/rgw-tiering-bench/phases"
	"github.com/strycks/rgw-tiering-bench/runner"
	"github.com/strycks/rgw-tiering-bench/warp"
)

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
	tsStart := time.Now().UTC()
	objs, err := s.lister.ListAllObjects(ctx, s.bucket)
	tsEnd := time.Now().UTC()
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

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := rec.StartPhase(phase); err != nil {
		return err
	}

	waitDir := filepath.Join(runDir, "wait", phase)
	if err := os.MkdirAll(waitDir, 0o755); err != nil {
		_ = rec.EndPhase(phase, "FAILED")
		return err
	}

	listingFile, err := os.OpenFile(filepath.Join(waitDir, "listing.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		_ = rec.EndPhase(phase, "FAILED")
		return err
	}
	defer listingFile.Close()

	now := time.Now().UTC()
	state := NewWaitState(now)

	// Perform initial sample immediately
	initialSample, err := sampler.Sample(waitCtx)
	if err != nil {
		if ctx.Err() != nil {
			_ = rec.EndPhase(phase, "INTERRUPTED")
			return ctx.Err()
		}
		if waitCtx.Err() == context.DeadlineExceeded {
			_ = rec.EndPhase(phase, "TIMEOUT")
			return &WaitConditionError{
				Status: "TIMEOUT",
				Msg:    fmt.Sprintf("wait %s TIMEOUT: exceeded %v: %v", phase, timeout, err),
			}
		}
		_ = rec.EndPhase(phase, "FAILED")
		return err
	}

	sBytes, err := json.Marshal(initialSample)
	if err != nil {
		_ = rec.EndPhase(phase, "FAILED")
		return err
	}
	if _, err := listingFile.Write(append(sBytes, '\n')); err != nil {
		_ = rec.EndPhase(phase, "FAILED")
		return err
	}

	st, done, checkErr := state.CheckSample(initialSample, phase, cfg.TargetStorageClass, nObserved, stallWindow, timeout, time.Now().UTC())
	if done {
		_ = rec.EndPhase(phase, st)
		return nil
	}
	if checkErr != nil {
		_ = rec.EndPhase(phase, st)
		return checkErr
	}

	ticker := time.NewTicker(listInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			_ = rec.EndPhase(phase, "INTERRUPTED")
			return ctx.Err()

		case <-waitCtx.Done():
			if waitCtx.Err() == context.DeadlineExceeded {
				_ = rec.EndPhase(phase, "TIMEOUT")
				return &WaitConditionError{
					Status: "TIMEOUT",
					Msg:    fmt.Sprintf("wait %s TIMEOUT: exceeded %v", phase, timeout),
				}
			}
			_ = rec.EndPhase(phase, "INTERRUPTED")
			return waitCtx.Err()

		case <-ticker.C:
			curNow := time.Now().UTC()
			s, err := sampler.Sample(waitCtx)
			if err != nil {
				if ctx.Err() != nil {
					_ = rec.EndPhase(phase, "INTERRUPTED")
					return ctx.Err()
				}
				if waitCtx.Err() == context.DeadlineExceeded {
					_ = rec.EndPhase(phase, "TIMEOUT")
					return &WaitConditionError{
						Status: "TIMEOUT",
						Msg:    fmt.Sprintf("wait %s TIMEOUT: exceeded %v: %v", phase, timeout, err),
					}
				}
				_ = rec.EndPhase(phase, "FAILED")
				return err
			}

			sBytes, err := json.Marshal(s)
			if err != nil {
				_ = rec.EndPhase(phase, "FAILED")
				return err
			}
			if _, err := listingFile.Write(append(sBytes, '\n')); err != nil {
				_ = rec.EndPhase(phase, "FAILED")
				return err
			}

			st, done, checkErr := state.CheckSample(s, phase, cfg.TargetStorageClass, nObserved, stallWindow, timeout, curNow)
			if done {
				_ = rec.EndPhase(phase, st)
				return nil
			}
			if checkErr != nil {
				_ = rec.EndPhase(phase, st)
				return checkErr
			}
		}
	}
}
