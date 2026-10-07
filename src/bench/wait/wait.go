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

// WaitConditionError represents exit code 3 when condition is not reached (STALLED or TIMEOUT).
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

type WaitParams struct {
	Phase              string
	TargetStorageClass string
	ExpectedObjects    int64
	ListInterval       time.Duration
	HealthInterval     time.Duration
	QuietWindow        time.Duration
	Timeout            time.Duration
	WaitDir            string
}

// EvaluateWaitStep simulates or executes one iteration step in the wait state machine.
type WaitState struct {
	LastClasses     map[string]int64
	LastChangedTime time.Time
	StartTime       time.Time
}

func NewWaitState(now time.Time) *WaitState {
	return &WaitState{
		LastChangedTime: now,
		StartTime:       now,
	}
}

// CheckSample evaluates a new listing sample against wait conditions.
// Returns (terminalStatus, isComplete, error).
func (s *WaitState) CheckSample(sample *ListingSample, mode string, targetClass string, expectedN int64, quietWindow, timeout time.Duration, now time.Time) (string, bool, error) {
	if sample.Total != expectedN {
		return "FAILED", false, fmt.Errorf("listing total objects %d != expected %d (bucket modified outside test)", sample.Total, expectedN)
	}

	// Check if class distribution changed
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

	if mode == "settled" {
		// 1. Target reached
		if sample.Classes[targetClass] == expectedN {
			return "SETTLED", true, nil
		}
		// 2. Timeout
		if timeSinceStart >= timeout {
			return "TIMEOUT", false, &WaitConditionError{
				Status: "TIMEOUT",
				Msg:    fmt.Sprintf("wait settled TIMEOUT: exceeded %v", timeout),
			}
		}
		// 3. Stalled: no change for >= quietWindow
		if !classesChanged && timeSinceChange >= quietWindow {
			return "STALLED", false, &WaitConditionError{
				Status: "STALLED",
				Msg:    fmt.Sprintf("wait settled STALLED: no class distribution change for %v", timeSinceChange),
			}
		}
	} else if mode == "quiet" {
		// 1. Quiet reached: no change for >= quietWindow
		if !classesChanged && timeSinceChange >= quietWindow {
			return "QUIET", true, nil
		}
		// 2. Timeout
		if timeSinceStart >= timeout {
			return "TIMEOUT", false, &WaitConditionError{
				Status: "TIMEOUT",
				Msg:    fmt.Sprintf("wait quiet TIMEOUT: exceeded %v", timeout),
			}
		}
	}

	return "", false, nil
}

// RunWait executes the wait loop, logging listing.jsonl, health.jsonl, ceph_df.jsonl.
func RunWait(ctx context.Context, cfg *config.Config, runDir string, r *runner.Runner, rec *phases.Recorder, sampler ListingSampler, mode string) error {
	phase := "settle"
	timeout := time.Duration(cfg.SettleTimeoutS) * time.Second
	if mode == "quiet" {
		phase = "quiet"
		timeout = time.Duration(cfg.QuietTimeoutS) * time.Second
	}

	waitDir := filepath.Join(runDir, "wait", phase)
	if err := os.MkdirAll(waitDir, 0o755); err != nil {
		return err
	}

	if err := rec.StartPhase(phase); err != nil {
		return err
	}

	listingFile, err := os.OpenFile(filepath.Join(waitDir, "listing.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer listingFile.Close()

	healthFile, err := os.OpenFile(filepath.Join(waitDir, "health.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer healthFile.Close()

	dfFile, err := os.OpenFile(filepath.Join(waitDir, "ceph_df.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer dfFile.Close()

	listInterval := time.Duration(cfg.ListIntervalS) * time.Second
	healthInterval := time.Duration(cfg.HealthIntervalS) * time.Second
	quietWindow := time.Duration(cfg.QuietWindowS) * time.Second

	now := time.Now().UTC()
	state := NewWaitState(now)

	listTicker := time.NewTicker(listInterval)
	defer listTicker.Stop()

	healthTicker := time.NewTicker(healthInterval)
	defer healthTicker.Stop()

	// Perform initial sample
	initialSample, err := sampler.Sample(ctx)
	if err != nil {
		_ = rec.EndPhase(phase, "FAILED")
		return err
	}
	sampleData, _ := json.Marshal(initialSample)
	_, _ = listingFile.Write(append(sampleData, '\n'))

	status, done, checkErr := state.CheckSample(initialSample, mode, cfg.TargetStorageClass, cfg.ObjectCount, quietWindow, timeout, time.Now().UTC())
	if done {
		_ = rec.EndPhase(phase, status)
		return nil
	}
	if checkErr != nil {
		_ = rec.EndPhase(phase, status)
		return checkErr
	}

	for {
		select {
		case <-ctx.Done():
			_ = rec.EndPhase(phase, "INTERRUPTED")
			return ctx.Err()

		case <-healthTicker.C:
			// Poll ceph health detail & ceph df
			cephPrefix := cfg.CephCmd
			ts := time.Now().UTC().Format(time.RFC3339Nano)

			hRes, _ := r.Run(ctx, "ceph-health-wait", append(append([]string{}, cephPrefix...), "ceph", "health", "detail", "-f", "json"))
			if hRes != nil {
				hLine, _ := json.Marshal(map[string]any{"ts": ts, "raw": string(hRes.Stdout)})
				_, _ = healthFile.Write(append(hLine, '\n'))
			}

			dfRes, _ := r.Run(ctx, "ceph-df-wait", append(append([]string{}, cephPrefix...), "ceph", "df", "-f", "json"))
			if dfRes != nil {
				dfLine, _ := json.Marshal(map[string]any{"ts": ts, "raw": string(dfRes.Stdout)})
				_, _ = dfFile.Write(append(dfLine, '\n'))
			}

		case <-listTicker.C:
			curNow := time.Now().UTC()
			s, err := sampler.Sample(ctx)
			if err != nil {
				_ = rec.EndPhase(phase, "FAILED")
				return err
			}
			sData, _ := json.Marshal(s)
			_, _ = listingFile.Write(append(sData, '\n'))

			st, complete, err := state.CheckSample(s, mode, cfg.TargetStorageClass, cfg.ObjectCount, quietWindow, timeout, curNow)
			if complete {
				_ = rec.EndPhase(phase, st)
				return nil
			}
			if err != nil {
				_ = rec.EndPhase(phase, st)
				return err
			}
		}
	}
}
