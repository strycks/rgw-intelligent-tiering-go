// SPDX-License-Identifier: LGPL-2.1-or-later

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/strycks/rgw-tiering-transition/protocol"
)

type itemSpec struct {
	Tenant    string `json:"tenant"`
	Bucket    string `json:"bucket"`
	BucketID  string `json:"bucket_id"`
	Object    string `json:"object"`
	VersionID string `json:"version_id"`
	Target    string `json:"target"`
}

type itemResult struct {
	Final                     string
	DiscoverAttempts          int
	TransitionAttempts        int
	TransportErrorsDiscover   int
	TransportErrorsTransition int
	AttemptLatencies          []time.Duration
	AttemptOutcomes           []protocol.Outcome
	Latency                   time.Duration
	CompletedBytes            uint64
}

type daemonClient interface {
	Discover(ctx context.Context, req protocol.Request) (protocol.Response, error)
	Transition(ctx context.Context, req protocol.Request) (protocol.Response, error)
}

type runner struct {
	c             daemonClient
	timeout       time.Duration
	discoverFirst bool
	maxRetries    int
	baseBackoff   time.Duration
	maxBackoff    time.Duration
	sleep         func(time.Duration)
	now           func() time.Time
	jitter        func(time.Duration) time.Duration
}

func newRunner(c daemonClient, timeout time.Duration, discoverFirst bool) *runner {
	return &runner{
		c:             c,
		timeout:       timeout,
		discoverFirst: discoverFirst,
		maxRetries:    10,
		baseBackoff:   100 * time.Millisecond,
		maxBackoff:    5 * time.Second,
		sleep:         time.Sleep,
		now:           time.Now,
		jitter:        defaultJitter,
	}
}

func defaultJitter(base time.Duration) time.Duration {
	n, _ := rand.Int(rand.Reader, big.NewInt(50))
	factor := 0.75 + float64(n.Int64())/100.0
	return time.Duration(float64(base) * factor)
}

func (r *runner) calculateBackoff(attempt int) time.Duration {
	dur := r.baseBackoff * (1 << attempt)
	if dur > r.maxBackoff {
		dur = r.maxBackoff
	}
	if r.jitter != nil {
		return r.jitter(dur)
	}
	return dur
}

func isRetryableOutcome(o protocol.Outcome) bool {
	switch o {
	case protocol.OutcomeBusy,
		protocol.OutcomeOverloaded,
		protocol.OutcomeRetryable,
		protocol.OutcomeUnknown,
		protocol.OutcomeShuttingDown,
		protocol.OutcomeInternalError:
		return true
	default:
		return false
	}
}

func (r *runner) processItem(workerID int, item itemSpec) itemResult {
	startItem := r.now()
	res := itemResult{}

	k, err := protocol.StorageKey(item.Object, item.VersionID)
	if err != nil {
		res.Final = "KEY_ERROR"
		res.Latency = r.now().Sub(startItem)
		return res
	}

	jobID := fmt.Sprintf("ramp-w%d-%x", workerID, hex.EncodeToString([]byte(k[:min(8, len(k))])))

	var expectedMtime *uint64

	// Phase 1: DISCOVER (if discover-first enabled)
	if r.discoverFirst {
		discoverReq := protocol.Request{
			JobID:            jobID + "-disc",
			Tenant:           item.Tenant,
			BucketInstanceID: item.BucketID,
			BucketName:       item.Bucket,
			Key:              k,
		}

		discovered := false
		for attempt := 0; attempt <= r.maxRetries; attempt++ {
			res.DiscoverAttempts++
			ctx, cancel := context.WithTimeout(context.Background(), r.timeout)
			resp, err := r.c.Discover(ctx, discoverReq)
			cancel()

			if err != nil {
				res.TransportErrorsDiscover++
				if attempt == r.maxRetries {
					res.Final = "DISCOVER_TRANSPORT_EXHAUSTED"
					res.Latency = r.now().Sub(startItem)
					return res
				}
				r.sleep(r.calculateBackoff(attempt))
				continue
			}

			if resp.Outcome == protocol.OutcomeDiscovered {
				if (resp.SnapshotFlags & protocol.SnapshotPresent) == 0 {
					res.Final = "DISCOVER_NO_SNAPSHOT"
					res.Latency = r.now().Sub(startItem)
					return res
				}
				mtimeVal := resp.MtimeNs
				expectedMtime = &mtimeVal
				discovered = true
				break
			}

			if isRetryableOutcome(resp.Outcome) {
				if attempt == r.maxRetries {
					res.Final = "DISCOVER_RETRIES_EXHAUSTED"
					res.Latency = r.now().Sub(startItem)
					return res
				}
				r.sleep(r.calculateBackoff(attempt))
				continue
			}

			// Terminal outcome from DISCOVER
			res.Final = fmt.Sprintf("DISCOVER_%s", resp.Outcome.String())
			res.Latency = r.now().Sub(startItem)
			return res
		}

		if !discovered {
			res.Final = "DISCOVER_FAILED"
			res.Latency = r.now().Sub(startItem)
			return res
		}
	}

	// Phase 2: TRANSITION
	transitionReq := protocol.Request{
		JobID:              jobID,
		Tenant:             item.Tenant,
		BucketInstanceID:   item.BucketID,
		BucketName:         item.Bucket,
		Key:                k,
		TargetStorageClass: item.Target,
		ExpectedMtimeNs:    expectedMtime,
	}

	for attempt := 0; attempt <= r.maxRetries; attempt++ {
		res.TransitionAttempts++
		tAttemptStart := r.now()

		ctx, cancel := context.WithTimeout(context.Background(), r.timeout)
		resp, err := r.c.Transition(ctx, transitionReq)
		cancel()

		if err != nil {
			res.TransportErrorsTransition++
			if attempt == r.maxRetries {
				res.Final = "TRANSPORT_EXHAUSTED"
				break
			}
			r.sleep(r.calculateBackoff(attempt))
			continue
		}

		attemptLatency := r.now().Sub(tAttemptStart)
		res.AttemptLatencies = append(res.AttemptLatencies, attemptLatency)
		res.AttemptOutcomes = append(res.AttemptOutcomes, resp.Outcome)

		switch resp.Outcome {
		case protocol.OutcomeCompleted:
			res.Final = "COMPLETED"
			res.CompletedBytes = resp.Size
			res.Latency = r.now().Sub(startItem)
			return res
		case protocol.OutcomeAlreadyInTarget,
			protocol.OutcomeStale,
			protocol.OutcomeNotFound,
			protocol.OutcomeInvalidRequest,
			protocol.OutcomeUnsupported:
			res.Final = resp.Outcome.String()
			res.Latency = r.now().Sub(startItem)
			return res
		case protocol.OutcomeDiscovered:
			res.Final = "PROTOCOL_ERROR"
			res.Latency = r.now().Sub(startItem)
			return res
		default:
			if isRetryableOutcome(resp.Outcome) {
				if attempt == r.maxRetries {
					res.Final = fmt.Sprintf("RETRIES_EXHAUSTED_%s", resp.Outcome.String())
					break
				}
				r.sleep(r.calculateBackoff(attempt))
				continue
			}
			res.Final = fmt.Sprintf("UNKNOWN_OUTCOME_%d", resp.Outcome)
			res.Latency = r.now().Sub(startItem)
			return res
		}
	}

	res.Latency = r.now().Sub(startItem)
	return res
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (r *runner) run(concurrency int, items []itemSpec) []itemResult {
	if concurrency < 1 {
		panic("runner.run: concurrency must be >= 1")
	}

	results := make([]itemResult, len(items))
	jobsCh := make(chan int, len(items))
	for i := range items {
		jobsCh <- i
	}
	close(jobsCh)

	var wg sync.WaitGroup
	wg.Add(concurrency)

	for w := 0; w < concurrency; w++ {
		go func(workerID int) {
			defer wg.Done()
			for idx := range jobsCh {
				results[idx] = r.processItem(workerID, items[idx])
			}
		}(w)
	}

	wg.Wait()
	return results
}
