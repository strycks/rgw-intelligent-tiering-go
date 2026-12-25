// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for Worker dispatch backoff integration (U-AB-15..22).
// Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §6.2, §9.1; docs/PLANS/agent-backoff/FIX_v1.md §3.5; docs/PLANS/agent-backoff/FIX_v3.md §3.2
// Key Invariant: Enforces breaker rejection, failure tracking, and holdoff updates across discover and transition paths.
// Boundary: In-memory worker tests using fake stores, transitioner, and dispatch guards.

package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

// U-AB-15: Breaker open before Handle: drops discover_breaker_open, path dropped, level warn;
// 0 calls to control/state/counter/schedule store; 0 Discover; breaker_rejected=1;
// holdoff not recorded; inflight removed; exactly 1 emit.
func TestU_AB_15(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	b := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   1,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
	b.RecordFailure()

	h := dispatch.NewHoldoff(dispatch.HoldoffConfig{
		BaseMs:     1000,
		MaxMs:      10000,
		MaxEntries: 10,
	}, func() float64 { return 0 }, env.metrics)

	env.worker.SetBreaker(b)
	env.worker.SetHoldoff(h)

	env.inf.TryAdd(j.InflightKey())

	ctlCallsBefore := env.ctlStore.ReadCalls()
	stateCallsBefore := env.stateStore.ReadCalls() + env.stateStore.CASCalls()
	counterCallsBefore := env.counterStore.ReadCalls() + env.counterStore.ReadRawCalls()
	schedCallsBefore := env.schedStore.HasKeyCalls() + env.schedStore.InsertCalls() + env.schedStore.DeleteKeyCalls()
	discoverCallsBefore := env.trans.DiscoverCalls

	var emitted []observability.JobLog
	emit := func(l observability.JobLog) {
		emitted = append(emitted, l)
	}

	env.worker.Handle(context.Background(), j, emit)

	if len(emitted) != 1 {
		t.Fatalf("expected exactly 1 emit, got %d", len(emitted))
	}
	l := emitted[0]
	if l.DropReason != "discover_breaker_open" {
		t.Fatalf("expected drop_reason=discover_breaker_open, got %s", l.DropReason)
	}
	if l.Result != "dropped" {
		t.Fatalf("expected result=dropped, got %s", l.Result)
	}
	if l.Path != "dropped" {
		t.Fatalf("expected path=dropped, got %s", l.Path)
	}
	if l.Level != "warn" {
		t.Fatalf("expected level=warn, got %s", l.Level)
	}

	if env.ctlStore.ReadCalls() != ctlCallsBefore {
		t.Fatalf("expected 0 control store calls, got %d", env.ctlStore.ReadCalls()-ctlCallsBefore)
	}
	stateCallsAfter := env.stateStore.ReadCalls() + env.stateStore.CASCalls()
	if stateCallsAfter != stateCallsBefore {
		t.Fatalf("expected 0 state store calls, got %d", stateCallsAfter-stateCallsBefore)
	}
	counterCallsAfter := env.counterStore.ReadCalls() + env.counterStore.ReadRawCalls()
	if counterCallsAfter != counterCallsBefore {
		t.Fatalf("expected 0 counter store calls, got %d", counterCallsAfter-counterCallsBefore)
	}
	schedCallsAfter := env.schedStore.HasKeyCalls() + env.schedStore.InsertCalls() + env.schedStore.DeleteKeyCalls()
	if schedCallsAfter != schedCallsBefore {
		t.Fatalf("expected 0 sched store calls, got %d", schedCallsAfter-schedCallsBefore)
	}
	if env.trans.DiscoverCalls != discoverCallsBefore {
		t.Fatalf("expected 0 discover calls, got %d", env.trans.DiscoverCalls-discoverCallsBefore)
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.BreakerRejected != 1 {
		t.Fatalf("expected breaker_rejected=1, got %d", snap.BreakerRejected)
	}

	nowMs := uint64(env.clk.Now().UnixNano() / int64(time.Millisecond))
	if h.Blocked(j.InflightKey(), nowMs) {
		t.Fatal("expected holdoff not recorded")
	}
	if env.inf.Len() != 0 {
		t.Fatalf("expected inflight removed, got len %d", env.inf.Len())
	}
}

// U-AB-16: Breaker opens during state read (ReadHook of fake state store trips breaker):
// drops discover_breaker_open; 0 Discover; discover_rpc_calls=0; no state/schedule writes.
func TestU_AB_16(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	b := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   1,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)

	env.worker.SetBreaker(b)

	// Trip breaker inside state read hook
	env.stateStore.ReadHook = func(n int, oid, key string) error {
		b.RecordFailure()
		return nil
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

	var emitted []observability.JobLog
	emit := func(l observability.JobLog) {
		emitted = append(emitted, l)
	}

	stateWritesBefore := env.stateStore.CASCalls() + env.stateStore.CASDeleteCalls()
	schedWritesBefore := env.schedStore.InsertCalls() + env.schedStore.DeleteKeyCalls()

	env.inf.TryAdd(j.InflightKey())
	env.worker.Handle(context.Background(), j, emit)

	if len(emitted) != 1 {
		t.Fatalf("expected 1 emit, got %d", len(emitted))
	}
	l := emitted[0]
	if l.DropReason != "discover_breaker_open" {
		t.Fatalf("expected drop_reason=discover_breaker_open, got %s", l.DropReason)
	}
	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 discover calls, got %d", env.trans.DiscoverCalls)
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.DiscoverRpcCalls != 0 {
		t.Fatalf("expected discover_rpc_calls=0, got %d", snap.DiscoverRpcCalls)
	}
	stateWritesAfter := env.stateStore.CASCalls() + env.stateStore.CASDeleteCalls()
	if stateWritesAfter != stateWritesBefore {
		t.Fatalf("expected no writes to state store, got %d", stateWritesAfter-stateWritesBefore)
	}
	schedWritesAfter := env.schedStore.InsertCalls() + env.schedStore.DeleteKeyCalls()
	if schedWritesAfter != schedWritesBefore {
		t.Fatalf("expected no writes to schedule store, got %d", schedWritesAfter-schedWritesBefore)
	}
}

// U-AB-17: Discover returns dial error with failures=3: first 3 jobs drop discover_rpc,
// drop_detail = err.Error(); discover_rpc_calls=3; job 4 drops discover_breaker_open without I/O;
// err 500 bytes -> drop_detail <= 200 bytes, valid UTF-8.
func TestU_AB_17(t *testing.T) {
	env := newTestEnv(100*60 + 20)

	b := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   3,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
	env.worker.SetBreaker(b)

	dialErr := errors.New("dial unix /run/transition.sock: connect: connection refused")
	env.trans.DefaultDiscoverErr = dialErr

	var logs []observability.JobLog
	emit := func(l observability.JobLog) {
		logs = append(logs, l)
	}

	// Jobs 1..3: fail with dialErr and drop discover_rpc
	for i := 1; i <= 3; i++ {
		j := defaultJob(int64(90 + i))
		j.Key = fmt.Sprintf("k%d", i)
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)
		schedOID := scheduleOID(j.Day, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

		env.inf.TryAdd(j.InflightKey())
		env.worker.Handle(context.Background(), j, emit)

		last := logs[len(logs)-1]
		if last.DropReason != "discover_rpc" {
			t.Fatalf("job %d expected drop_reason=discover_rpc, got %s", i, last.DropReason)
		}
		if last.DropDetail != dialErr.Error() {
			t.Fatalf("job %d expected drop_detail=%s, got %s", i, dialErr.Error(), last.DropDetail)
		}
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.DiscoverRpcCalls != 3 {
		t.Fatalf("expected discover_rpc_calls=3, got %d", snap.DiscoverRpcCalls)
	}
	if !b.IsOpen() {
		t.Fatal("expected breaker open after 3 failures")
	}

	// Job 4: breaker open, no Discover RPC call
	j4 := defaultJob(94)
	j4.Key = "k4"
	env.inf.TryAdd(j4.InflightKey())
	env.worker.Handle(context.Background(), j4, emit)

	l4 := logs[len(logs)-1]
	if l4.DropReason != "discover_breaker_open" {
		t.Fatalf("job 4 expected drop_reason=discover_breaker_open, got %s", l4.DropReason)
	}
	snap4 := env.metrics.Snapshot(0, 0)
	if snap4.DiscoverRpcCalls != 3 {
		t.Fatalf("expected discover_rpc_calls still 3, got %d", snap4.DiscoverRpcCalls)
	}

	// Sub-case: long error 500 bytes -> drop_detail <= 200 bytes, valid UTF-8
	env2 := newTestEnv(100*60 + 20)
	longMsg := strings.Repeat("error message payload exceeding buffer ", 15) // ~585 bytes
	env2.trans.DefaultDiscoverErr = errors.New(longMsg)

	var longLog observability.JobLog
	jLong := defaultJob(95)
	cntOIDLong := protocol.CounterOID(jLong.Tenant, jLong.BucketInstance, jLong.ShardVersion, 1, jLong.Shard)
	env2.counterStore.Set(cntOIDLong, jLong.Key, 4)
	schedOIDLong := scheduleOID(jLong.Day, jLong.Tenant, jLong.BucketInstance, jLong.ShardVersion, jLong.Shard)
	_ = env2.schedStore.Insert(context.Background(), schedOIDLong, jLong.Key)

	env2.inf.TryAdd(jLong.InflightKey())
	env2.worker.Handle(context.Background(), jLong, func(l observability.JobLog) {
		longLog = l
	})

	if longLog.DropReason != "discover_rpc" {
		t.Fatalf("expected drop_reason=discover_rpc, got %s", longLog.DropReason)
	}
	if len(longLog.DropDetail) > 200 {
		t.Fatalf("expected drop_detail <= 200 bytes, got %d", len(longLog.DropDetail))
	}
	if !utf8.ValidString(longLog.DropDetail) {
		t.Fatal("expected valid UTF-8 drop_detail")
	}
}

// U-AB-18: Discover OVERLOADED (empty job_id) and SHUTTING_DOWN count as failure;
// DISCOVERED, NOT_FOUND, BUSY count as success and reset counter;
// DISCOVERED with mismatched job_id -> failure, drop_detail = "response_mismatch outcome=DISCOVERED job_id_empty=false".
func TestU_AB_18(t *testing.T) {
	setupJobData := func(e *testEnv, j job.Job) {
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		e.counterStore.Set(cntOID, j.Key, 4)
		schedOID := scheduleOID(j.Day, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = e.schedStore.Insert(context.Background(), schedOID, j.Key)
	}

	runSuccessSubtest := func(t *testing.T, outcomeX tp.Outcome, discoverResp tp.Response) {
		env := newTestEnv(100*60 + 20)
		b := dispatch.NewBreaker(dispatch.BreakerConfig{
			Failures:   2,
			OpenBaseMs: 5000,
			OpenMaxMs:  5000,
		}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
		env.worker.SetBreaker(b)

		// 1. OVERLOADED (job_id empty): counts as failure 1
		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			return tp.Response{Outcome: tp.OutcomeOverloaded, JobID: ""}, nil
		}
		j1 := defaultJob(91)
		j1.Key = "k1"
		setupJobData(env, j1)
		var log1 observability.JobLog
		env.inf.TryAdd(j1.InflightKey())
		env.worker.Handle(context.Background(), j1, func(l observability.JobLog) {
			log1 = l
		})
		if log1.Result != "dropped" {
			t.Fatalf("job 1: expected result=dropped, got %s", log1.Result)
		}
		if b.IsOpen() {
			t.Fatal("breaker should not be open after 1 failure")
		}

		// 2. Discover returns outcome X with JobID = req.JobID
		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := discoverResp
			resp.JobID = req.JobID
			return resp, nil
		}
		j2 := defaultJob(92)
		j2.Key = "k2"
		setupJobData(env, j2)
		var log2 observability.JobLog
		env.inf.TryAdd(j2.InflightKey())
		env.worker.Handle(context.Background(), j2, func(l observability.JobLog) {
			log2 = l
		})
		if log2.DiscoverOutcome != outcomeX.String() {
			t.Fatalf("job 2: expected DiscoverOutcome=%s, got %s", outcomeX.String(), log2.DiscoverOutcome)
		}
		if log2.DropReason == "discover_rpc" {
			t.Fatalf("job 2: expected DropReason != discover_rpc, got %s", log2.DropReason)
		}
		if log2.DropDetail != "" {
			t.Fatalf("job 2: expected DropDetail == \"\", got %q", log2.DropDetail)
		}

		// 3. SHUTTING_DOWN: counts as failure 1 (since reset occurred)
		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			return tp.Response{Outcome: tp.OutcomeShuttingDown, JobID: req.JobID}, nil
		}
		j3 := defaultJob(93)
		j3.Key = "k3"
		setupJobData(env, j3)
		env.inf.TryAdd(j3.InflightKey())
		env.worker.Handle(context.Background(), j3, nil)
		if b.IsOpen() {
			t.Fatal("breaker should not be open yet after reset + 1 failure")
		}

		// 4. Another SHUTTING_DOWN: failure 2 -> trips breaker
		j4 := defaultJob(94)
		j4.Key = "k4"
		setupJobData(env, j4)
		env.inf.TryAdd(j4.InflightKey())
		env.worker.Handle(context.Background(), j4, nil)
		if !b.IsOpen() {
			t.Fatal("breaker should be open after 2 consecutive failures")
		}
		snap := env.metrics.Snapshot(0, 0)
		if snap.BreakerOpens != 1 {
			t.Fatalf("expected breaker_opens=1, got %d", snap.BreakerOpens)
		}
		if snap.DiscoverRpcCalls != 4 {
			t.Fatalf("expected discover_rpc_calls=4, got %d", snap.DiscoverRpcCalls)
		}
	}

	t.Run("success_DISCOVERED", func(t *testing.T) {
		runSuccessSubtest(t, tp.OutcomeDiscovered, tp.Response{
			Outcome:       tp.OutcomeDiscovered,
			StorageClass:  "STANDARD",
			SnapshotFlags: tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent,
			Size:          100,
		})
	})

	t.Run("success_NOT_FOUND", func(t *testing.T) {
		runSuccessSubtest(t, tp.OutcomeNotFound, tp.Response{
			Outcome: tp.OutcomeNotFound,
		})
	})

	t.Run("success_BUSY", func(t *testing.T) {
		runSuccessSubtest(t, tp.OutcomeBusy, tp.Response{
			Outcome: tp.OutcomeBusy,
		})
	})

	t.Run("mismatch", func(t *testing.T) {
		env2 := newTestEnv(100*60 + 20)
		b2 := dispatch.NewBreaker(dispatch.BreakerConfig{
			Failures:   1,
			OpenBaseMs: 5000,
			OpenMaxMs:  5000,
		}, env2.clk, nil, func() float64 { return 0.5 }, env2.metrics)
		env2.worker.SetBreaker(b2)

		env2.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			return tp.Response{
				Outcome: tp.OutcomeDiscovered,
				JobID:   "different_job_id",
			}, nil
		}
		var mismatchLog observability.JobLog
		jMis := defaultJob(95)
		jMis.Key = "k_mis"
		setupJobData(env2, jMis)
		env2.inf.TryAdd(jMis.InflightKey())
		env2.worker.Handle(context.Background(), jMis, func(l observability.JobLog) {
			mismatchLog = l
		})

		if mismatchLog.DropReason != "discover_rpc" {
			t.Fatalf("expected drop_reason=discover_rpc, got %s", mismatchLog.DropReason)
		}
		expectedDetail := "response_mismatch outcome=DISCOVERED job_id_empty=false"
		if mismatchLog.DropDetail != expectedDetail {
			t.Fatalf("expected drop_detail=%q, got %q", expectedDetail, mismatchLog.DropDetail)
		}
		if !b2.IsOpen() {
			t.Fatal("breaker should be open after mismatch failure")
		}
	})
}

// U-AB-19: Transition: each attempt RPC error or OVERLOADED is 1 failure (3 attempts -> 3 failures,
// breaker opens with failures=3); COMPLETED is success; subsequent job rejected with discover_breaker_open.
func TestU_AB_19(t *testing.T) {
	t.Run("overloaded", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		env.cfg.TransitionMaxAttempts = 3
		env.cfg.RetryBaseMs = 1
		env.cfg.RetryMaxMs = 2

		b := dispatch.NewBreaker(dispatch.BreakerConfig{
			Failures:   3,
			OpenBaseMs: 5000,
			OpenMaxMs:  5000,
		}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
		env.worker.SetBreaker(b)

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       0.1, // Tier COLD
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     0,
		}
		raw, _ := state.Encode(st)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw)

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

		// Transition fails on each attempt with OVERLOADED (retryable failure)
		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			return tp.Response{Outcome: tp.OutcomeOverloaded, JobID: req.JobID}, nil
		}

		env.inf.TryAdd(j.InflightKey())
		env.worker.Handle(context.Background(), j, nil)

		if env.trans.TransitionCalls != 3 {
			t.Fatalf("expected 3 transition attempts, got %d", env.trans.TransitionCalls)
		}
		if !b.IsOpen() {
			t.Fatal("expected breaker open after 3 transition failures")
		}
		if snap := env.metrics.Snapshot(0, 0); snap.BreakerOpens != 1 {
			t.Fatalf("expected breaker_opens=1, got %d", snap.BreakerOpens)
		}

		// Subsequent job rejected immediately with discover_breaker_open
		jNext := defaultJob(99)
		jNext.Key = "k_next"
		var nextLog observability.JobLog
		env.inf.TryAdd(jNext.InflightKey())
		env.worker.Handle(context.Background(), jNext, func(l observability.JobLog) {
			nextLog = l
		})

		if nextLog.DropReason != "discover_breaker_open" {
			t.Fatalf("expected next job drop_reason=discover_breaker_open, got %s", nextLog.DropReason)
		}
	})

	t.Run("rpc_error", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		env.cfg.TransitionMaxAttempts = 3
		env.cfg.RetryBaseMs = 1
		env.cfg.RetryMaxMs = 2

		b := dispatch.NewBreaker(dispatch.BreakerConfig{
			Failures:   3,
			OpenBaseMs: 5000,
			OpenMaxMs:  5000,
		}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
		env.worker.SetBreaker(b)

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       0.1, // Tier COLD
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     0,
		}
		raw, _ := state.Encode(st)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw)

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			return tp.Response{}, errors.New("transitiond: connection reset")
		}

		env.inf.TryAdd(j.InflightKey())
		env.worker.Handle(context.Background(), j, nil)

		if env.trans.TransitionCalls != 1 {
			t.Fatalf("expected 1 transition attempt for RPC error, got %d", env.trans.TransitionCalls)
		}
		if b.IsOpen() {
			t.Fatal("breaker should not be open after 1 failure")
		}

		// Then b.RecordFailure() once -> IsOpen = false; second time -> IsOpen = true
		b.RecordFailure()
		if b.IsOpen() {
			t.Fatal("breaker should not be open after 2nd failure")
		}
		b.RecordFailure()
		if !b.IsOpen() {
			t.Fatal("breaker should be open after 3rd failure")
		}
	})

	t.Run("completed_resets", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		env.cfg.TransitionMaxAttempts = 3
		env.cfg.RetryBaseMs = 1
		env.cfg.RetryMaxMs = 2

		b := dispatch.NewBreaker(dispatch.BreakerConfig{
			Failures:   3,
			OpenBaseMs: 5000,
			OpenMaxMs:  5000,
		}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
		env.worker.SetBreaker(b)

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       0.1, // Tier COLD
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     0,
		}
		raw, _ := state.Encode(st)
		_ = env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw)

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

		attempts := 0
		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			attempts++
			if attempts <= 2 {
				return tp.Response{Outcome: tp.OutcomeOverloaded, JobID: req.JobID}, nil
			}
			resp := env.trans.DefaultTransitionResp
			resp.JobID = req.JobID
			resp.Outcome = tp.OutcomeCompleted
			return resp, nil
		}

		var jobLog observability.JobLog
		env.inf.TryAdd(j.InflightKey())
		env.worker.Handle(context.Background(), j, func(l observability.JobLog) {
			jobLog = l
		})

		if jobLog.Result != "committed" {
			t.Fatalf("expected result=committed, got %s", jobLog.Result)
		}
		if env.trans.TransitionCalls != 3 {
			t.Fatalf("expected 3 transition calls, got %d", env.trans.TransitionCalls)
		}
		if b.IsOpen() {
			t.Fatal("breaker should not be open")
		}

		// Then b.RecordFailure() twice -> IsOpen = false; third time -> IsOpen = true
		b.RecordFailure()
		if b.IsOpen() {
			t.Fatal("breaker should not be open after 1 failure")
		}
		b.RecordFailure()
		if b.IsOpen() {
			t.Fatal("breaker should not be open after 2 failures")
		}
		b.RecordFailure()
		if !b.IsOpen() {
			t.Fatal("breaker should be open after 3 failures")
		}
	})
}

// U-AB-20: Task waiting in lane when breaker opens: drops transition_breaker_open;
// no CAS1; state unchanged bytes; schedule entry retained; holdoff not recorded.
func TestU_AB_20(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)

	b := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   1,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
	env.worker.SetBreaker(b)

	h := dispatch.NewHoldoff(dispatch.HoldoffConfig{
		BaseMs:     1000,
		MaxMs:      10000,
		MaxEntries: 10,
	}, func() float64 { return 0 }, env.metrics)
	env.worker.SetHoldoff(h)

	lane := NewTransitionLane(1, 10, env.metrics)
	lane.Start(context.Background())
	defer lane.Close()
	env.worker.SetTransitionLane(lane)

	// Task 1: will block inside TransitionFunc
	j1 := defaultJob(99)
	j1.Key = "k1_trans"
	oidState1 := protocol.StateOID(j1.Tenant, j1.BucketInstance, j1.ShardVersion, j1.Shard)
	st1 := state.State{Generation: 1, Score: 0.1, LastEvalDay: 97, NextEvalDay: 99}
	raw1, _ := state.Encode(st1)
	_ = env.stateStore.CAS(context.Background(), oidState1, j1.Key, nil, raw1)
	schedOID1 := scheduleOID(99, j1.Tenant, j1.BucketInstance, j1.ShardVersion, j1.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID1, j1.Key)

	// Task 2: will wait in lane behind Task 1
	j2 := defaultJob(99)
	j2.Key = "k2_trans"
	oidState2 := protocol.StateOID(j2.Tenant, j2.BucketInstance, j2.ShardVersion, j2.Shard)
	st2 := state.State{Generation: 1, Score: 0.1, LastEvalDay: 97, NextEvalDay: 99}
	raw2, _ := state.Encode(st2)
	_ = env.stateStore.CAS(context.Background(), oidState2, j2.Key, nil, raw2)
	schedOID2 := scheduleOID(99, j2.Tenant, j2.BucketInstance, j2.ShardVersion, j2.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID2, j2.Key)

	env.cfg.TransitionMaxAttempts = 1

	block1 := make(chan struct{})
	unblock1 := make(chan struct{})
	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == j1.Key {
			close(block1)
			<-unblock1
			// Task 1 fails with OVERLOADED, tripping the breaker with Failures=1
			return tp.Response{Outcome: tp.OutcomeOverloaded, JobID: req.JobID}, nil
		}
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	var logsMu sync.Mutex
	var log2 observability.JobLog
	done2 := make(chan struct{})

	// Submit task 1
	env.worker.Handle(context.Background(), j1, nil)
	<-block1 // Wait until task 1 is active in lane

	// Submit task 2 (will queue in lane)
	env.worker.Handle(context.Background(), j2, func(l observability.JobLog) {
		logsMu.Lock()
		log2 = l
		logsMu.Unlock()
		close(done2)
	})

	// Release task 1 so it completes its failure and trips the breaker
	close(unblock1)

	select {
	case <-done2:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for task 2")
	}

	logsMu.Lock()
	defer logsMu.Unlock()
	if log2.DropReason != "transition_breaker_open" {
		t.Fatalf("expected task 2 drop_reason=transition_breaker_open, got %s", log2.DropReason)
	}
	if log2.Result != "dropped" {
		t.Fatalf("expected task 2 result=dropped, got %s", log2.Result)
	}

	// Verify state unchanged bytes
	storedBytes, err := env.stateStore.Read(context.Background(), oidState2, j2.Key)
	if err != nil || !bytes.Equal(storedBytes, raw2) {
		t.Fatal("state bytes should remain unchanged without CAS1")
	}

	// Verify schedule entry retained
	hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID2, j2.Key)
	if err != nil || !hasEntry {
		t.Fatal("schedule entry should be retained")
	}

	// Verify holdoff not recorded
	nowMs := uint64(env.clk.Now().UnixNano() / int64(time.Millisecond))
	if h.Blocked(j2.InflightKey(), nowMs) {
		t.Fatal("holdoff should not be recorded for transition_breaker_open")
	}
}

// U-AB-21: Job drops state_corrupt: during emit, Holdoff.Blocked(key)=true (recorded before inflight removal);
// subsequent job of same key committed -> Blocked=false;
// drops discover_breaker_open and transition_lane_canceled do not record holdoff.
func TestU_AB_21(t *testing.T) {
	env := newTestEnv(100*60 + 20)

	h := dispatch.NewHoldoff(dispatch.HoldoffConfig{
		BaseMs:     1000,
		MaxMs:      10000,
		MaxEntries: 10,
	}, func() float64 { return 0 }, env.metrics)
	env.worker.SetHoldoff(h)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	// 1. Corrupt state bytes
	env.stateStore.Set(oidState, j.Key, []byte{0x00, 0x01, 0x02})

	var emitBlocked bool
	emit1 := func(l observability.JobLog) {
		nowMs := uint64(env.clk.Now().UnixNano() / int64(time.Millisecond))
		emitBlocked = h.Blocked(j.InflightKey(), nowMs)
	}

	env.inf.TryAdd(j.InflightKey())
	env.worker.Handle(context.Background(), j, emit1)

	if !emitBlocked {
		t.Fatal("expected holdoff blocked during emit for state_corrupt")
	}

	// 2. Subsequent job for same key succeeds -> Blocked=false
	st := state.State{Generation: 1, Score: 2.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
	raw, _ := state.Encode(st)
	env.stateStore.Set(oidState, j.Key, raw)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

	var log2 observability.JobLog
	env.inf.TryAdd(j.InflightKey())
	env.worker.Handle(context.Background(), j, func(l observability.JobLog) {
		log2 = l
	})

	if log2.Result != "committed" {
		t.Fatalf("expected job 2 result=committed, got %s", log2.Result)
	}

	nowMs := uint64(env.clk.Now().UnixNano() / int64(time.Millisecond))
	if h.Blocked(j.InflightKey(), nowMs) {
		t.Fatal("expected holdoff cleared after successful commit")
	}

	// 3. Drop discover_breaker_open does not record holdoff
	b := dispatch.NewBreaker(dispatch.BreakerConfig{
		Failures:   1,
		OpenBaseMs: 5000,
		OpenMaxMs:  5000,
	}, env.clk, nil, func() float64 { return 0.5 }, env.metrics)
	b.RecordFailure()
	env.worker.SetBreaker(b)

	jBreak := defaultJob(99)
	jBreak.Key = "k_break"
	env.inf.TryAdd(jBreak.InflightKey())
	env.worker.Handle(context.Background(), jBreak, nil)
	if h.Blocked(jBreak.InflightKey(), nowMs) {
		t.Fatal("discover_breaker_open should not record holdoff")
	}

	// 4. lane_canceled, new env and holdoff (BaseMs 1000, MaxMs 10000, MaxEntries 10, jitter 0),
	// fixture requiring transition like TestU_AB_19 (state Score 0.1, schedule day 99), cfg.TransitionMaxAttempts = 1:
	env4 := newTestEnv(100*60 + 20)
	env4.cfg.TransitionMaxAttempts = 1
	h4 := dispatch.NewHoldoff(dispatch.HoldoffConfig{
		BaseMs:     1000,
		MaxMs:      10000,
		MaxEntries: 10,
	}, func() float64 { return 0 }, env4.metrics)
	env4.worker.SetHoldoff(h4)

	j4 := defaultJob(99)
	j4.Key = "k4_lane_cancel"
	oidState4 := protocol.StateOID(j4.Tenant, j4.BucketInstance, j4.ShardVersion, j4.Shard)
	st4 := state.State{
		Generation:  1,
		Score:       0.1,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     0,
	}
	raw4, _ := state.Encode(st4)
	_ = env4.stateStore.CAS(context.Background(), oidState4, j4.Key, nil, raw4)
	schedOID4 := scheduleOID(99, j4.Tenant, j4.BucketInstance, j4.ShardVersion, j4.Shard)
	_ = env4.schedStore.Insert(context.Background(), schedOID4, j4.Key)

	lane := NewTransitionLane(1, 1, env4.metrics)
	lane.tasks <- &transitionTask{}
	env4.worker.SetTransitionLane(lane)

	ctxCancel, cancelLane := context.WithCancel(context.Background())
	defer cancelLane()
	lane.beforeSend = cancelLane

	var log4 observability.JobLog
	emitCalls4 := 0
	emit4 := func(l observability.JobLog) {
		emitCalls4++
		log4 = l
	}

	env4.inf.TryAdd(j4.InflightKey())
	env4.worker.Handle(ctxCancel, j4, emit4)

	if emitCalls4 != 1 {
		t.Fatalf("expected emit exactly 1 time, got %d", emitCalls4)
	}
	if log4.DropReason != "transition_lane_canceled" {
		t.Fatalf("expected DropReason=transition_lane_canceled, got %s", log4.DropReason)
	}
	if log4.Result != "dropped" {
		t.Fatalf("expected Result=dropped, got %s", log4.Result)
	}
	if h4.Len() != 0 {
		t.Fatalf("expected h.Len()=0, got %d", h4.Len())
	}
	nowMs4 := uint64(env4.clk.Now().UnixNano() / int64(time.Millisecond))
	if h4.Blocked(j4.InflightKey(), nowMs4) {
		t.Fatalf("expected h.Blocked=false")
	}
	if env4.trans.TransitionCalls != 0 {
		t.Fatalf("expected env.trans.TransitionCalls=0, got %d", env4.trans.TransitionCalls)
	}
	if env4.inf.Len() != 0 {
		t.Fatalf("expected inflight empty, got %d", env4.inf.Len())
	}
}

// U-AB-22: Process (eval mode, without breaker/holdoff): Discover error -> discover_rpc has drop_detail;
// no panic; results of other paths unaffected.
func TestU_AB_22(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID, j.Key)

	discErr := errors.New("transitiond dial timeout")
	env.trans.DefaultDiscoverErr = discErr

	// Process without breaker or holdoff attached
	jlog := env.worker.Process(context.Background(), j)

	if jlog.DropReason != "discover_rpc" {
		t.Fatalf("expected drop_reason=discover_rpc, got %s", jlog.DropReason)
	}
	if jlog.Result != "dropped" {
		t.Fatalf("expected result=dropped, got %s", jlog.Result)
	}
	if jlog.DropDetail != discErr.Error() {
		t.Fatalf("expected drop_detail=%s, got %s", discErr.Error(), jlog.DropDetail)
	}
}
