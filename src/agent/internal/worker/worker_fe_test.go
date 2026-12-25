// SPDX-License-Identifier: LGPL-2.1-or-later

package worker

import (
	"context"
	"testing"

	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

// U-FE-01: State absent, counter 1, j.Day 99, today 100, Discover STANDARD: transition COLD, k 1, score 0.5, state gen 2 next 102
func TestU_FE_01(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 2, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 1},
		Schedule: map[string][]string{
			schedOID99: {},
			scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"},
		},
		Discover:     1,
		Transition:   1,
		CAS:          2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 1 {
		t.Fatalf("log.K mismatch: got %v, want 1", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.5 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.5", log.ScoreAfter)
	}
	if log.Target != "COLD" {
		t.Fatalf("log.Target mismatch: got %q, want COLD", log.Target)
	}
}

// U-FE-02: As U-FE-01 with j.Day 98: transition COLD, score 0.25, state gen 2 next 101
func TestU_FE_02(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(98)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	schedOID98 := scheduleOID(98, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID98, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 2, Score: 0.25, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 1},
		Schedule: map[string][]string{
			schedOID98: {},
			scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"},
		},
		Discover:     1,
		Transition:   1,
		CAS:          2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 1 {
		t.Fatalf("log.K mismatch: got %v, want 1", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.25 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.25", log.ScoreAfter)
	}
	if log.Target != "COLD" {
		t.Fatalf("log.Target mismatch: got %q, want COLD", log.Target)
	}
}

// U-FE-03: As U-FE-01 with j.Day 97: transition GLACIER, score 0.125, state gen 2 next -1
func TestU_FE_03(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(97)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	schedOID97 := scheduleOID(97, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID97, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 2, Score: 0.125, LastEvalDay: 100, NextEvalDay: -1, LastCnt: 1},
		Schedule: map[string][]string{
			schedOID97: {},
		},
		Discover:     1,
		Transition:   1,
		CAS:          2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 1 {
		t.Fatalf("log.K mismatch: got %v, want 1", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.125 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.125", log.ScoreAfter)
	}
	if log.Target != "GLACIER" {
		t.Fatalf("log.Target mismatch: got %q, want GLACIER", log.Target)
	}
}

// U-FE-04: As U-FE-03 but Discover GLACIER: recalc, 0 TRANSITION, score 0.125, state gen 1 next -1
func TestU_FE_04(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(97)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	schedOID97 := scheduleOID(97, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID97, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		resp.StorageClass = "GLACIER"
		return resp, nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:   "recalc",
		Result: "committed",
		Level:  "info",
		State:  &state.State{Generation: 1, Score: 0.125, LastEvalDay: 100, NextEvalDay: -1, LastCnt: 1},
		Schedule: map[string][]string{
			schedOID97: {},
		},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 1 {
		t.Fatalf("log.K mismatch: got %v, want 1", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.125 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.125", log.ScoreAfter)
	}
	if log.Target != "" {
		t.Fatalf("log.Target mismatch: got %q, want empty", log.Target)
	}
}

// U-FE-05: State absent, counter 1, j.Day -1: no per-day decay, transition COLD, score 0.5, state gen 2 next 102
func TestU_FE_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 2, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 1},
		Schedule: map[string][]string{
			scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"},
		},
		Discover:     1,
		Transition:   1,
		CAS:          2,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 1 {
		t.Fatalf("log.K mismatch: got %v, want 1", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.5 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.5", log.ScoreAfter)
	}
	if log.Target != "COLD" {
		t.Fatalf("log.Target mismatch: got %q, want COLD", log.Target)
	}
}

// U-FE-06: Tombstone (gen 3, last_eval 90, next 99, last_cnt 10), counter 11, j.Day 97: revived, transition GLACIER, score 0.125, state gen 5 next -1
func TestU_FE_06(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(97)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Score:       0,
		LastEvalDay: 90,
		NextEvalDay: 99,
		LastCnt:     10,
		Deleted:     true,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 11)

	schedOID97 := scheduleOID(97, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID97, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 5, Score: 0.125, LastEvalDay: 100, NextEvalDay: -1, LastCnt: 11},
		Schedule: map[string][]string{
			schedOID97: {},
		},
		Discover:     1,
		Transition:   1,
		CAS:          2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 1 {
		t.Fatalf("log.K mismatch: got %v, want 1", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.125 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.125", log.ScoreAfter)
	}
	if log.Target != "GLACIER" {
		t.Fatalf("log.Target mismatch: got %q, want GLACIER", log.Target)
	}
	if !log.Revived {
		t.Fatalf("log.Revived mismatch: got false, want true")
	}
}

// U-FE-07: State live (gen 4, score 2, last_eval 94, next 95, last_cnt 0), counter 1, j.Day 95: unchanged, k 6, score 0.53125, transition COLD, state gen 6 next 102
func TestU_FE_07(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(95)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	liveSt := state.State{
		Generation:  4,
		Score:       2.0,
		LastEvalDay: 94,
		NextEvalDay: 95,
		LastCnt:     0,
		Deleted:     false,
	}
	liveRaw, err := state.Encode(liveSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, liveRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	schedOID95 := scheduleOID(95, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID95, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 6, Score: 0.53125, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 1},
		Schedule: map[string][]string{
			schedOID95: {},
			scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"},
		},
		Discover:     1,
		Transition:   1,
		CAS:          2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
	if log.K == nil || *log.K != 6 {
		t.Fatalf("log.K mismatch: got %v, want 6", log.K)
	}
	if log.ScoreAfter == nil || *log.ScoreAfter != 0.53125 {
		t.Fatalf("log.ScoreAfter mismatch: got %v, want 0.53125", log.ScoreAfter)
	}
	if log.Target != "COLD" {
		t.Fatalf("log.Target mismatch: got %q, want COLD", log.Target)
	}
}
