// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Comprehensive unit tests for Worker execution logic covering U-WK-01 through U-WK-43 and GC.
// Spec reference: PLAN_v1.md section 21.2, FIX_v1.md section 6, FIX_v2.md section 6; docs/PLANS/agent/FIX_v3.md §7.2; docs/PLANS/worker-v1/FIX_v2.md §2.3.
// Key Invariant: Verifies path, result, state mutation, schedule entries, and metrics across all scenarios.
// Boundary: Unit tests using fake store, fake transitioner, and fake clock.

package worker

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

type testEnv struct {
	cfg          *config.ResolvedConfig
	ds           int64
	clk          *clock.FakeClock
	stateStore   *store.FakeStateStore
	counterStore *store.FakeCounterStore
	schedStore   *store.FakeScheduleStore
	ctlStore     *store.FakeControlStore
	ctlCache     *controlcache.Cache
	trans        *transition.FakeTransitioner
	metrics      *observability.Metrics
	inf          *inflight.Set
	worker       *Worker
}

func newTestEnv(nowSec int64) *testEnv {
	ds := int64(60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:             10000,
		LeaseMs:                  3600000,
		DiscoverRpcTimeoutMs:     10000,
		TransitionRpcTimeoutMs:   1800000,
		TransitionRequeueDelayMs: 60000,
		TransitionMaxAttempts:    3,
		RetryBaseMs:              1,
		RetryMaxMs:               5,
		GCAfterDays:              1,
		GCSpreadDays:             1,
		Policy: policy.Policy{
			EWMAAlpha: 0.5,
			Tiers: []policy.Tier{
				{StorageClass: "STANDARD", AlsoMatches: []string{}, MinScore: 1.0},
				{StorageClass: "COLD", AlsoMatches: []string{}, MinScore: 0.25},
				{StorageClass: "GLACIER", AlsoMatches: []string{}, MinScore: 0.0},
			},
			MinObjectSizeBytes: 0,
			DeferDays:          1,
			MaxEvalHorizonDays: 3650,
		},
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()
	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "mybucket",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	})
	ctlCache := controlcache.New(ctlStore)
	trans := transition.NewFakeTransitioner()
	metrics := observability.NewMetrics()
	inf := inflight.NewSet()

	w := NewWorker(0, cfg, ds, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlCache, trans, metrics, inf, nil)

	return &testEnv{
		cfg:          cfg,
		ds:           ds,
		clk:          clk,
		stateStore:   stateStore,
		counterStore: counterStore,
		schedStore:   schedStore,
		ctlStore:     ctlStore,
		ctlCache:     ctlCache,
		trans:        trans,
		metrics:      metrics,
		inf:          inf,
		worker:       w,
	}
}

type callCounts struct {
	DiscoverCalls   int
	TransitionCalls int
	CASCalls        int
}

func getCallCounts(env *testEnv) callCounts {
	return callCounts{
		DiscoverCalls:   env.trans.DiscoverCalls,
		TransitionCalls: env.trans.TransitionCalls,
		CASCalls:        env.stateStore.CASCalls(),
	}
}

type jobWant struct {
	Path, Result, DropReason, Level string
	TransitionOutcome               string              // "" = not checked only when the path has no TRANSITION
	State                           *state.State        // nil = state key must be absent after Process
	Schedule                        map[string][]string // complete expected schedule: OID -> sorted keys (every OID in the fake)
	Discover, Transition, CAS       int                 // calls made during Process (delta of fake counters)
	EntryDeleted, HintMoved         bool
	PendingRaw                      []byte // nil = don't compare raw bytes (FIX_v3 §7.2)
}

func assertJob(t *testing.T, env *testEnv, before callCounts, log observability.JobLog, want jobWant) {
	t.Helper()

	if log.Path != want.Path {
		t.Fatalf("Path mismatch: got %q, want %q", log.Path, want.Path)
	}
	if log.Result != want.Result {
		t.Fatalf("Result mismatch: got %q, want %q", log.Result, want.Result)
	}
	if log.DropReason != want.DropReason {
		t.Fatalf("DropReason mismatch: got %q, want %q", log.DropReason, want.DropReason)
	}
	if want.Level != "" && log.Level != want.Level {
		t.Fatalf("Level mismatch: got %q, want %q", log.Level, want.Level)
	}
	if want.Transition > 0 || want.TransitionOutcome != "" {
		if log.TransitionOutcome != want.TransitionOutcome {
			t.Fatalf("TransitionOutcome mismatch: got %q, want %q", log.TransitionOutcome, want.TransitionOutcome)
		}
	}
	if log.EntryDeleted != want.EntryDeleted {
		t.Fatalf("EntryDeleted mismatch: got %v, want %v", log.EntryDeleted, want.EntryDeleted)
	}
	if log.HintMoved != want.HintMoved {
		t.Fatalf("HintMoved mismatch: got %v, want %v", log.HintMoved, want.HintMoved)
	}

	discDelta := env.trans.DiscoverCalls - before.DiscoverCalls
	if discDelta != want.Discover {
		t.Fatalf("Discover calls mismatch: got %d, want %d", discDelta, want.Discover)
	}
	transDelta := env.trans.TransitionCalls - before.TransitionCalls
	if transDelta != want.Transition {
		t.Fatalf("Transition calls mismatch: got %d, want %d", transDelta, want.Transition)
	}
	casDelta := env.stateStore.CASCalls() - before.CASCalls
	if casDelta != want.CAS {
		t.Fatalf("CAS calls mismatch: got %d, want %d", casDelta, want.CAS)
	}

	stateOID := protocol.StateOID(log.Tenant, log.BucketInstance, log.ShardVersion, log.Shard)
	keyBytes, err := hex.DecodeString(log.KeyHex)
	if err != nil {
		t.Fatalf("hex.DecodeString(%q) failed: %v", log.KeyHex, err)
	}
	key := string(keyBytes)

	raw, err := env.stateStore.Read(context.Background(), stateOID, key)
	if err != nil && !errors.Is(err, store.ErrObjectNotFound) {
		t.Fatalf("stateStore.Read(%s, %s) failed: %v", stateOID, key, err)
	}

	if want.State == nil {
		if len(raw) > 0 {
			t.Fatalf("expected state key %q in %s to be absent, but found %d bytes", key, stateOID, len(raw))
		}
	} else {
		if len(raw) == 0 {
			t.Fatalf("expected state key %q in %s to be present, but was absent", key, stateOID)
		}
		gotSt, err := state.Decode(raw)
		if err != nil {
			t.Fatalf("state.Decode failed: %v", err)
		}
		if gotSt.Generation != want.State.Generation {
			t.Fatalf("State.Generation mismatch: got %d, want %d", gotSt.Generation, want.State.Generation)
		}
		if gotSt.Deleted != want.State.Deleted {
			t.Fatalf("State.Deleted mismatch: got %v, want %v", gotSt.Deleted, want.State.Deleted)
		}
		if math.Abs(gotSt.Score-want.State.Score) > 1e-12 {
			t.Fatalf("State.Score mismatch: got %v, want %v", gotSt.Score, want.State.Score)
		}
		if gotSt.LastEvalDay != want.State.LastEvalDay {
			t.Fatalf("State.LastEvalDay mismatch: got %d, want %d", gotSt.LastEvalDay, want.State.LastEvalDay)
		}
		if gotSt.NextEvalDay != want.State.NextEvalDay {
			t.Fatalf("State.NextEvalDay mismatch: got %d, want %d", gotSt.NextEvalDay, want.State.NextEvalDay)
		}
		if gotSt.LastCnt != want.State.LastCnt {
			t.Fatalf("State.LastCnt mismatch: got %d, want %d", gotSt.LastCnt, want.State.LastCnt)
		}
		if want.State.Pending == nil {
			if gotSt.Pending != nil {
				t.Fatalf("State.Pending mismatch: got %+v, want nil", gotSt.Pending)
			}
		} else {
			if gotSt.Pending == nil {
				t.Fatalf("State.Pending mismatch: got nil, want %+v", want.State.Pending)
			}
			if gotSt.Pending.Target != want.State.Pending.Target {
				t.Fatalf("State.Pending.Target mismatch: got %q, want %q", gotSt.Pending.Target, want.State.Pending.Target)
			}
			if gotSt.Pending.LeaseUntilUnixMs != want.State.Pending.LeaseUntilUnixMs {
				t.Fatalf("State.Pending.LeaseUntilUnixMs mismatch: got %d, want %d", gotSt.Pending.LeaseUntilUnixMs, want.State.Pending.LeaseUntilUnixMs)
			}
			if want.State.Pending.JobID == "" {
				t.Fatalf("assertJob: want.State.Pending.JobID must be set (FIX_v3 §7.2)")
			}
			if gotSt.Pending.JobID != want.State.Pending.JobID {
				t.Fatalf("State.Pending.JobID mismatch: got %q, want %q", gotSt.Pending.JobID, want.State.Pending.JobID)
			}
		}
	}

	if want.Result == "deferred" && want.State != nil && want.State.Pending != nil && want.PendingRaw == nil {
		t.Fatalf("assertJob: deferred PENDING requires PendingRaw (FIX_v3 §7.2)")
	}
	if want.PendingRaw != nil {
		if !bytes.Equal(raw, want.PendingRaw) {
			t.Fatalf("State raw bytes mismatch:\ngot:  %s\nwant: %s", hex.EncodeToString(raw), hex.EncodeToString(want.PendingRaw))
		}
	}

	actualSched := make(map[string][]string)
	err = env.schedStore.ListOIDs(context.Background(), func(oid string) error {
		var allKeys []string
		startAfter := ""
		for {
			keys, more, err := env.schedStore.ReadPage(context.Background(), oid, startAfter, 1000)
			if err != nil {
				return err
			}
			allKeys = append(allKeys, keys...)
			if !more || len(keys) == 0 {
				break
			}
			startAfter = keys[len(keys)-1]
		}
		sort.Strings(allKeys)
		if allKeys == nil {
			allKeys = []string{}
		}
		actualSched[oid] = allKeys
		return nil
	})
	if err != nil {
		t.Fatalf("schedStore.ListOIDs failed: %v", err)
	}

	normWantSched := make(map[string][]string)
	for k, v := range want.Schedule {
		if len(v) == 0 {
			normWantSched[k] = []string{}
		} else {
			cp := make([]string, len(v))
			copy(cp, v)
			sort.Strings(cp)
			normWantSched[k] = cp
		}
	}
	for k, v := range actualSched {
		if len(v) == 0 {
			actualSched[k] = []string{}
		}
	}

	if !reflect.DeepEqual(actualSched, normWantSched) {
		t.Fatalf("Schedule mismatch:\ngot:  %+v\nwant: %+v", actualSched, normWantSched)
	}
}

// claimCapture records the first CAS whose new state carries a PENDING claim (raw bytes and decoded state).
type claimCapture struct {
	mu    sync.Mutex
	Raw   []byte
	State *state.State
	err   error
}

// captureClaim wraps env.stateStore.CASHook (calling any previous hook first and returning its error
// unchanged) and records the first successful-looking claim. It must be called before Process.
func captureClaim(t *testing.T, env *testEnv) *claimCapture {
	t.Helper()
	c := &claimCapture{}
	prevHook := env.stateStore.CASHook
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if prevHook != nil {
			if err := prevHook(n, oid, key, old, new); err != nil {
				return err
			}
		}
		if len(new) > 0 {
			st, err := state.Decode(new)
			c.mu.Lock()
			if err != nil {
				c.err = err
			} else if st.Pending != nil && c.Raw == nil {
				c.Raw = append([]byte(nil), new...)
				stCopy := st
				if st.Pending != nil {
					pCopy := *st.Pending
					stCopy.Pending = &pCopy
				}
				c.State = &stCopy
			}
			c.mu.Unlock()
		}
		return nil
	}
	return c
}

// mustGet returns copies of the recorded claim; it fails the test when no claim was recorded or decoding failed.
func (c *claimCapture) mustGet(t *testing.T) ([]byte, *state.State) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		t.Fatalf("claimCapture: decode failed: %v", c.err)
	}
	if c.Raw == nil || c.State == nil {
		t.Fatal("claimCapture: no claim was recorded")
	}
	rawCopy := append([]byte(nil), c.Raw...)
	stCopy := *c.State
	if c.State.Pending != nil {
		pCopy := *c.State.Pending
		stCopy.Pending = &pCopy
	}
	return rawCopy, &stCopy
}

func defaultJob(day int64) job.Job {
	return job.Job{
		Day:            day,
		Tenant:         "",
		BucketInstance: "b1",
		ShardVersion:   0,
		Shard:          0,
		Key:            "k1",
	}
}

// U-WK-01: state absent, tot=4, DISCOVER STANDARD -> recalc; gen 1; score 2; last_cnt 4; next=today+2; entry D deleted; OID today+2 has K
func TestU_WK_01(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)
	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 1, Score: 2.0, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-02: state {score 2, last_eval today-2, last_cnt 4}, tot=4, DISCOVER STANDARD, TRANSITION COMPLETED
// -> S=0.5; want COLD; 2 CAS; gen+2; Pending nil; next = NextEvalDay(0.5, COLD)=today+2
func TestU_WK_02(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initialSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 100,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initialSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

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
		State:             &state.State{Generation: 7, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-03: like 02, ALREADY_IN_TARGET -> like 02
func TestU_WK_03(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 100,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeAlreadyInTarget

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "ALREADY_IN_TARGET",
		State:             &state.State{Generation: 7, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-04: like 02, STALE -> CAS2; next=today+1
func TestU_WK_04(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeStale

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "STALE",
		State:             &state.State{Generation: 7, Score: 0.5, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 4},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-05: like 02, NOT_FOUND -> tombstone from bytes PENDING; last_cnt=tot
func TestU_WK_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeNotFound

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "tombstone",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "NOT_FOUND",
		State:             &state.State{Generation: 7, Deleted: true, Score: 0.0, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 4},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-06: like 02, BUSYx3, max_attempts 3 -> 3 TRANSITION; no CAS2; PENDING kept; entry kept; deferred
func TestU_WK_06(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeBusy

	claim := captureClaim(t, env)
	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)
	claimRaw, claimState := claim.mustGet(t)
	for i := before.DiscoverCalls; i < env.trans.DiscoverCalls; i++ {
		if env.trans.DiscoverRequests[i].JobID == "" {
			t.Fatalf("DiscoverRequest[%d].JobID should not be empty", i)
		}
	}
	for i := before.TransitionCalls; i < env.trans.TransitionCalls; i++ {
		if env.trans.TransitionRequests[i].JobID != claimState.Pending.JobID {
			t.Fatalf("TransitionRequest[%d].JobID = %q, want %q", i, env.trans.TransitionRequests[i].JobID, claimState.Pending.JobID)
		}
	}

	want := jobWant{
		Path:              "transition",
		Result:            "deferred",
		Level:             "info",
		TransitionOutcome: "BUSY",
		State: &state.State{
			Generation:  6,
			Score:       0.5,
			LastEvalDay: 100,
			NextEvalDay: -1,
			LastCnt:     0,
			Pending: &state.Pending{
				Target:           "COLD",
				LeaseUntilUnixMs: uint64((100*60+20)*1000 + 3600000),
				JobID:            claimState.Pending.JobID,
			},
		},
		PendingRaw:   claimRaw,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     1,
		Transition:   3,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-07: like 02, UNKNOWN -> 1 TRANSITION; no CAS2; deferred
func TestU_WK_07(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 4}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeUnknown

	claim := captureClaim(t, env)
	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)
	claimRaw, claimState := claim.mustGet(t)
	for i := before.DiscoverCalls; i < env.trans.DiscoverCalls; i++ {
		if env.trans.DiscoverRequests[i].JobID == "" {
			t.Fatalf("DiscoverRequest[%d].JobID should not be empty", i)
		}
	}
	for i := before.TransitionCalls; i < env.trans.TransitionCalls; i++ {
		if env.trans.TransitionRequests[i].JobID != claimState.Pending.JobID {
			t.Fatalf("TransitionRequest[%d].JobID = %q, want %q", i, env.trans.TransitionRequests[i].JobID, claimState.Pending.JobID)
		}
	}

	want := jobWant{
		Path:              "transition",
		Result:            "deferred",
		Level:             "info",
		TransitionOutcome: "UNKNOWN",
		State: &state.State{
			Generation:  6,
			Score:       0.5,
			LastEvalDay: 100,
			NextEvalDay: -1,
			LastCnt:     0,
			Pending: &state.Pending{
				Target:           "COLD",
				LeaseUntilUnixMs: uint64((100*60+20)*1000 + 3600000),
				JobID:            claimState.Pending.JobID,
			},
		},
		PendingRaw:   claimRaw,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     1,
		Transition:   1,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-08: like 02, UNSUPPORTED -> CAS2; next=today+1; metric outcome
func TestU_WK_08(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 100, LastCnt: 0}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeUnsupported

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "error",
		TransitionOutcome: "UNSUPPORTED",
		State:             &state.State{Generation: 7, Score: 0.5, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 0},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-09: PENDING, lease active -> defer_pending; 0 DISCOVER; entry kept
func TestU_WK_09(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs + 100000,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "defer_pending",
		Result:       "deferred",
		Level:        "info",
		State:        &initSt,
		PendingRaw:   initRaw,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-10: PENDING expired lease, DISCOVER class = target -> resume; 0 TRANSITION; 1 CAS; score unchanged
func TestU_WK_10(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000, // expired
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "COLD"

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "resume",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "ALREADY_IN_TARGET",
		State:             &state.State{Generation: 6, Score: 2.0, LastEvalDay: 98, NextEvalDay: 104, LastCnt: 4},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(104, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        0,
		CAS:               1,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-11: PENDING expired lease, not at target, COMPLETED -> CAS1' new job_id; 1 TRANSITION; CAS2; score/last_cnt unchanged
func TestU_WK_11(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	oldJobID := "0123456789abcdef"
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000,
			Target:           "COLD",
			JobID:            oldJobID,
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	if len(env.trans.TransitionRequests) > 0 && env.trans.TransitionRequests[0].JobID == oldJobID {
		t.Fatalf("expected new job_id in transition request, got %s", env.trans.TransitionRequests[0].JobID)
	}

	want := jobWant{
		Path:              "resume",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 7, Score: 2.0, LastEvalDay: 98, NextEvalDay: 104, LastCnt: 4},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(104, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-12: like 11, tot > last_cnt -> after commit has hint OID today
func TestU_WK_12(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 8) // tot > last_cnt

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "resume",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 7, Score: 2.0, LastEvalDay: 98, NextEvalDay: 104, LastCnt: 4},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}, scheduleOID(104, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         true,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-13: last_eval_day = today, tot == last_cnt, next=today+3 -> k0; Insert today+3; entry deleted; no hint today
func TestU_WK_13(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 100, // same day
		NextEvalDay: 103,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "k0",
		Result:       "committed",
		Level:        "info",
		State:        &initSt,
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(103, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-14: like 13, tot > last_cnt -> k0; hint today; entry deleted
func TestU_WK_14(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 100,
		NextEvalDay: 103,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 6)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "k0",
		Result:       "committed",
		Level:        "info",
		State:        &initSt,
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}, scheduleOID(103, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: true,
		HintMoved:    true,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-15: state absent, DISCOVER NOT_FOUND -> tombstone gen 1, last_cnt=tot
func TestU_WK_15(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 7)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "tombstone",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 1, Deleted: true, Score: 0.0, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 7},
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-16: tombstone last_cnt=10, tot=12, DISCOVER STANDARD -> revived; delta=2; S=1; Deleted false; recalc
func TestU_WK_16(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 95,
		NextEvalDay: 96,
		LastCnt:     10,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 12)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 4, Deleted: false, Score: 1.0, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 12},
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-17: state tombstone last_cnt == tot, next_eval_day = 102, job day 99, today 100 -> path gc_wait, result committed, 0 CAS, 0 CmpDelete, 0 Discover, schedule 102 has K, entry 99 deleted
func TestU_WK_17(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 95,
		NextEvalDay: 102,
		LastCnt:     10,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "gc_wait",
		Result:       "committed",
		Level:        "info",
		State:        &initSt,
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-18: recalc CAS conflict; readback: last_eval_day >= D, next=X, not PENDING -> Insert X; entry deleted; conflict
func TestU_WK_18(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	// Concurrent state: LastEvalDay = 100 >= 99, NextEvalDay = 105, Pending = nil
	otherSt := state.State{

		Generation:  2,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 105,
		LastCnt:     0,
	}
	otherRaw, err := state.Encode(otherSt)
	if err != nil {
		t.Fatalf("Encode otherSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, otherRaw)
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "conflict",
		Level:        "info",
		State:        &otherSt,
		Schedule:     map[string][]string{schedOID: {}, scheduleOID(105, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-19: CAS1 conflict; readback: PENDING -> entry kept; conflict
func TestU_WK_19(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	pendingSt := state.State{

		Generation:  6,
		Score:       0.5,
		LastEvalDay: 100,
		NextEvalDay: -1,
		LastCnt:     0,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64((100*60+20)*1000 + 100000),
			Target:           "COLD",
			JobID:            "abcdef0123456789",
		},
	}
	pendingRaw, err := state.Encode(pendingSt)
	if err != nil {
		t.Fatalf("Encode pendingSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, pendingRaw)
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "transition",
		Result:       "conflict",
		Level:        "info",
		State:        &pendingSt,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-20: CAS Unknown, readback == new -> committed
func TestU_WK_20(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			// CAS internally wrote new, but returned ErrUnknownOutcome
			if err := env.stateStore.CAS(context.Background(), oid, key, old, new); err != nil {
				t.Fatalf("internal stateStore.CAS failed: %v", err)
			}
			return store.ErrUnknownOutcome
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 1, Score: 2.0, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-21: CAS Unknown, readback == old -> dropped cas_unknown_not_applied
func TestU_WK_21(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		return store.ErrUnknownOutcome
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "dropped",
		DropReason:   "cas_unknown_not_applied",
		Level:        "warn",
		State:        nil,
		Schedule:     map[string][]string{schedOID99: {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-22: job.Day > closed_day -> commit but entry not deleted
func TestU_WK_22(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100, closed_day = 99
	j := defaultJob(100)           // day 100 is open!
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID100 := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID100, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 1, Score: 2.0, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:     map[string][]string{schedOID100: {"k1"}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-23: job.Day = -1 -> no entry deleted
func TestU_WK_23(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1) // subcommand eval
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 1, Score: 2.0, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:     map[string][]string{schedOID99: {"k1"}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-24: tot < last_cnt -> delta=0; last_cnt = tot
func TestU_WK_24(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 100,
		LastCnt:     10,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4) // tot < last_cnt (e.g. counter reset/rebaseline)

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
		State:             &state.State{Generation: 3, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-25: job.ShardVersion mismatches control -> dropped stale_shard_version; no write
func TestU_WK_25(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	j.ShardVersion = 1 // control has 0

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "dropped",
		Result:       "dropped",
		DropReason:   "stale_shard_version",
		Level:        "warn",
		State:        nil,
		Schedule:     map[string][]string{},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-26: DISCOVER class WEIRD -> recalc; next=today+1; blocked_reason=unknown_storage_class
func TestU_WK_26(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "WEIRD"

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "warn",
		State:        &state.State{Generation: 1, Score: 2.0, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 4},
		Schedule:     map[string][]string{schedOID99: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-27: today < last_eval_day -> dropped clock_regression
func TestU_WK_27(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{

		Generation:  1,
		Score:       2.0,
		LastEvalDay: 105, // future day
		NextEvalDay: 110,
		LastCnt:     0,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "dropped",
		Result:       "dropped",
		DropReason:   "clock_regression",
		Level:        "warn",
		State:        &initSt,
		Schedule:     map[string][]string{schedOID99: {"k1"}},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-28: resume, p.Target no longer in policy -> commit as INVALID_REQUEST; next=today+1
func TestU_WK_28(t *testing.T) {
	nowMs := uint64(100 * 60 * 1000)
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: nowMs - 1000,
			Target:           "OBSOLETE_CLASS", // not in policy
			JobID:            "0123456789abcdef",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "resume",
		Result:            "committed",
		Level:             "error",
		TransitionOutcome: "INVALID_REQUEST",
		State:             &state.State{Generation: 6, Score: 2.0, LastEvalDay: 98, NextEvalDay: 101, LastCnt: 4},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        0,
		CAS:               1,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-29: DISCOVER outcome RETRYABLE -> dropped discover_RETRYABLE; entry kept
func TestU_WK_29(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeRetryable

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "dropped",
		Result:       "dropped",
		DropReason:   "discover_RETRYABLE",
		Level:        "warn",
		State:        nil,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-30: control RESHARDING -> dropped control_resharding
func TestU_WK_30(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	env.ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "mybucket",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "RESHARDING",
	})
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "dropped",
		Result:       "dropped",
		DropReason:   "control_resharding",
		Level:        "warn",
		State:        nil,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-LC-05: backoff waiting (BUSY, large retry_base_ms); cancel ctx -> transitionWithRetry returns immediately (< 1 s), outcome BUSY -> deferred
func TestU_LC_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("Insert failed: %v", err)
	}

	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	env.cfg.RetryBaseMs = 60000
	env.cfg.RetryMaxMs = 60000
	env.cfg.TransitionMaxAttempts = 3

	attempt1Done := make(chan struct{})
	var attempt1Once sync.Once
	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		attempt1Once.Do(func() { close(attempt1Done) })
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeBusy
		return resp, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	var cancelTime time.Time
	go func() {
		<-attempt1Done
		cancelTime = time.Now()
		cancel()
	}()

	log := env.worker.Process(ctx, j)
	elapsed := time.Since(cancelTime)

	if elapsed >= 1*time.Second {
		t.Fatalf("expected return in < 1s from cancel, took %v", elapsed)
	}
	if env.trans.TransitionCalls != 1 {
		t.Fatalf("expected 1 transition call, got %d", env.trans.TransitionCalls)
	}
	if log.Result != "deferred" {
		t.Fatalf("expected result=deferred, got %s", log.Result)
	}
	if log.TransitionOutcome != "BUSY" {
		t.Fatalf("expected outcome BUSY, got %s", log.TransitionOutcome)
	}
	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("Read state failed: %v", err)
	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("Decode state failed: %v", err)
	}
	if st.Pending == nil {
		t.Fatal("expected PENDING to be kept on deferred")
	}
	hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if err != nil {
		t.Fatalf("HasKey failed: %v", err)
	}
	if !hasEntry {
		t.Fatal("expected entry to be kept on deferred")
	}
}

// U-WK-31: CAS conflict; readback LastEvalDay >= D, next=X; Insert(X) transient error -> entry D kept; 0 DeleteKey; dropped, schedule_insert
func TestU_WK_31(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	otherSt := state.State{

		Generation:  2,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 105,
		LastCnt:     0,
	}
	otherRaw, err := state.Encode(otherSt)
	if err != nil {
		t.Fatalf("Encode otherSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, otherRaw)
		}
		return nil
	}

	// Insert(105) returns transient error
	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == scheduleOID(105, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard) {
			return store.ErrTransient
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "dropped",
		DropReason:   "schedule_insert",
		Level:        "warn",
		State:        &otherSt,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-32: like 31, Insert returns ErrUnknownOutcome -> entry D kept; 0 DeleteKey; dropped, schedule_insert
func TestU_WK_32(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	otherSt := state.State{

		Generation:  2,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 105,
		LastCnt:     0,
	}
	otherRaw, err := state.Encode(otherSt)
	if err != nil {
		t.Fatalf("Encode otherSt failed: %v", err)
	}

	called := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		if !called {
			called = true
			env.stateStore.Set(oid, key, otherRaw)
		}
		return nil
	}

	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == scheduleOID(105, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard) {
			return store.ErrUnknownOutcome
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "dropped",
		DropReason:   "schedule_insert",
		Level:        "warn",
		State:        &otherSt,
		Schedule:     map[string][]string{schedOID: {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-33: resume, p.Target no longer in policy, tot > last_cnt -> commit as INVALID_REQUEST; hint today; hint_moved=true; next=today+1; level error
func TestU_WK_33(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000), // expired
			Target:           "NONEXISTENT_TIER",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 5) // tot=5 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "resume",
		Result:            "committed",
		Level:             "error",
		TransitionOutcome: "INVALID_REQUEST",
		State:             &state.State{Generation: 4, Score: 2.0, LastEvalDay: 98, NextEvalDay: 101, LastCnt: 2},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        0,
		CAS:               1,
		EntryDeleted:      true,
		HintMoved:         true,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-34: resume ALREADY_IN_TARGET, tot > last_cnt, Insert(today) error -> dropped, schedule_insert; entry D kept; hint_moved=false
func TestU_WK_34(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000),
			Target:           "COLD",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 5) // tot=5 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "COLD"

	todayOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == todayOID {
			return store.ErrTransient
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "resume",
		Result:            "dropped",
		DropReason:        "schedule_insert",
		Level:             "warn",
		TransitionOutcome: "ALREADY_IN_TARGET",
		State:             &state.State{Generation: 4, Score: 2.0, LastEvalDay: 98, NextEvalDay: 104, LastCnt: 2},
		Schedule:          map[string][]string{schedOID: {"k1"}, scheduleOID(104, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        0,
		CAS:               1,
		EntryDeleted:      false,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-35: resume TRANSITION COMPLETED, tot > last_cnt, Insert(today) error -> like 34
func TestU_WK_35(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000),
			Target:           "COLD",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 5) // tot=5 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeCompleted

	todayOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	env.schedStore.InsertHook = func(n int, oid, key string) error {
		if oid == todayOID {
			return store.ErrTransient
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "resume",
		Result:            "dropped",
		DropReason:        "schedule_insert",
		Level:             "warn",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 5, Score: 2.0, LastEvalDay: 98, NextEvalDay: 104, LastCnt: 2},
		Schedule:          map[string][]string{schedOID: {"k1"}, scheduleOID(104, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      false,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-36: resume, TRANSITION NOT_FOUND, tot > last_cnt -> tombstone, last_cnt=tot; no hint today
func TestU_WK_36(t *testing.T) {
	env := newTestEnv(100*60 + 20) // today = 100
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  3,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     2,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64(env.clk.Now().UnixMilli() - 10000),
			Target:           "COLD",
			JobID:            "deadbeef12345678",
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10) // tot=10 > last_cnt=2

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
	env.trans.DefaultTransitionResp.Outcome = tp.OutcomeNotFound

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:              "tombstone",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "NOT_FOUND",
		State:             &state.State{Generation: 5, Deleted: true, Score: 0.0, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 10},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-37: ds=60; state last_eval_day = T0; fake clock advances to day T0+1 in CounterStore.Read -> uses today = T0+1 -> evaluate with k=1 (not k0)
func TestU_WK_37(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(100)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       10.0,
		LastEvalDay: 100,
		NextEvalDay: 102,
		LastCnt:     2,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 2)

	env.counterStore.ReadHook = func(n int, oid, key string) error {
		env.clk.Advance(60 * time.Second)
		return nil
	}

	schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "recalc",
		Result:       "committed",
		Level:        "info",
		State:        &state.State{Generation: 2, Score: 5.0, LastEvalDay: 101, NextEvalDay: 104, LastCnt: 2},
		Schedule:     map[string][]string{schedOID: {}, scheduleOID(104, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:     1,
		Transition:   0,
		CAS:          1,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-38: clock returns negative time -> dropped, clock_regression; 0 DISCOVER; 0 CAS
func TestU_WK_38(t *testing.T) {
	env := newTestEnv(-10)
	j := defaultJob(99)

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "dropped",
		Result:       "dropped",
		DropReason:   "clock_regression",
		Level:        "warn",
		State:        nil,
		Schedule:     map[string][]string{},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-39: clock advance 7 s in DISCOVER, transition -> lease_until = timestamp after DISCOVER + lease_ms
func TestU_WK_39(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	initSt := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("Encode initSt failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("CAS initRaw failed: %v", err)
	}

	schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	var timeAfterDiscover uint64
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		env.clk.Advance(7 * time.Second)
		timeAfterDiscover = uint64(env.clk.Now().UnixMilli())
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	var capturedLeaseUntil uint64
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		st, err := state.Decode(new)
		if err == nil && st.Pending != nil {
			capturedLeaseUntil = st.Pending.LeaseUntilUnixMs
		}
		return nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	expectedLeaseUntil := timeAfterDiscover + uint64(env.cfg.LeaseMs)
	if capturedLeaseUntil != expectedLeaseUntil {
		t.Fatalf("expected lease_until %d, got %d", expectedLeaseUntil, capturedLeaseUntil)
	}

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 3, Score: 0.25, LastEvalDay: 100, NextEvalDay: 101, LastCnt: 0},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1,
		CAS:               2,
		EntryDeleted:      true,
		HintMoved:         false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-40: job.Day = closed_day(t_start)+1; clock advances inside TRANSITION (after CAS1) so the day is closed at deletion -> entry deleted (uses clock at deletion)
func TestU_WK_40(t *testing.T) {
	env := newTestEnv(100*60 + 30) // clock starts at 100*60 + 30
	cDayBefore, err := scheduler.ClosedDay(env.clk.Now().Unix(), env.cfg.CloseGraceMs, env.ds)
	if err != nil {
		t.Fatalf("ClosedDay before failed: %v", err)
	}
	if cDayBefore != 99 {
		t.Fatalf("expected closedDay before == 99, got %d", cDayBefore)
	}

	j := defaultJob(100)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)
	schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		env.clk.Set(time.Unix(101*60+11, 0))
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	cDayAfter, err := scheduler.ClosedDay(env.clk.Now().Unix(), env.cfg.CloseGraceMs, env.ds)
	if err != nil {
		t.Fatalf("ClosedDay after failed: %v", err)
	}
	if cDayAfter != 100 {
		t.Fatalf("expected closedDay after == 100, got %d", cDayAfter)
	}

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 2, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 1},
		Schedule:          map[string][]string{schedOID: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1, CAS: 2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-41: StateStore.Read returns error wrapping ErrPermanent + EACCES -> dropped, rados_permanent, level error, metric rados_permanent=1
func TestU_WK_41(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)

	env.stateStore.NextReadError = fmt.Errorf("%w: %w", store.ErrPermanent, syscall.EACCES)

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	want := jobWant{
		Path:         "dropped",
		Result:       "dropped",
		DropReason:   "rados_permanent",
		Level:        "error",
		State:        nil,
		Schedule:     map[string][]string{},
		Discover:     0,
		Transition:   0,
		CAS:          0,
		EntryDeleted: false,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)

	snap := env.metrics.Snapshot(0, 0)
	if snap.RadosPermanent != 1 {
		t.Fatalf("expected metric rados_permanent=1, got %d", snap.RadosPermanent)
	}
}

// U-WK-42: transitioner blocks 50 ms -> duration_ms >= 50 on returned Process value; jobs_done incremented by 1
func TestU_WK_42(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 1)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		time.Sleep(55 * time.Millisecond)
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	before := getCallCounts(env)
	log := env.worker.Process(context.Background(), j)

	if log.DurationMs < 50 {
		t.Fatalf("expected duration_ms >= 50, got %d", log.DurationMs)
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.JobsDone != 1 {
		t.Fatalf("expected jobs_done=1, got %d", snap.JobsDone)
	}

	want := jobWant{
		Path:              "transition",
		Result:            "committed",
		Level:             "info",
		TransitionOutcome: "COMPLETED",
		State:             &state.State{Generation: 2, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 1},
		Schedule:          map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
		Discover:          1,
		Transition:        1, CAS: 2,
		EntryDeleted: true,
		HintMoved:    false,
	}
	assertJob(t, env, before, log, want)
}

// U-WK-43: retry TRANSITION only if backoff plus one RPC timeout ends before lease_until
func TestU_WK_43(t *testing.T) {
	subtests := []struct {
		name                string
		delta               int64
		wantTransitionCalls int
		wantResult          string
		wantOutcome         string
		wantCAS2            bool
	}{
		{"fits", 1000, 2, "committed", "COMPLETED", true},
		{"boundary", 21, 2, "committed", "COMPLETED", true},
		{"insufficient", 10, 1, "deferred", "RETRYABLE", false},
	}

	for _, tc := range subtests {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(100*60 + 20) // today = 100
			env.cfg.LeaseMs = 20000
			env.cfg.TransitionRpcTimeoutMs = 15000
			env.cfg.RetryBaseMs = 20
			env.cfg.RetryMaxMs = 20
			env.cfg.TransitionMaxAttempts = 3

			j := defaultJob(99)
			oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
				t.Fatalf("failed to insert schedule: %v", err)
			}

			initialSt := state.State{
				Generation:  5,
				Score:       2.0,
				LastEvalDay: 98,
				NextEvalDay: 100,
				LastCnt:     4,
			}
			initRaw, err := state.Encode(initialSt)
			if err != nil {
				t.Fatalf("failed to encode initial state: %v", err)
			}
			if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
				t.Fatalf("failed to CAS initial state: %v", err)
			}

			cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
			env.counterStore.Set(cntOID, j.Key, 4)

			callCount := 0
			var pendingLease uint64
			env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
				callCount++
				if callCount == 1 {
					raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
					if err != nil {
						t.Fatalf("failed to read state in TransitionFunc: %v", err)
					}
					st, err := state.Decode(raw)
					if err != nil {
						t.Fatalf("failed to decode state in TransitionFunc: %v", err)
					}
					if st.Pending == nil {
						t.Fatalf("expected pending state in TransitionFunc, got nil")
					}
					pendingLease = st.Pending.LeaseUntilUnixMs
					L := st.Pending.LeaseUntilUnixMs
					D := L - 15000
					env.clk.Set(time.UnixMilli(int64(D - uint64(tc.delta))))

					resp := env.trans.DefaultTransitionResp
					resp.JobID = req.JobID
					resp.Outcome = tp.OutcomeRetryable
					return resp, nil
				}
				resp := env.trans.DefaultTransitionResp
				resp.JobID = req.JobID
				resp.Outcome = tp.OutcomeCompleted
				return resp, nil
			}

			claim := captureClaim(t, env)
			before := getCallCounts(env)
			log := env.worker.Process(context.Background(), j)
			claimRaw, claimState := claim.mustGet(t)
			for i := before.DiscoverCalls; i < env.trans.DiscoverCalls; i++ {
				if env.trans.DiscoverRequests[i].JobID == "" {
					t.Fatalf("DiscoverRequest[%d].JobID should not be empty", i)
				}
			}
			for i := before.TransitionCalls; i < env.trans.TransitionCalls; i++ {
				if env.trans.TransitionRequests[i].JobID != claimState.Pending.JobID {
					t.Fatalf("TransitionRequest[%d].JobID = %q, want %q", i, env.trans.TransitionRequests[i].JobID, claimState.Pending.JobID)
				}
			}

			var want jobWant
			if tc.wantCAS2 {
				want = jobWant{
					Path:              "transition",
					Result:            tc.wantResult,
					Level:             "info",
					TransitionOutcome: tc.wantOutcome,
					State:             &state.State{Generation: 7, Score: 0.5, LastEvalDay: 100, NextEvalDay: 102, LastCnt: 4},
					Schedule:          map[string][]string{schedOID99: {}, scheduleOID(102, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard): {"k1"}},
					Discover:          1,
					Transition:        tc.wantTransitionCalls,
					CAS:               2,
					EntryDeleted:      true,
					HintMoved:         false,
				}
			} else {
				want = jobWant{
					Path:              "transition",
					Result:            tc.wantResult,
					Level:             "info",
					TransitionOutcome: tc.wantOutcome,
					State: &state.State{
						Generation:  6,
						Score:       0.5,
						LastEvalDay: 100,
						NextEvalDay: -1,
						LastCnt:     4,
						Pending: &state.Pending{
							Target:           "COLD",
							LeaseUntilUnixMs: pendingLease,
							JobID:            claimState.Pending.JobID,
						},
					},
					PendingRaw:   claimRaw,
					Schedule:     map[string][]string{schedOID99: {"k1"}},
					Discover:     1,
					Transition:   tc.wantTransitionCalls,
					CAS:          1,
					EntryDeleted: false,
					HintMoved:    false,
				}
			}
			assertJob(t, env, before, log, want)
		})
	}
}

func TestU_GC_01(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}
	casCalled := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		casCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "no_data" || log.Result != "committed" {
		t.Fatalf("expected no_data/committed, got path=%s result=%s", log.Path, log.Result)
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover")
	}
	if casCalled {
		t.Fatal("expected 0 CAS")
	}
}

// U-GC-02: Like U-GC-01 with j.Day = -1 -> path no_data; 0 DeleteKey; 0 Discover
func TestU_GC_02(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1)

	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}
	deleteKeyCalled := false
	env.schedStore.DeleteKeyHook = func(n int, oid, key string) error {
		deleteKeyCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "no_data" {
		t.Fatalf("expected path no_data, got %s", log.Path)
	}
	if deleteKeyCalled {
		t.Fatal("expected 0 DeleteKey")
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover")
	}
}

// U-GC-03: State active (gen 1, score 1.0, last_eval 98, next 99, last_cnt 4), counter 4, Discover NOT_FOUND ErrorCode=-2
// Assert: path tombstone, committed; state: Deleted, gen 2, score 0, last_eval 100, next_eval 101, last_cnt 4; schedule 101 has K; entry 99 deleted; log next_eval_day=101
func TestU_GC_03(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" || log.Result != "committed" {
		t.Fatalf("expected tombstone/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if log.NextEvalDay == nil || *log.NextEvalDay != 101 {
		t.Fatalf("expected log next_eval_day=101, got %v", log.NextEvalDay)
	}

	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if !st.Deleted || st.Generation != 2 || st.Score != 0 || st.LastEvalDay != 100 || st.NextEvalDay != 101 || st.LastCnt != 4 {
		t.Fatalf("unexpected tombstone state: %+v", st)
	}

	schedOID101 := scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has101, err := env.schedStore.HasKey(context.Background(), schedOID101, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has101 {
		t.Fatal("expected schedule 101 to have key K")
	}

	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)

	if err != nil {

		t.Fatalf("schedStore.HasKey failed: %v", err)

	}
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
}

// U-GC-04: Like U-GC-03 but first Insert transient error; run 2nd time (Insert ok)
// Assert: Run 1: dropped, schedule_insert, state already tombstone, entry 99 kept. Run 2: path gc_wait, 0 CAS, schedule 101 has K, entry 99 deleted
func TestU_GC_04(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	// Run 1: transient insert error
	env.schedStore.NextInsertError = errors.New("transient insert failure")
	log1 := env.worker.Process(context.Background(), j)
	if log1.Result != "dropped" || log1.DropReason != "schedule_insert" {
		t.Fatalf("run 1: expected dropped schedule_insert, got %s / %s", log1.Result, log1.DropReason)
	}

	raw1, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	st1, err := state.Decode(raw1)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if !st1.Deleted || st1.NextEvalDay != 101 {
		t.Fatalf("run 1: expected tombstone with next_eval_day 101, got %+v", st1)
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has99 {
		t.Fatal("run 1: entry 99 must be kept")
	}

	// Run 2: Insert succeeds, tombstone already exists with last_cnt == tot -> gc_wait
	casCalled := false
	env.stateStore.CASHook = func(n int, oid, key string, old, new []byte) error {
		casCalled = true
		return nil
	}

	log2 := env.worker.Process(context.Background(), j)
	if log2.Path != "gc_wait" || log2.Result != "committed" {
		t.Fatalf("run 2: expected gc_wait/committed, got path=%s result=%s", log2.Path, log2.Result)
	}
	if casCalled {
		t.Fatal("run 2: expected 0 CAS")
	}
	schedOID101 := scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has101, err := env.schedStore.HasKey(context.Background(), schedOID101, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has101 {
		t.Fatal("run 2: expected schedule 101 to have key K")
	}
	has99After, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if has99After {
		t.Fatal("run 2: expected entry 99 to be deleted")
	}
}

// U-GC-05: Tombstone (gen 3, last_eval 97, next 99, last_cnt 10), counter I1 = 10, entry 99
// Assert: path gc, committed; key K absent in counter OID I1 and state OID; entry 99 deleted; 0 Discover; state_deleted=true, counters_deleted=1; metric gc_state_deleted=1, gc_counter_deleted=1
func TestU_GC_05(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	discoverCalled := false
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalled = true
		return env.trans.DefaultDiscoverResp, nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "committed" {
		t.Fatalf("expected gc/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if !log.StateDeleted || log.CountersDeleted != 1 {
		t.Fatalf("expected state_deleted=true, counters_deleted=1, got state_deleted=%v, counters_deleted=%d", log.StateDeleted, log.CountersDeleted)
	}
	if discoverCalled {
		t.Fatal("expected 0 Discover calls")
	}

	_, present, err := env.counterStore.ReadRaw(context.Background(), cntOID, j.Key)

	if err != nil {

		t.Fatalf("counterStore.ReadRaw failed: %v", err)

	}
	if present {
		t.Fatal("expected counter key to be absent")
	}
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if stRaw != nil {
		t.Fatal("expected state key to be absent")
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCStateDeleted != 1 {
		t.Fatalf("expected gc_state_deleted=1, got %d", snap.GCStateDeleted)
	}
	if snap.GCCounterDeleted != 1 {
		t.Fatalf("expected gc_counter_deleted=1, got %d", snap.GCCounterDeleted)
	}
}

// U-GC-06: IDs [1,2], tombstone last_cnt 6, I1 = 6, I2 absent
// Assert: Exactly 1 CmpDelete call (I1); counters_deleted=1; state absent; committed
func TestU_GC_06(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	// re-init worker with ingress IDs [1, 2]
	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     6,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 6)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	cmpDeleteCount := 0
	var cmpDeleteOID string
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCount++
		cmpDeleteOID = oid
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	if cmpDeleteCount != 1 {
		t.Fatalf("expected exactly 1 CmpDelete call, got %d", cmpDeleteCount)
	}
	if cmpDeleteOID != cntOID1 {
		t.Fatalf("expected CmpDelete on I1 %s, got %s", cntOID1, cmpDeleteOID)
	}
	if log.CountersDeleted != 1 {
		t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
	}
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if stRaw != nil {
		t.Fatal("expected state to be absent")
	}
}

// U-GC-07: Like U-GC-05; CmpDelete hook sets I1 = 11 before compare
// Assert: result conflict; counter I1 = 11; state bytes unchanged; 0 CASDelete; entry 99 kept; gc_counter_conflict=1
func TestU_GC_07(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		env.counterStore.Set(oid, key, 11)
		return nil
	}

	casDeleteCalled := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		casDeleteCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "conflict" {
		t.Fatalf("expected conflict, got %s", log.Result)
	}
	v, present, err := env.counterStore.Read(context.Background(), cntOID, j.Key)
	if err != nil {
		t.Fatalf("counterStore.Read failed: %v", err)
	}
	if !present || v != 11 {
		t.Fatalf("expected counter I1=11, got present=%v val=%d", present, v)
	}
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}
	if casDeleteCalled {
		t.Fatal("expected 0 CASDelete calls")
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterConflict != 1 {
		t.Fatalf("expected gc_counter_conflict=1, got %d", snap.GCCounterConflict)
	}
}

// U-GC-08: Like U-GC-05; CmpDelete hook deletes key I1 before compare (concurrent GC)
// Assert: committed, state absent, counters_deleted=0, entry 99 deleted
func TestU_GC_08(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		env.counterStore.Delete(oid, key)
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "committed" {
		t.Fatalf("expected committed, got %s", log.Result)
	}
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if stRaw != nil {
		t.Fatal("expected state to be absent")
	}
	if log.CountersDeleted != 0 {
		t.Fatalf("expected counters_deleted=0, got %d", log.CountersDeleted)
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}
}

// U-GC-09: Like U-GC-05; CASDelete run 1 returns transient. Retry (Discover NOT_FOUND -2)
// Assert: Run 1: dropped, state_write, counter absent, state remains, entry kept. Run 2: path gc, discover_outcome=NOT_FOUND, 1 Discover, 0 CmpDelete, state absent, entry deleted
func TestU_GC_09(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	// Run 1: CASDelete transient error
	env.stateStore.NextCASDeleteError = errors.New("transient rados error")
	log1 := env.worker.Process(context.Background(), j)
	if log1.Result != "dropped" || log1.DropReason != "state_write" {
		t.Fatalf("run 1: expected dropped state_write, got %s / %s", log1.Result, log1.DropReason)
	}
	_, present, err := env.counterStore.ReadRaw(context.Background(), cntOID, j.Key)
	if err != nil {
		t.Fatalf("counterStore.ReadRaw failed: %v", err)
	}
	if present {
		t.Fatal("run 1: expected counter to be deleted")
	}
	stRaw1, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if stRaw1 == nil {
		t.Fatal("run 1: expected state to be still present")
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has99 {
		t.Fatal("run 1: entry 99 must be kept")
	}

	// Run 2: counter is 0, st.LastCnt = 10 -> tot < st.LastCnt -> triggers discover
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	discoverCalls := 0
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalls++
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	log2 := env.worker.Process(context.Background(), j)
	if log2.Path != "gc" || log2.DiscoverOutcome != "NOT_FOUND" {
		t.Fatalf("run 2: expected gc / NOT_FOUND, got path=%s outcome=%s", log2.Path, log2.DiscoverOutcome)
	}
	if discoverCalls != 1 {
		t.Fatalf("run 2: expected 1 Discover call, got %d", discoverCalls)
	}
	if cmpDeleteCalled {
		t.Fatal("run 2: expected 0 CmpDelete calls")
	}
	stRaw2, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if stRaw2 != nil {
		t.Fatal("run 2: expected state to be absent")
	}
	has99After, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if has99After {
		t.Fatal("run 2: expected entry 99 to be deleted")
	}
}

// U-GC-10: Tombstone last_cnt 10, next 99; I1 = 3; Discover DISCOVERED with snapshot
// Assert: Revive: revived=true, state Deleted=false, last_cnt 3, delta=0; 0 CmpDelete; 0 CASDelete
func TestU_GC_10(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 3)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	casDeleteCalled := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		casDeleteCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if !log.Revived {
		t.Fatal("expected revived=true")
	}
	if log.Delta == nil || *log.Delta != 0 {
		t.Fatalf("expected delta=0, got %v", log.Delta)
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete")
	}
	if casDeleteCalled {
		t.Fatal("expected 0 CASDelete")
	}

	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if st.Deleted || st.LastCnt != 3 {
		t.Fatalf("expected Deleted=false and LastCnt=3, got %+v", st)
	}
}

// U-GC-11: Tombstone gen 3 last_cnt 10 next 105 (not due); I1 = 12; Discover NOT_FOUND -2
// Assert: path tombstone; gen 4; last_cnt 12; next_eval 101; schedule 101 has K
func TestU_GC_11(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 105,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 12)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = -2

	log := env.worker.Process(context.Background(), j)
	if log.Path != "tombstone" {
		t.Fatalf("expected path tombstone, got %s", log.Path)
	}

	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if st.Generation != 4 || st.LastCnt != 12 || st.NextEvalDay != 101 {
		t.Fatalf("expected gen 4, last_cnt 12, next_eval 101, got %+v", st)
	}

	schedOID101 := scheduleOID(101, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has101, err := env.schedStore.HasKey(context.Background(), schedOID101, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has101 {
		t.Fatal("expected schedule 101 to have key K")
	}
}

// U-GC-12: Like U-GC-11 but Discover DISCOVERED
// Assert: revived=true; delta=2; state Deleted=false
func TestU_GC_12(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 105,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 12)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	log := env.worker.Process(context.Background(), j)
	if !log.Revived {
		t.Fatal("expected revived=true")
	}
	if log.Delta == nil || *log.Delta != 2 {
		t.Fatalf("expected delta=2, got %v", log.Delta)
	}

	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if st.Deleted {
		t.Fatal("expected Deleted=false")
	}
}

// U-GC-13: Tombstone due (next 99), tot == last_cnt, j.Day=-1
// Assert: path gc_wait; 0 CmpDelete; 0 CASDelete; 0 DeleteKey; Insert(99) called
func TestU_GC_13(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(-1)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}
	casDeleteCalled := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		casDeleteCalled = true
		return nil
	}
	deleteKeyCalled := false
	env.schedStore.DeleteKeyHook = func(n int, oid, key string) error {
		deleteKeyCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc_wait" {
		t.Fatalf("expected path gc_wait, got %s", log.Path)
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete")
	}
	if casDeleteCalled {
		t.Fatal("expected 0 CASDelete")
	}
	if deleteKeyCalled {
		t.Fatal("expected 0 DeleteKey")
	}

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has99 {
		t.Fatal("expected schedule 99 to have key K")
	}
}

// U-GC-14: Like U-GC-05; CASDelete hook replaces state with revived version (gen 4, Deleted=false, last_eval 100, next 103) before compare
// Assert: result conflict; state = revived version; schedule 103 has K; entry 99 deleted (onConflict)
func TestU_GC_14(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	reviveSt := state.State{
		Generation:  4,
		Deleted:     false,
		Score:       1.0,
		LastEvalDay: 100,
		NextEvalDay: 103,
		LastCnt:     10,
	}
	reviveRaw, err := state.Encode(reviveSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		if err := env.stateStore.CAS(context.Background(), oid, key, old, reviveRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Result != "conflict" {
		t.Fatalf("expected conflict, got %s", log.Result)
	}

	raw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	st, err := state.Decode(raw)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if st.Generation != 4 || st.Deleted || st.NextEvalDay != 103 {
		t.Fatalf("expected state to be reviveSt, got %+v", st)
	}

	schedOID103 := scheduleOID(103, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	has103, err := env.schedStore.HasKey(context.Background(), schedOID103, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has103 {
		t.Fatal("expected schedule 103 to have key K")
	}

	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)

	if err != nil {

		t.Fatalf("schedStore.HasKey failed: %v", err)

	}
	if has99 {
		t.Fatal("expected entry 99 to be deleted by onConflict")
	}
}

// U-GC-15: Like U-GC-05; CASDelete returns unknown: (a) hook deleted key; (b) key kept
// Assert: (a) committed, entry deleted; (b) dropped, cas_unknown_not_applied, entry kept
func TestU_GC_15(t *testing.T) {
	// Subtest (a): key was deleted
	t.Run("applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, err := state.Encode(tombSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.stateStore.NextCASDeleteError = store.ErrUnknownOutcome
		env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
			env.stateStore.Delete(oid, key)
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Result != "committed" {
			t.Fatalf("expected committed, got %s", log.Result)
		}
		has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if err != nil {
			t.Fatalf("schedStore.HasKey failed: %v", err)
		}
		if has99 {
			t.Fatal("expected entry 99 to be deleted")
		}
	})

	// Subtest (b): key kept unchanged
	t.Run("not_applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, err := state.Encode(tombSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.stateStore.NextCASDeleteError = store.ErrUnknownOutcome
		// hook does nothing, key remains

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "cas_unknown_not_applied" {
			t.Fatalf("expected dropped cas_unknown_not_applied, got %s / %s", log.Result, log.DropReason)
		}
		has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if err != nil {
			t.Fatalf("schedStore.HasKey failed: %v", err)
		}
		if !has99 {
			t.Fatal("expected entry 99 to be kept")
		}
	})
}

// U-GC-16: Like U-GC-05; CmpDelete returns unknown: (a) hook deleted key; (b) key kept
// Assert: (a) committed, counters_deleted=1; (b) dropped, gc_counter_unknown, state remains, entry kept
func TestU_GC_16(t *testing.T) {
	// Subtest (a): key deleted
	t.Run("applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, err := state.Encode(tombSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.counterStore.NextCmpDeleteError = store.ErrUnknownOutcome
		env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
			env.counterStore.Delete(oid, key)
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Result != "committed" {
			t.Fatalf("expected committed, got %s", log.Result)
		}
		if log.CountersDeleted != 1 {
			t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
		}
	})

	// Subtest (b): key remains
	t.Run("not_applied", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
		tombRaw, err := state.Encode(tombSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 10)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.counterStore.NextCmpDeleteError = store.ErrUnknownOutcome

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "gc_counter_unknown" {
			t.Fatalf("expected dropped gc_counter_unknown, got %s / %s", log.Result, log.DropReason)
		}
		stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
		if err != nil {
			t.Fatalf("stateStore.Read failed: %v", err)
		}
		if stRaw == nil {
			t.Fatal("expected state to be kept")
		}
		has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if err != nil {
			t.Fatalf("schedStore.HasKey failed: %v", err)
		}
		if !has99 {
			t.Fatal("expected entry 99 to be kept")
		}
	})
}

// U-GC-17: Like U-GC-05; CmpDelete returns error wrapping ErrPermanent+EACCES
// Assert: dropped, rados_permanent, level=error, entry kept
func TestU_GC_17(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{Generation: 3, Deleted: true, Score: 0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 10}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 10)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.counterStore.NextCmpDeleteError = fmt.Errorf("%w: %w", store.ErrPermanent, syscall.EACCES)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" || log.DropReason != "rados_permanent" {
		t.Fatalf("expected dropped rados_permanent, got %s / %s", log.Result, log.DropReason)
	}
	if log.Level != "error" {
		t.Fatalf("expected level=error, got %s", log.Level)
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !has99 {
		t.Fatal("expected entry 99 to be kept")
	}
}

// U-GC-18: State active; Discover NOT_FOUND ErrorCode=-2002
// Assert: path bucket_deleted, committed; control DELETED, deleted_day=100; state bytes unchanged; counter unchanged; entry 99 deleted; bucket_marked_deleted=1
func TestU_GC_18(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

	log := env.worker.Process(context.Background(), j)
	if log.Path != "bucket_deleted" || log.Result != "committed" {
		t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
	}

	ctl, err := env.ctlStore.Read(context.Background(), j.Tenant, j.BucketInstance)
	if err != nil {
		t.Fatalf("Read control failed: %v", err)
	}
	if ctl.ReshardStatus != protocol.ControlStatusDeleted || ctl.DeletedDay != 100 {
		t.Fatalf("expected control DELETED, deleted_day=100, got status=%s day=%d", ctl.ReshardStatus, ctl.DeletedDay)
	}

	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	if !bytes.Equal(stRaw, initRaw) {
		t.Fatal("expected state bytes unchanged")
	}
	cntVal, _, err := env.counterStore.Read(context.Background(), cntOID, j.Key)
	if err != nil {
		t.Fatalf("counterStore.Read failed: %v", err)
	}
	if cntVal != 4 {
		t.Fatalf("expected counter unchanged (4), got %d", cntVal)
	}
	has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if has99 {
		t.Fatal("expected entry 99 to be deleted")
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.BucketMarkedDeleted != 1 {
		t.Fatalf("expected bucket_marked_deleted=1, got %d", snap.BucketMarkedDeleted)
	}
}

// U-GC-19: Control DELETED pre-existing; then PURGED; each case run with Day=99 and Day=-1
// Assert: path bucket_deleted; 0 state Read; 0 counter Read; 0 Discover; entry 99 deleted when Day=99; 0 DeleteKey when Day=-1
func TestU_GC_19(t *testing.T) {
	statuses := []string{protocol.ControlStatusDeleted, protocol.ControlStatusPurged}
	days := []int64{99, -1}

	for _, status := range statuses {
		for _, day := range days {
			t.Run(fmt.Sprintf("%s_day_%d", status, day), func(t *testing.T) {
				env := newTestEnv(100*60 + 20)
				j := defaultJob(day)

				env.ctlStore.Set(j.Tenant, j.BucketInstance, &protocol.BucketControl{
					BucketName:    "mybucket",
					ReshardStatus: status,
					DeletedDay:    95,
					NumShards:     1,
				})
				env.ctlCache.Invalidate(j.Tenant, j.BucketInstance)

				schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
				if day == 99 {
					if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
						t.Fatalf("schedStore.Insert failed: %v", err)
					}
				}

				stateReadCalls := 0
				env.stateStore.ReadHook = func(n int, oid, key string) error {
					stateReadCalls++
					return nil
				}
				counterReadCalls := 0
				env.counterStore.ReadHook = func(n int, oid, key string) error {
					counterReadCalls++
					return nil
				}
				env.counterStore.ReadRawHook = func(n int, oid, key string) error {
					counterReadCalls++
					return nil
				}
				discoverCalled := false
				env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
					discoverCalled = true
					return env.trans.DefaultDiscoverResp, nil
				}
				deleteKeyCalls := 0
				env.schedStore.DeleteKeyHook = func(n int, oid, key string) error {
					deleteKeyCalls++
					return nil
				}

				log := env.worker.Process(context.Background(), j)
				if log.Path != "bucket_deleted" {
					t.Fatalf("expected path bucket_deleted, got %s", log.Path)
				}
				if stateReadCalls != 0 {
					t.Fatalf("expected 0 state Read, got %d", stateReadCalls)
				}
				if counterReadCalls != 0 {
					t.Fatalf("expected 0 counter Read, got %d", counterReadCalls)
				}
				if discoverCalled {
					t.Fatal("expected 0 Discover")
				}
				if day == 99 {
					has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
					if err != nil {
						t.Fatalf("schedStore.HasKey failed: %v", err)
					}
					if has99 {
						t.Fatal("expected entry 99 to be deleted when Day=99")
					}
				}
				if day == -1 {
					if deleteKeyCalls != 0 {
						t.Fatalf("expected 0 DeleteKey when Day=-1, got %d", deleteKeyCalls)
					}
				}
			})
		}
	}
}

// U-GC-20: MarkDeleted conflict: (a) store already DELETED; (b) store RESHARDING
// Assert: (a) committed bucket_deleted; (b) dropped, bucket_mark_conflict, entry kept
func TestU_GC_20(t *testing.T) {
	// (a) store already DELETED
	t.Run("already_deleted", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
		initRaw, err := state.Encode(initSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
		env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

		env.ctlStore.NextMarkDeletedError = store.ErrCASConflict
		env.ctlStore.MarkDeletedHook = func(n int, tenant, bucketInstance string, day int64) error {
			env.ctlStore.Set(tenant, bucketInstance, &protocol.BucketControl{
				BucketName:    "mybucket",
				ReshardStatus: protocol.ControlStatusDeleted,
				DeletedDay:    100,
				NumShards:     1,
			})
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Path != "bucket_deleted" || log.Result != "committed" {
			t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
		}
	})

	// (b) store RESHARDING
	t.Run("resharding", func(t *testing.T) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
		initRaw, err := state.Encode(initSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
		env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

		env.ctlStore.NextMarkDeletedError = store.ErrCASConflict
		env.ctlStore.MarkDeletedHook = func(n int, tenant, bucketInstance string, day int64) error {
			env.ctlStore.Set(tenant, bucketInstance, &protocol.BucketControl{
				BucketName:    "mybucket",
				ReshardStatus: protocol.ControlStatusResharding,
				NumShards:     1,
			})
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "bucket_mark_conflict" {
			t.Fatalf("expected dropped bucket_mark_conflict, got %s / %s", log.Result, log.DropReason)
		}
		has99, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if err != nil {
			t.Fatalf("schedStore.HasKey failed: %v", err)
		}
		if !has99 {
			t.Fatal("expected entry 99 to be kept")
		}
	})
}

// U-GC-21: (a) control deleted from store before MarkDeleted; (b) MarkDeleted unknown + store DELETED; (c) unknown + store ACTIVE
// Assert: (a) dropped control_missing; (b) committed; (c) dropped bucket_mark_unknown
func TestU_GC_21(t *testing.T) {
	setup := func() (*testEnv, job.Job) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		initSt := state.State{Generation: 1, Score: 1.0, LastEvalDay: 98, NextEvalDay: 99, LastCnt: 4}
		initRaw, err := state.Encode(initSt)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		env.counterStore.Set(cntOID, j.Key, 4)

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
		env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket
		return env, j
	}

	// (a) control missing from store
	t.Run("control_missing", func(t *testing.T) {
		env, j := setup()
		env.ctlStore.NextMarkDeletedError = store.ErrObjectNotFound

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "control_missing" {
			t.Fatalf("expected dropped control_missing, got %s / %s", log.Result, log.DropReason)
		}
	})

	// (b) unknown + store DELETED
	t.Run("unknown_deleted", func(t *testing.T) {
		env, j := setup()
		env.ctlStore.NextMarkDeletedError = store.ErrUnknownOutcome
		env.ctlStore.MarkDeletedHook = func(n int, tenant, bucketInstance string, day int64) error {
			env.ctlStore.Set(tenant, bucketInstance, &protocol.BucketControl{
				BucketName:    "mybucket",
				ReshardStatus: protocol.ControlStatusDeleted,
				DeletedDay:    100,
				NumShards:     1,
			})
			return nil
		}

		log := env.worker.Process(context.Background(), j)
		if log.Path != "bucket_deleted" || log.Result != "committed" {
			t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
		}
	})

	// (c) unknown + store ACTIVE
	t.Run("unknown_active", func(t *testing.T) {
		env, j := setup()
		env.ctlStore.NextMarkDeletedError = store.ErrUnknownOutcome

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "bucket_mark_unknown" {
			t.Fatalf("expected dropped bucket_mark_unknown, got %s / %s", log.Result, log.DropReason)
		}
	})
}

// U-GC-22: State PENDING expired lease (resume), Discover -2002
// Assert: path bucket_deleted; state PENDING retains exact bytes
func TestU_GC_22(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	initSt := state.State{
		Generation:  5,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: 1, // expired
			Target:           "COLD",
			JobID:            job.NewJobID(),
		},
	}
	initRaw, err := state.Encode(initSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, initRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 4)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

	log := env.worker.Process(context.Background(), j)
	if log.Path != "bucket_deleted" || log.Result != "committed" {
		t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
	}

	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)

	if err != nil {

		t.Fatalf("stateStore.Read failed: %v", err)

	}
	if !bytes.Equal(stRaw, initRaw) {
		t.Fatal("expected state PENDING to retain exact original bytes")
	}
}

// U-GC-23: Tombstone next 99, last_cnt 10, I1 = 3, Discover -2002
// Assert: path bucket_deleted; 0 CmpDelete; state kept
func TestU_GC_23(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     10,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	env.counterStore.Set(cntOID, j.Key, 3)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeNotFound
	env.trans.DefaultDiscoverResp.ErrorCode = tp.ErrorCodeNoSuchBucket

	cmpDeleteCalled := false
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		cmpDeleteCalled = true
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "bucket_deleted" || log.Result != "committed" {
		t.Fatalf("expected bucket_deleted/committed, got path=%s result=%s", log.Path, log.Result)
	}
	if cmpDeleteCalled {
		t.Fatal("expected 0 CmpDelete calls")
	}
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected tombstone state to be kept")
	}
}

// U-GC-24: IDs [1,2]; GC deletes I1 then I2 conflict on ingress write; counters_deleted=1, GC metric unchanged per FIX_v1 section 5.3, section 6.2.
func TestU_GC_24(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     6,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 4)
	env.counterStore.Set(cntOID2, j.Key, 2)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		if oid == cntOID2 {
			env.counterStore.Set(cntOID2, j.Key, 3)
		}
		return nil
	}

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "conflict" {
		t.Fatalf("expected path=gc, result=conflict, got path=%s result=%s", log.Path, log.Result)
	}
	if log.CountersDeleted != 1 {
		t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
	}
	if log.StateDeleted {
		t.Fatal("expected state_deleted=false")
	}
	if log.EntryDeleted {
		t.Fatal("expected entry_deleted=false")
	}

	// I1 absent
	_, hasI1, err := env.counterStore.ReadRaw(context.Background(), cntOID1, j.Key)
	if err != nil {
		t.Fatalf("counterStore.ReadRaw failed: %v", err)
	}
	if hasI1 {
		t.Fatal("expected I1 to be deleted")
	}
	// I2 = 3
	v2, hasI2, err := env.counterStore.Read(context.Background(), cntOID2, j.Key)
	if err != nil {
		t.Fatalf("counterStore.Read failed: %v", err)
	}
	if !hasI2 || v2 != 3 {
		t.Fatalf("expected I2=3, got has=%v val=%d", hasI2, v2)
	}

	// state bytes equal to initial tombstone
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}

	// entry 99 still present
	hasSched, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !hasSched {
		t.Fatal("expected entry 99 to remain")
	}

	if env.counterStore.CmpDeleteCalls() != 2 {
		t.Fatalf("expected CmpDeleteCalls==2, got %d", env.counterStore.CmpDeleteCalls())
	}
	if env.stateStore.CASDeleteCalls() != 0 {
		t.Fatalf("expected CASDeleteCalls==0, got %d", env.stateStore.CASDeleteCalls())
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterConflict != 1 {
		t.Fatalf("expected gc_counter_conflict=1, got %d", snap.GCCounterConflict)
	}
	if snap.GCCounterDeleted != 0 {
		t.Fatalf("expected gc_counter_deleted=0, got %d", snap.GCCounterDeleted)
	}
	if snap.GCStateDeleted != 0 {
		t.Fatalf("expected gc_state_deleted=0, got %d", snap.GCStateDeleted)
	}
}

// U-GC-25: IDs [1,2]; GC deletes both counters then state CASDelete fails transient; counters_deleted=2 per FIX_v1 section 5.3, section 6.2.
func TestU_GC_25(t *testing.T) {
	env := newTestEnv(100*60 + 20)
	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	tombSt := state.State{
		Generation:  3,
		Deleted:     true,
		Score:       0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     6,
	}
	tombRaw, err := state.Encode(tombSt)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, tombRaw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 4)
	env.counterStore.Set(cntOID2, j.Key, 2)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	env.stateStore.NextCASDeleteError = fmt.Errorf("%w: injected transient", store.ErrTransient)

	log := env.worker.Process(context.Background(), j)
	if log.Result != "dropped" || log.DropReason != "state_write" {
		t.Fatalf("expected result=dropped, drop_reason=state_write, got result=%s drop_reason=%s", log.Result, log.DropReason)
	}
	if log.CountersDeleted != 2 {
		t.Fatalf("expected counters_deleted=2, got %d", log.CountersDeleted)
	}
	if log.StateDeleted {
		t.Fatal("expected state_deleted=false")
	}
	if log.EntryDeleted {
		t.Fatal("expected entry_deleted=false")
	}

	// I1, I2 absent
	_, hasI1, err := env.counterStore.ReadRaw(context.Background(), cntOID1, j.Key)
	if err != nil {
		t.Fatalf("counterStore.ReadRaw failed: %v", err)
	}
	if hasI1 {
		t.Fatal("expected I1 to be deleted")
	}
	_, hasI2, err := env.counterStore.ReadRaw(context.Background(), cntOID2, j.Key)
	if err != nil {
		t.Fatalf("counterStore.ReadRaw failed: %v", err)
	}
	if hasI2 {
		t.Fatal("expected I2 to be deleted")
	}

	// state bytes unchanged
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}

	// entry 99 still present
	hasSched, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !hasSched {
		t.Fatal("expected entry 99 to remain")
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterDeleted != 0 {
		t.Fatalf("expected gc_counter_deleted=0, got %d", snap.GCCounterDeleted)
	}
	if snap.GCStateDeleted != 0 {
		t.Fatalf("expected gc_state_deleted=0, got %d", snap.GCStateDeleted)
	}
}
