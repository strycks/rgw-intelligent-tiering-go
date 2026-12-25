// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for Worker optimizations (parallel reads/deletes, early defer, cache, lane).
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §4, §5, §6, §7, §8, §9.1 (U-WO-03..22); docs/PLANS/worker-v1/FIX_v2.md §2.1.
// Key Invariant: Barrier-proven concurrency for counter reads and GC deletes; CAS1 and lease ordering.
// Boundary: Unit test suite for worker package using fake stores and transitioner.

package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/controlcache"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-agent/internal/transition"
	"github.com/strycks/rgw-tiering-ingress/protocol"
	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

type barrierCounterStore struct {
	store.CounterStore
	mu             sync.Mutex
	k              int
	entered        int
	gate           chan struct{}
	timedOut       bool
	err            error
	onReadRaw      bool
	onCmpDel       bool
	inFlightRead   atomic.Int64
	inFlightCmpDel atomic.Int64
	readRawCalls   atomic.Int64
	cmpDelCalls    atomic.Int64
	cmpDelDone     atomic.Int64
	beforeReadRaw  func(oid, key string) error
	beforeCmpDel   func(oid, key string, expected []byte) error
}

func newBarrierCounterStore(cs store.CounterStore, k int, onReadRaw, onCmpDel bool) *barrierCounterStore {
	return &barrierCounterStore{
		CounterStore: cs,
		k:            k,
		gate:         make(chan struct{}),
		onReadRaw:    onReadRaw,
		onCmpDel:     onCmpDel,
	}
}

func (b *barrierCounterStore) waitBarrier() {
	b.mu.Lock()
	b.entered++
	if b.entered == b.k {
		close(b.gate)
	}
	gate := b.gate
	b.mu.Unlock()

	select {
	case <-gate:
	case <-time.After(2 * time.Second):
		b.mu.Lock()
		b.timedOut = true
		b.err = fmt.Errorf("barrier timed out waiting for %d calls, got %d", b.k, b.entered)
		b.mu.Unlock()
	}
}

func (b *barrierCounterStore) ReadRaw(ctx context.Context, oid, key string) ([]byte, bool, error) {
	b.readRawCalls.Add(1)
	b.inFlightRead.Add(1)
	defer b.inFlightRead.Add(-1)

	if b.beforeReadRaw != nil {
		if err := b.beforeReadRaw(oid, key); err != nil {
			return nil, false, err
		}
	}
	if b.onReadRaw && b.k > 1 {
		b.waitBarrier()
	}
	return b.CounterStore.ReadRaw(ctx, oid, key)
}

func (b *barrierCounterStore) CmpDelete(ctx context.Context, oid, key string, expected []byte) error {
	b.cmpDelCalls.Add(1)
	b.inFlightCmpDel.Add(1)
	defer func() {
		b.inFlightCmpDel.Add(-1)
		b.cmpDelDone.Add(1)
	}()

	if b.beforeCmpDel != nil {
		if err := b.beforeCmpDel(oid, key, expected); err != nil {
			return err
		}
	}
	if b.onCmpDel && b.k > 1 {
		b.waitBarrier()
	}
	return b.CounterStore.CmpDelete(ctx, oid, key, expected)
}

// U-WO-03: Job recalc with 3 ingress IDs:
// Read state completes before the first ReadRaw is issued;
// 3 ReadRaw enter the barrier concurrently;
// committed result and state match sequential execution.
func TestU_WO_03(t *testing.T) {
	ingressIDs := []uint32{1, 2, 3}

	runTest := func(withBarrier bool) (observabilityJobLog, []byte) {
		env := newTestEnv(100*60 + 20)
		j := defaultJob(100)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

		st := state.State{
			Generation:  1,
			Score:       1.0,
			LastEvalDay: 99,
			NextEvalDay: 100,
			LastCnt:     5,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
		cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
		cntOID3 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 3, j.Shard)
		env.counterStore.Set(cntOID1, j.Key, 2)
		env.counterStore.Set(cntOID2, j.Key, 3)
		env.counterStore.Set(cntOID3, j.Key, 5)

		var stateReadDone atomic.Bool
		env.stateStore.ReadHook = func(n int, oid, key string) error {
			stateReadDone.Store(true)
			return nil
		}

		var cs store.CounterStore = env.counterStore
		var bcs *barrierCounterStore
		if withBarrier {
			bcs = newBarrierCounterStore(env.counterStore, 3, true, false)
			bcs.beforeReadRaw = func(oid, key string) error {
				if !stateReadDone.Load() {
					return errors.New("WI1 violation: ReadRaw called before state Read completed")
				}
				return nil
			}
			cs = bcs
		}

		env.worker = NewWorker(0, env.cfg, env.ds, ingressIDs, env.clk, env.stateStore, cs, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

		log := env.worker.Process(context.Background(), j)

		if withBarrier {
			if bcs.timedOut || bcs.err != nil {
				t.Fatalf("barrier failure: timedOut=%v err=%v", bcs.timedOut, bcs.err)
			}
			if bcs.readRawCalls.Load() != 3 {
				t.Fatalf("expected 3 ReadRaw calls, got %d", bcs.readRawCalls.Load())
			}
		}

		stAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
		if err != nil {
			t.Fatalf("stateStore.Read failed: %v", err)
		}

		// return relevant summary
		return observabilityJobLog{
			Path:            log.Path,
			Result:          log.Result,
			DropReason:      log.DropReason,
			DiscoverCalls:   env.trans.DiscoverCalls,
			TransitionCalls: env.trans.TransitionCalls,
			CASCalls:        env.stateStore.CASCalls() - 1, // subtract initial setup CAS
		}, stAfter
	}

	parLog, parState := runTest(true)
	seqLog, seqState := runTest(false)

	if parLog.Result != "committed" || parLog.Path != "recalc" || parLog.DropReason != "" {
		t.Fatalf("expected path=recalc result=committed drop_reason=\"\", got %+v", parLog)
	}
	if parLog.DiscoverCalls != 1 || parLog.TransitionCalls != 0 || parLog.CASCalls != 1 {
		t.Fatalf("expected 1 DISCOVER, 0 TRANSITION, 1 CAS, got %+v", parLog)
	}
	if parLog != seqLog {
		t.Fatalf("parallel vs sequential log mismatch: par=%+v seq=%+v", parLog, seqLog)
	}
	if !bytes.Equal(parState, seqState) {
		t.Fatalf("parallel vs sequential state mismatch")
	}
}

type observabilityJobLog struct {
	Path            string
	Result          string
	DropReason      string
	DiscoverCalls   int
	TransitionCalls int
	CASCalls        int
}

// U-WO-04: GC due with 3 matching counters:
// 3 CmpDelete enter the barrier concurrently;
// State CASDelete is called only after all 3 CmpDelete have returned;
// counters_deleted=3; committed; entry deleted.
func TestU_WO_04(t *testing.T) {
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

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	cntOID3 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 3, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 2)
	env.counterStore.Set(cntOID2, j.Key, 3)
	env.counterStore.Set(cntOID3, j.Key, 5)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	bcs := newBarrierCounterStore(env.counterStore, 3, false, true)

	casDeleteChecked := false
	env.stateStore.CASDeleteHook = func(n int, oid, key string, old []byte) error {
		if bcs.inFlightCmpDel.Load() != 0 {
			t.Errorf("WI2 violation: CASDelete called while CmpDelete still in-flight (%d)", bcs.inFlightCmpDel.Load())
		}
		if bcs.cmpDelDone.Load() != 3 {
			t.Errorf("WI2 violation: CASDelete called before all 3 CmpDelete returned (%d)", bcs.cmpDelDone.Load())
		}
		casDeleteChecked = true
		return nil
	}

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2, 3}, env.clk, env.stateStore, bcs, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "committed" || log.DropReason != "" {
		t.Fatalf("expected path=gc result=committed drop_reason=\"\", got path=%s result=%s drop_reason=%s", log.Path, log.Result, log.DropReason)
	}
	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 DISCOVER calls, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASDeleteCalls() != 1 {
		t.Fatalf("expected 1 CASDelete call, got %d", env.stateStore.CASDeleteCalls())
	}
	if log.CountersDeleted != 3 {
		t.Fatalf("expected counters_deleted=3, got %d", log.CountersDeleted)
	}
	if !casDeleteChecked {
		t.Fatal("expected CASDeleteHook to be executed")
	}
	if !log.EntryDeleted {
		t.Fatal("expected entry_deleted=true")
	}

	hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if hasEntry {
		t.Fatal("expected entry 99 to be deleted")
	}

	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if stRaw != nil {
		t.Fatal("expected state to be deleted")
	}
}

// U-WO-05: GC due, counter ingress 2 changed before delete:
// all 3 CmpDelete are called;
// ingress 1 and 3 deleted, ingress 2 retains new value;
// result=conflict; counters_deleted=2; state bytes unchanged;
// entry kept; CASDelete=0; gc_counter_conflict=1.
func TestU_WO_05(t *testing.T) {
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

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	cntOID3 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 3, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 2)
	env.counterStore.Set(cntOID2, j.Key, 3)
	env.counterStore.Set(cntOID3, j.Key, 5)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	bcs := newBarrierCounterStore(env.counterStore, 3, false, true)
	bcs.beforeCmpDel = func(oid, key string, expected []byte) error {
		if oid == cntOID2 {
			// mutate counter 2 so CmpDelete fails with CAS conflict
			env.counterStore.Set(cntOID2, key, 4)
		}
		return nil
	}

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2, 3}, env.clk, env.stateStore, bcs, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "conflict" || log.DropReason != "" {
		t.Fatalf("expected path=gc result=conflict drop_reason=\"\", got path=%s result=%s drop_reason=%s", log.Path, log.Result, log.DropReason)
	}
	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 DISCOVER calls, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASCalls() != 1 { // 1 was setup CAS
		t.Fatalf("expected 0 worker CAS calls, got %d", env.stateStore.CASCalls()-1)
	}
	if bcs.cmpDelCalls.Load() != 3 {
		t.Fatalf("expected all 3 CmpDelete calls, got %d", bcs.cmpDelCalls.Load())
	}
	if log.CountersDeleted != 2 {
		t.Fatalf("expected counters_deleted=2, got %d", log.CountersDeleted)
	}

	// I1 and I3 absent
	_, has1, err := env.counterStore.ReadRaw(context.Background(), cntOID1, j.Key)
	if err != nil || has1 {
		t.Fatalf("expected I1 absent, has=%v err=%v", has1, err)
	}
	_, has3, err := env.counterStore.ReadRaw(context.Background(), cntOID3, j.Key)
	if err != nil || has3 {
		t.Fatalf("expected I3 absent, has=%v err=%v", has3, err)
	}

	// I2 retained new value 4
	val2, has2, err := env.counterStore.Read(context.Background(), cntOID2, j.Key)
	if err != nil || !has2 || val2 != 4 {
		t.Fatalf("expected I2 present with value 4, got val=%d has=%v err=%v", val2, has2, err)
	}

	// State bytes unchanged
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}

	// Entry 99 kept
	hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil || !hasEntry {
		t.Fatalf("expected entry 99 kept, has=%v err=%v", hasEntry, err)
	}

	if env.stateStore.CASDeleteCalls() != 0 {
		t.Fatalf("expected CASDeleteCalls==0, got %d", env.stateStore.CASDeleteCalls())
	}

	snap := env.metrics.Snapshot(0, 0)
	if snap.GCCounterConflict != 1 {
		t.Fatalf("expected gc_counter_conflict=1, got %d", snap.GCCounterConflict)
	}
}

// U-WO-06: GC: ingress 1 unknown outcome and read back still equals snapshot,
// ingress 3 conflict -> result=dropped, drop_reason=gc_counter_unknown;
// state and entry kept; ingress 2 matching is still deleted.
func TestU_WO_06(t *testing.T) {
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

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	cntOID3 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 3, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 2)
	env.counterStore.Set(cntOID2, j.Key, 3)
	env.counterStore.Set(cntOID3, j.Key, 5)

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.counterStore.CmpDeleteHook = func(n int, oid, key string, expected []byte) error {
		if oid == cntOID1 {
			// Return ErrUnknownOutcome; key remains equal to snapshot in store
			return store.ErrUnknownOutcome
		}
		if oid == cntOID3 {
			// Mutate counter 3 to trigger conflict
			env.counterStore.Set(cntOID3, key, 6)
		}
		return nil
	}

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2, 3}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)
	if log.Path != "gc" || log.Result != "dropped" || log.DropReason != "gc_counter_unknown" {
		t.Fatalf("expected path=gc result=dropped drop_reason=gc_counter_unknown, got path=%s result=%s drop_reason=%s", log.Path, log.Result, log.DropReason)
	}
	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 DISCOVER calls, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASCalls() != 1 { // 1 was setup CAS
		t.Fatalf("expected 0 worker CAS calls, got %d", env.stateStore.CASCalls()-1)
	}

	// Ingress 2 matching was deleted
	if log.CountersDeleted != 1 {
		t.Fatalf("expected counters_deleted=1, got %d", log.CountersDeleted)
	}
	_, has2, err := env.counterStore.ReadRaw(context.Background(), cntOID2, j.Key)
	if err != nil || has2 {
		t.Fatalf("expected I2 absent, has=%v err=%v", has2, err)
	}

	// Ingress 3 retained new value 6
	val3, has3, err := env.counterStore.Read(context.Background(), cntOID3, j.Key)
	if err != nil || !has3 || val3 != 6 {
		t.Fatalf("expected I3 present with value 6, got val=%d has=%v err=%v", val3, has3, err)
	}

	// State bytes unchanged
	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, tombRaw) {
		t.Fatal("expected state bytes unchanged")
	}

	// Entry 99 kept
	hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if err != nil || !hasEntry {
		t.Fatalf("expected entry 99 kept, has=%v err=%v", hasEntry, err)
	}
}

// U-WO-07: PENDING with active lease, 2 ingress IDs:
// defer_pending; 0 ReadRaw counter; 0 DISCOVER; 0 CAS;
// correct today; state bytes unchanged; entry kept.
func TestU_WO_07(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)
	j := defaultJob(100)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	leaseUntil := uint64((nowSec + 3600) * 1000)
	st := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 99,
		NextEvalDay: -1,
		LastCnt:     5,
		Pending: &state.Pending{
			LeaseUntilUnixMs: leaseUntil,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	raw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 10)
	env.counterStore.Set(cntOID2, j.Key, 20)

	schedOID100 := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID100, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	readRawCalls := 0
	env.counterStore.ReadRawHook = func(n int, oid, key string) error {
		readRawCalls++
		return nil
	}
	discoverCalls := 0
	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		discoverCalls++
		return env.trans.DefaultDiscoverResp, nil
	}

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)

	if log.Path != "defer_pending" || log.Result != "deferred" || log.DropReason != "" {
		t.Fatalf("expected path=defer_pending result=deferred drop_reason=\"\", got path=%s result=%s drop_reason=%s", log.Path, log.Result, log.DropReason)
	}
	if readRawCalls != 0 {
		t.Fatalf("expected 0 ReadRaw counter calls, got %d", readRawCalls)
	}
	if discoverCalls != 0 {
		t.Fatalf("expected 0 DISCOVER calls, got %d", discoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASCalls() != 1 { // 1 was initial CAS during test setup
		t.Fatalf("expected 0 worker CAS calls, got %d", env.stateStore.CASCalls()-1)
	}
	if log.Today != 100 {
		t.Fatalf("expected today=100, got %d", log.Today)
	}

	stRaw, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(stRaw, raw) {
		t.Fatal("expected state bytes unchanged")
	}

	hasEntry, err := env.schedStore.HasKey(context.Background(), schedOID100, j.Key)
	if err != nil || !hasEntry {
		t.Fatalf("expected entry 100 kept, has=%v err=%v", hasEntry, err)
	}
}

// U-WO-08: PENDING with active lease but today < last_eval_day:
// does not exit early; reads counters; result=dropped, drop_reason=clock_regression.
func TestU_WO_08(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)
	j := defaultJob(100)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	leaseUntil := uint64((nowSec + 3600) * 1000)
	st := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 105, // clock regression: last_eval_day > today (100)
		NextEvalDay: -1,
		LastCnt:     5,
		Pending: &state.Pending{
			LeaseUntilUnixMs: leaseUntil,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	raw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID100 := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID100, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 10)
	env.counterStore.Set(cntOID2, j.Key, 20)

	var hookMu sync.Mutex
	oidCounts := make(map[string]int)
	env.counterStore.ReadRawHook = func(n int, oid, key string) error {
		hookMu.Lock()
		oidCounts[oid]++
		hookMu.Unlock()
		return nil
	}

	casBefore := env.stateStore.CASCalls()

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)

	if log.Result != "dropped" || log.DropReason != "clock_regression" || log.Path != "dropped" {
		t.Fatalf("expected result=dropped drop_reason=clock_regression path=dropped, got result=%s drop_reason=%s path=%s", log.Result, log.DropReason, log.Path)
	}

	hookMu.Lock()
	totalReads := 0
	for _, c := range oidCounts {
		totalReads += c
	}
	hookMu.Unlock()
	if totalReads != 2 {
		t.Fatalf("expected total 2 counter reads, got %d", totalReads)
	}

	if env.trans.DiscoverCalls != 0 {
		t.Fatalf("expected 0 DISCOVER calls, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASCalls()-casBefore != 0 {
		t.Fatalf("expected 0 CAS calls, got %d", env.stateStore.CASCalls()-casBefore)
	}

	rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(rawAfter, raw) {
		t.Fatal("expected raw state unchanged")
	}

	hasKey, err := env.schedStore.HasKey(context.Background(), schedOID100, j.Key)
	if err != nil || !hasKey {
		t.Fatalf("expected schedule entry kept, hasKey=%v err=%v", hasKey, err)
	}
}

// U-WO-09: PENDING with expired lease:
// does not exit early; each counter read exactly once; path=resume.
func TestU_WO_09(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)
	j := defaultJob(100)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

	expiredLease := uint64((nowSec - 10) * 1000)
	st := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 99,
		NextEvalDay: -1,
		LastCnt:     5,
		Pending: &state.Pending{
			LeaseUntilUnixMs: expiredLease,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	raw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID100 := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID100, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 10)
	env.counterStore.Set(cntOID2, j.Key, 20)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "COLD" // already in target -> commits CAS2

	var hookMu sync.Mutex
	oidCounts := make(map[string]int)
	env.counterStore.ReadRawHook = func(n int, oid, key string) error {
		hookMu.Lock()
		oidCounts[oid]++
		hookMu.Unlock()
		return nil
	}

	casBefore := env.stateStore.CASCalls()

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)

	if log.Path != "resume" || log.Result != "committed" || log.DropReason != "" {
		t.Fatalf("expected path=resume result=committed drop_reason=\"\", got path=%s result=%s drop_reason=%s", log.Path, log.Result, log.DropReason)
	}

	hookMu.Lock()
	c1 := oidCounts[cntOID1]
	c2 := oidCounts[cntOID2]
	totalReads := 0
	for _, c := range oidCounts {
		totalReads += c
	}
	hookMu.Unlock()

	if c1 != 1 || c2 != 1 || totalReads != 2 {
		t.Fatalf("expected ingress 1 and 2 read exactly once each and total 2, got c1=%d c2=%d total=%d", c1, c2, totalReads)
	}

	if env.trans.DiscoverCalls != 1 {
		t.Fatalf("expected 1 DISCOVER call, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASCalls()-casBefore != 1 {
		t.Fatalf("expected 1 CAS call (CAS2), got %d", env.stateStore.CASCalls()-casBefore)
	}

	rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	stAfter, err := state.Decode(rawAfter)
	if err != nil {
		t.Fatalf("state.Decode failed: %v", err)
	}
	if stAfter.Pending != nil {
		t.Fatal("expected PENDING to be cleared after resume commit")
	}

	hasKey, err := env.schedStore.HasKey(context.Background(), schedOID100, j.Key)
	if err != nil || !hasKey {
		t.Fatalf("expected schedule entry kept (open day 100), hasKey=%v err=%v", hasKey, err)
	}
}

// U-WO-10: Cache: job 1 sees PENDING (lease until T) -> defers and saves to cache;
// job 2 same K before T -> defer_pending, 0 Read state, 0 ReadRaw, pending_cache_hit=1;
// clock reaches T -> job 3 reads state and enters resume;
// job at the same time for different K is not deferred.
func TestU_WO_10(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)
	pc := NewPendingCache()
	env.worker.SetPendingCache(pc)

	j1 := defaultJob(100)
	oidState1 := protocol.StateOID(j1.Tenant, j1.BucketInstance, j1.ShardVersion, j1.Shard)

	T := uint64((nowSec + 60) * 1000)
	st1 := state.State{
		Generation:  1,
		Score:       1.0,
		LastEvalDay: 99,
		NextEvalDay: -1,
		LastCnt:     5,
		Pending: &state.Pending{
			LeaseUntilUnixMs: T,
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	raw1, err := state.Encode(st1)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState1, j1.Key, nil, raw1); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	// Job 1: sees PENDING -> defers and puts into cache
	log1 := env.worker.Process(context.Background(), j1)
	if log1.Path != "defer_pending" || log1.Result != "deferred" || log1.DropReason != "" {
		t.Fatalf("job 1: expected defer_pending/deferred drop_reason=\"\", got %s/%s/%s", log1.Path, log1.Result, log1.DropReason)
	}
	if pc.Len() != 1 {
		t.Fatalf("job 1: expected cache len=1, got %d", pc.Len())
	}

	// Job 2: same key K before T -> hits cache, 0 state Read, 0 counter ReadRaw, pending_cache_hit=1
	stateReadCalls := 0
	env.stateStore.ReadHook = func(n int, oid, key string) error {
		stateReadCalls++
		return nil
	}
	counterReadCalls := 0
	env.counterStore.ReadRawHook = func(n int, oid, key string) error {
		counterReadCalls++
		return nil
	}

	log2 := env.worker.Process(context.Background(), j1)
	if log2.Path != "defer_pending" || log2.Result != "deferred" || log2.DropReason != "" {
		t.Fatalf("job 2: expected defer_pending/deferred drop_reason=\"\", got %s/%s/%s", log2.Path, log2.Result, log2.DropReason)
	}
	if stateReadCalls != 0 {
		t.Fatalf("job 2: expected 0 state Read, got %d", stateReadCalls)
	}
	if counterReadCalls != 0 {
		t.Fatalf("job 2: expected 0 counter ReadRaw, got %d", counterReadCalls)
	}
	snap := env.metrics.Snapshot(0, 0)
	if snap.PendingCacheHit != 1 {
		t.Fatalf("expected pending_cache_hit=1, got %d", snap.PendingCacheHit)
	}

	// Job for different key K2 at the same time: not deferred by cache
	j2 := job.Job{
		Day:            100,
		Tenant:         "",
		BucketInstance: "b1",
		ShardVersion:   0,
		Shard:          0,
		Key:            "other-key",
	}
	stateReadCalls = 0
	logK2 := env.worker.Process(context.Background(), j2)
	if logK2.Path == "defer_pending" {
		t.Fatalf("job K2: unexpected defer_pending")
	}
	if stateReadCalls == 0 {
		t.Fatal("job K2: expected state read")
	}

	// Clock advances to T: job 3 for K reads state and enters resume
	env.clk.Advance(61 * time.Second)
	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "COLD"

	stateReadCalls = 0
	log3 := env.worker.Process(context.Background(), j1)
	if log3.Path != "resume" || log3.Result != "committed" || log3.DropReason != "" {
		t.Fatalf("job 3: expected path=resume result=committed drop_reason=\"\", got path=%s result=%s drop_reason=%s", log3.Path, log3.Result, log3.DropReason)
	}
	if stateReadCalls == 0 {
		t.Fatal("job 3: expected state read for expired lease")
	}
}

// U-WO-11: Cache edge cases:
// (a) transition COMPLETED in process deletes cache entry for K;
// (b) cache capacity 2: Put K3 when full is ignored, job K3 reads state;
// (c) Put with expired lease is not stored;
// (d) BUSY after CAS1 stores claim's lease.
func TestU_WO_11(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)
	pc := NewPendingCache()
	env.worker.SetPendingCache(pc)

	// (a) transition COMPLETED deletes cache entry
	t.Run("transition_completed_deletes_cache", func(t *testing.T) {
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			// Prime cache while in-flight to verify commit deletes it
			pc.Put(j.InflightKey(), uint64((nowSec+100)*1000), uint64(nowSec*1000))
			resp := env.trans.DefaultTransitionResp
			resp.Outcome = tp.OutcomeCompleted
			resp.JobID = req.JobID
			return resp, nil
		}

		claim := captureClaim(t, env)

		log := env.worker.Process(context.Background(), j)
		if claim.State == nil || claim.State.Pending == nil {
			t.Fatal("expected captured claim with PENDING")
		}
		if log.TransitionOutcome != "COMPLETED" || log.Result != "committed" || log.DropReason != "" || log.Path != "transition" {
			t.Fatalf("expected COMPLETED/committed drop_reason=\"\" path=transition, got outcome=%s result=%s drop_reason=%s path=%s", log.TransitionOutcome, log.Result, log.DropReason, log.Path)
		}
		if env.trans.DiscoverCalls != 1 || env.trans.TransitionCalls != 1 {
			t.Fatalf("expected 1 DISCOVER and 1 TRANSITION call, got %d and %d", env.trans.DiscoverCalls, env.trans.TransitionCalls)
		}
		if _, ok := pc.Get(j.InflightKey(), uint64(nowSec*1000)); ok {
			t.Fatal("expected cache entry to be deleted after COMPLETED transition")
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if hasEntry {
			t.Fatal("expected entry to be deleted after commit")
		}
	})

	// (b) cache capacity 2: Put K3 when full is ignored, job K3 reads state
	t.Run("cache_cap_2_skips_when_full", func(t *testing.T) {
		smallCache := newPendingCacheWithMax(2)
		nowMs := uint64(nowSec * 1000)
		future := nowMs + 100000

		smallCache.Put("k1", future, nowMs)
		smallCache.Put("k2", future, nowMs)
		if smallCache.Len() != 2 {
			t.Fatalf("expected len 2, got %d", smallCache.Len())
		}

		smallCache.Put("k3", future, nowMs) // full, none expired -> skipped
		if smallCache.Len() != 2 {
			t.Fatalf("expected len still 2, got %d", smallCache.Len())
		}
		if _, ok := smallCache.Get("k3", nowMs); ok {
			t.Fatal("expected k3 not to be in cache")
		}
	})

	// (c) Put with expired lease is not stored
	t.Run("put_expired_not_stored", func(t *testing.T) {
		c := newPendingCacheWithMax(10)
		nowMs := uint64(nowSec * 1000)
		c.Put("k_exp", nowMs-1, nowMs)
		if c.Len() != 0 {
			t.Fatalf("expected len 0, got %d", c.Len())
		}
		c.Put("k_exp", nowMs, nowMs)
		if c.Len() != 0 {
			t.Fatalf("expected len 0, got %d", c.Len())
		}
	})

	// (d) BUSY after CAS1 stores lease of claim
	t.Run("busy_stores_claim_lease", func(t *testing.T) {
		envBusy := newTestEnv(nowSec)
		cacheBusy := NewPendingCache()
		envBusy.worker.SetPendingCache(cacheBusy)

		j := defaultJob(99)
		j.Key = "key-busy"
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)

		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := envBusy.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := envBusy.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		envBusy.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		envBusy.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		envBusy.trans.DefaultDiscoverResp.StorageClass = "STANDARD"
		envBusy.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := envBusy.trans.DefaultTransitionResp
			resp.Outcome = tp.OutcomeBusy
			resp.JobID = req.JobID
			return resp, nil
		}

		claim := captureClaim(t, envBusy)

		log := envBusy.worker.Process(context.Background(), j)
		if log.TransitionOutcome != "BUSY" || log.Result != "deferred" || log.DropReason != "" || log.Path != "transition" {
			t.Fatalf("expected BUSY/deferred drop_reason=\"\" path=transition, got outcome=%s result=%s drop_reason=%s path=%s", log.TransitionOutcome, log.Result, log.DropReason, log.Path)
		}
		if envBusy.trans.DiscoverCalls != 1 || envBusy.trans.TransitionCalls != envBusy.cfg.TransitionMaxAttempts {
			t.Fatalf("expected 1 DISCOVER and %d TRANSITION calls, got %d and %d", envBusy.cfg.TransitionMaxAttempts, envBusy.trans.DiscoverCalls, envBusy.trans.TransitionCalls)
		}

		rawAfter, _ := envBusy.stateStore.Read(context.Background(), oidState, j.Key)
		stAfter, _ := state.Decode(rawAfter)
		if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
			t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
		}
		hasEntry, _ := envBusy.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if !hasEntry {
			t.Fatal("expected entry to be kept after BUSY")
		}

		nowMs := uint64(nowSec * 1000)
		lu, ok := cacheBusy.Get(j.InflightKey(), nowMs)
		if !ok {
			t.Fatal("expected claim lease to be stored in cache after BUSY")
		}
		expectedLease := nowMs + uint64(envBusy.cfg.LeaseMs)
		if lu != expectedLease {
			t.Fatalf("expected lease %d, got %d", expectedLease, lu)
		}
	})
}

// U-WO-12: empty job_id:
// TRANSITION returns OVERLOADED with empty job_id then COMPLETED → 2 TRANSITION, committed;
// SHUTTING_DOWN with empty job_id then COMPLETED → 2 TRANSITION, committed;
// COMPLETED with empty job_id → UNKNOWN, 1 TRANSITION, PENDING kept;
// DISCOVER OVERLOADED with empty job_id → drop_reason=discover_OVERLOADED;
// DISCOVER DISCOVERED with empty job_id → discover_rpc.
func TestU_WO_12(t *testing.T) {
	nowSec := int64(100*60 + 20)

	// 1. TRANSITION returns OVERLOADED with empty job_id, then COMPLETED with matching JobID
	t.Run("transition_overloaded_then_completed", func(t *testing.T) {
		env := newTestEnv(nowSec)
		env.cfg.TransitionMaxAttempts = 3

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		transitionCalls := 0
		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			transitionCalls++
			resp := env.trans.DefaultTransitionResp
			if transitionCalls == 1 {
				resp.JobID = "" // empty job_id
				resp.Outcome = tp.OutcomeOverloaded
			} else {
				resp.JobID = req.JobID
				resp.Outcome = tp.OutcomeCompleted
			}
			return resp, nil
		}

		claim := captureClaim(t, env)
		log := env.worker.Process(context.Background(), j)

		if transitionCalls != 2 {
			t.Fatalf("expected 2 transition calls, got %d", transitionCalls)
		}
		if log.TransitionOutcome != "COMPLETED" || log.Result != "committed" || log.DropReason != "" || log.Path != "transition" {
			t.Fatalf("expected COMPLETED/committed drop_reason=\"\" path=transition, got outcome=%s result=%s drop_reason=%s path=%s", log.TransitionOutcome, log.Result, log.DropReason, log.Path)
		}
		if env.trans.DiscoverCalls != 1 {
			t.Fatalf("expected 1 discover call, got %d", env.trans.DiscoverCalls)
		}
		if claim.State == nil || claim.State.Pending == nil {
			t.Fatal("expected captured claim with PENDING")
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if hasEntry {
			t.Fatal("expected schedule entry to be deleted")
		}
	})

	// 2. TRANSITION returns SHUTTING_DOWN with empty job_id, then COMPLETED with matching JobID
	t.Run("transition_shutting_down_then_completed", func(t *testing.T) {
		env := newTestEnv(nowSec)
		env.cfg.TransitionMaxAttempts = 3

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		transitionCalls := 0
		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			transitionCalls++
			resp := env.trans.DefaultTransitionResp
			if transitionCalls == 1 {
				resp.JobID = "" // empty job_id
				resp.Outcome = tp.OutcomeShuttingDown
			} else {
				resp.JobID = req.JobID
				resp.Outcome = tp.OutcomeCompleted
			}
			return resp, nil
		}

		claim := captureClaim(t, env)
		log := env.worker.Process(context.Background(), j)

		if transitionCalls != 2 {
			t.Fatalf("expected 2 transition calls, got %d", transitionCalls)
		}
		if log.TransitionOutcome != "COMPLETED" || log.Result != "committed" || log.DropReason != "" || log.Path != "transition" {
			t.Fatalf("expected COMPLETED/committed drop_reason=\"\" path=transition, got outcome=%s result=%s drop_reason=%s path=%s", log.TransitionOutcome, log.Result, log.DropReason, log.Path)
		}
		if env.trans.DiscoverCalls != 1 {
			t.Fatalf("expected 1 discover call, got %d", env.trans.DiscoverCalls)
		}
		if claim.State == nil || claim.State.Pending == nil {
			t.Fatal("expected captured claim with PENDING")
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if hasEntry {
			t.Fatal("expected schedule entry to be deleted")
		}
	})

	// 3. COMPLETED with empty job_id -> UNKNOWN, 1 TRANSITION, PENDING kept
	t.Run("transition_completed_empty_job_id", func(t *testing.T) {
		env := newTestEnv(nowSec)
		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		transitionCalls := 0
		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			transitionCalls++
			resp := env.trans.DefaultTransitionResp
			resp.JobID = "" // empty job_id!
			resp.Outcome = tp.OutcomeCompleted
			return resp, nil
		}

		claim := captureClaim(t, env)
		log := env.worker.Process(context.Background(), j)

		if transitionCalls != 1 {
			t.Fatalf("expected 1 transition call, got %d", transitionCalls)
		}
		if log.TransitionOutcome != "UNKNOWN" {
			t.Fatalf("expected transition outcome UNKNOWN, got %s", log.TransitionOutcome)
		}
		if log.Result != "deferred" || log.DropReason != "" || log.Path != "transition" {
			t.Fatalf("expected result deferred drop_reason=\"\" path=transition, got %s drop_reason=%s path=%s", log.Result, log.DropReason, log.Path)
		}

		// PENDING state kept
		rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
		if err != nil {
			t.Fatalf("stateStore.Read failed: %v", err)
		}
		stAfter, err := state.Decode(rawAfter)
		if err != nil {
			t.Fatalf("state.Decode failed: %v", err)
		}
		if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
			t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if !hasEntry {
			t.Fatal("expected schedule entry kept")
		}
	})

	// 4. DISCOVER returns OVERLOADED with empty job_id -> drop_reason=discover_OVERLOADED
	t.Run("discover_overloaded_empty_job_id", func(t *testing.T) {
		env := newTestEnv(nowSec)
		j := defaultJob(100)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       1.0,
			LastEvalDay: 99,
			NextEvalDay: 100,
			LastCnt:     5, // tot=0 < LastCnt -> triggers discover
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := env.trans.DefaultDiscoverResp
			resp.JobID = "" // empty job_id
			resp.Outcome = tp.OutcomeOverloaded
			return resp, nil
		}

		log := env.worker.Process(context.Background(), j)

		if log.DropReason != "discover_OVERLOADED" {
			t.Fatalf("expected drop_reason=discover_OVERLOADED, got %s", log.DropReason)
		}
		if log.Result != "dropped" || log.Path != "dropped" {
			t.Fatalf("expected result dropped path=dropped, got %s path=%s", log.Result, log.Path)
		}
		rawAfter, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
		if !bytes.Equal(rawAfter, raw) {
			t.Fatal("expected state unchanged")
		}
	})

	// 5. DISCOVER returns DISCOVERED with empty job_id -> discover_rpc
	t.Run("discover_discovered_empty_job_id", func(t *testing.T) {
		env := newTestEnv(nowSec)
		j := defaultJob(100)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       1.0,
			LastEvalDay: 99,
			NextEvalDay: 100,
			LastCnt:     5,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := env.trans.DefaultDiscoverResp
			resp.JobID = "" // empty job_id
			resp.Outcome = tp.OutcomeDiscovered
			return resp, nil
		}

		log := env.worker.Process(context.Background(), j)

		if log.DropReason != "discover_rpc" {
			t.Fatalf("expected drop_reason=discover_rpc, got %s", log.DropReason)
		}
		if log.Result != "dropped" || log.Path != "dropped" {
			t.Fatalf("expected result dropped path=dropped, got %s path=%s", log.Result, log.Path)
		}
		rawAfter, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
		if !bytes.Equal(rawAfter, raw) {
			t.Fatal("expected state unchanged")
		}
	})
}

// U-WO-13: Table of final outcomes OVERLOADED, SHUTTING_DOWN, RETRYABLE (transition_max_attempts=2):
// CAS shortens lease; generation +1; JobID and target kept; lease_until = now + requeue_delay;
// entry kept; no schedule Insert; result=deferred; lease_requeued=true; transition_requeued +1.
func TestU_WO_13(t *testing.T) {
	outcomes := []tp.Outcome{tp.OutcomeOverloaded, tp.OutcomeShuttingDown, tp.OutcomeRetryable}

	for _, outcome := range outcomes {
		t.Run(outcome.String(), func(t *testing.T) {
			nowSec := int64(100*60 + 20)
			env := newTestEnv(nowSec)
			env.cfg.TransitionMaxAttempts = 2
			env.cfg.TransitionRequeueDelayMs = 60000

			j := defaultJob(99)
			oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			st := state.State{
				Generation:  1,
				Score:       2.0,
				LastEvalDay: 97,
				NextEvalDay: 99,
				LastCnt:     4,
			}
			raw, err := state.Encode(st)
			if err != nil {
				t.Fatalf("state.Encode failed: %v", err)
			}
			if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
				t.Fatalf("stateStore.CAS failed: %v", err)
			}

			schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
				t.Fatalf("schedStore.Insert failed: %v", err)
			}

			env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
			env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
			env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

			claim := captureClaim(t, env)

			env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
				resp := env.trans.DefaultTransitionResp
				resp.JobID = req.JobID
				resp.Outcome = outcome
				return resp, nil
			}

			casBefore := env.stateStore.CASCalls()
			insertsBefore := env.schedStore.InsertCalls()
			deletesBefore := env.schedStore.DeleteKeyCalls()
			requeuedBefore := env.metrics.Snapshot(0, 0).TransitionRequeued

			log := env.worker.Process(context.Background(), j)

			if log.Path != "transition" {
				t.Fatalf("expected path=transition, got %s", log.Path)
			}
			if log.DropReason != "" {
				t.Fatalf("expected drop_reason=\"\", got %s", log.DropReason)
			}
			if log.TransitionOutcome != outcome.String() {
				t.Fatalf("expected transition_outcome=%s, got %s", outcome.String(), log.TransitionOutcome)
			}
			if log.Result != "deferred" {
				t.Fatalf("expected result=deferred, got %s", log.Result)
			}
			if !log.LeaseRequeued {
				t.Fatal("expected lease_requeued=true")
			}
			if claim.State == nil || claim.State.Pending == nil {
				t.Fatal("expected captured claim with PENDING")
			}
			expectedGenAfter := claim.State.Generation + 1
			if log.GenAfter == nil || *log.GenAfter != expectedGenAfter {
				t.Fatalf("expected gen_after=%d, got %v", expectedGenAfter, log.GenAfter)
			}

			if env.trans.DiscoverCalls != 1 {
				t.Fatalf("expected 1 DISCOVER call, got %d", env.trans.DiscoverCalls)
			}
			if env.trans.TransitionCalls != 2 {
				t.Fatalf("expected 2 TRANSITION calls, got %d", env.trans.TransitionCalls)
			}
			if env.stateStore.CASCalls()-casBefore != 2 {
				t.Fatalf("expected stateStore.CASCalls to increase by 2 (CAS1 and requeue CAS), got %d", env.stateStore.CASCalls()-casBefore)
			}

			if len(env.trans.TransitionRequests) != 2 {
				t.Fatalf("expected 2 TransitionRequests, got %d", len(env.trans.TransitionRequests))
			}
			for idx, req := range env.trans.TransitionRequests {
				if req.JobID != claim.State.Pending.JobID {
					t.Fatalf("request %d: expected JobID %s, got %s", idx, claim.State.Pending.JobID, req.JobID)
				}
			}

			// raw state after job byte-identical to state.Encode of claim with Gen+1 and LeaseUntil=now+requeue_delay
			nowMs := uint64(nowSec * 1000)
			expectedState := *claim.State
			expectedState.Generation = claim.State.Generation + 1
			pCopy := *claim.State.Pending
			pCopy.LeaseUntilUnixMs = nowMs + 60000
			expectedState.Pending = &pCopy

			expectedRaw, err := state.Encode(expectedState)
			if err != nil {
				t.Fatalf("state.Encode expectedState failed: %v", err)
			}

			rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
			if err != nil {
				t.Fatalf("stateStore.Read failed: %v", err)
			}
			if !bytes.Equal(rawAfter, expectedRaw) {
				t.Fatal("expected raw state after job to match byte-for-byte encoded expectedState")
			}

			// Entry 99 kept
			hasKey, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
			if err != nil || !hasKey {
				t.Fatalf("expected entry 99 kept, hasKey=%v err=%v", hasKey, err)
			}

			// InsertCalls and DeleteKeyCalls unchanged
			if env.schedStore.InsertCalls() != insertsBefore {
				t.Fatalf("expected no schedule insert, got before=%d after=%d", insertsBefore, env.schedStore.InsertCalls())
			}
			if env.schedStore.DeleteKeyCalls() != deletesBefore {
				t.Fatalf("expected no schedule delete_key, got before=%d after=%d", deletesBefore, env.schedStore.DeleteKeyCalls())
			}

			if env.metrics.Snapshot(0, 0).TransitionRequeued != requeuedBefore+1 {
				t.Fatalf("expected transition_requeued +1, got before=%d after=%d", requeuedBefore, env.metrics.Snapshot(0, 0).TransitionRequeued)
			}
		})
	}
}

// U-WO-14: Final outcome BUSY and UNKNOWN:
// no CAS after CAS1; raw PENDING matches bytes right after CAS1; lease_requeued=false.
func TestU_WO_14(t *testing.T) {
	outcomes := []tp.Outcome{tp.OutcomeBusy, tp.OutcomeUnknown}

	for _, outcome := range outcomes {
		t.Run(outcome.String(), func(t *testing.T) {
			nowSec := int64(100*60 + 20)
			env := newTestEnv(nowSec)

			j := defaultJob(99)
			oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			st := state.State{
				Generation:  1,
				Score:       2.0,
				LastEvalDay: 97,
				NextEvalDay: 99,
				LastCnt:     4,
			}
			raw, err := state.Encode(st)
			if err != nil {
				t.Fatalf("state.Encode failed: %v", err)
			}
			if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
				t.Fatalf("stateStore.CAS failed: %v", err)
			}

			schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
			if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
				t.Fatalf("schedStore.Insert failed: %v", err)
			}

			env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
			env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
			env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

			claim := captureClaim(t, env)

			var rawAfterCAS1 []byte
			env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
				// Capture raw state after CAS1
				rawAfterCAS1, _ = env.stateStore.Read(ctx, oidState, j.Key)
				resp := env.trans.DefaultTransitionResp
				resp.JobID = req.JobID
				resp.Outcome = outcome
				return resp, nil
			}

			casCallsBefore := env.stateStore.CASCalls()

			log := env.worker.Process(context.Background(), j)

			if log.Result != "deferred" || log.Path != "transition" || log.DropReason != "" || log.TransitionOutcome != outcome.String() {
				t.Fatalf("expected result=deferred path=transition drop_reason=\"\" outcome=%s, got result=%s path=%s drop_reason=%s outcome=%s",
					outcome.String(), log.Result, log.Path, log.DropReason, log.TransitionOutcome)
			}
			if log.LeaseRequeued {
				t.Fatal("expected lease_requeued=false")
			}
			if env.trans.DiscoverCalls != 1 {
				t.Fatalf("expected 1 DISCOVER call, got %d", env.trans.DiscoverCalls)
			}
			expectedTransCalls := 1
			if outcome == tp.OutcomeBusy {
				expectedTransCalls = env.cfg.TransitionMaxAttempts
			}
			if env.trans.TransitionCalls != expectedTransCalls {
				t.Fatalf("expected %d TRANSITION calls, got %d", expectedTransCalls, env.trans.TransitionCalls)
			}
			// Only CAS1 was executed (1 call)
			if env.stateStore.CASCalls()-casCallsBefore != 1 {
				t.Fatalf("expected exactly 1 CAS call (CAS1), got %d", env.stateStore.CASCalls()-casCallsBefore)
			}

			rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
			if err != nil {
				t.Fatalf("stateStore.Read failed: %v", err)
			}
			if !bytes.Equal(rawAfter, rawAfterCAS1) {
				t.Fatal("expected raw PENDING to match exact bytes after CAS1")
			}
			stAfter, _ := state.Decode(rawAfter)
			if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
				t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
			}
			hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
			if !hasEntry {
				t.Fatal("expected schedule entry 99 kept")
			}
		})
	}
}

// U-WO-15: Lease shortening does not extend:
// now + requeue_delay >= current lease_until -> no CAS, deferred, lease_requeued=false.
func TestU_WO_15(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)
	env.cfg.TransitionRequeueDelayMs = 60000

	j := defaultJob(99)
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	st := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	raw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	claim := captureClaim(t, env)

	// During transition, advance clock so that now + requeue_delay >= lease_until
	// Initial lease_ms is 3600000. If we advance clock by 3550000 ms, remaining lease is 50000 ms (< 60000 ms requeue_delay).
	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		env.clk.Advance(3550 * time.Second)
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeOverloaded
		return resp, nil
	}

	casCallsBefore := env.stateStore.CASCalls()

	log := env.worker.Process(context.Background(), j)

	if log.Result != "deferred" || log.Path != "transition" || log.DropReason != "" || log.TransitionOutcome != "OVERLOADED" {
		t.Fatalf("expected result=deferred path=transition drop_reason=\"\" outcome=OVERLOADED, got result=%s path=%s drop_reason=%s outcome=%s",
			log.Result, log.Path, log.DropReason, log.TransitionOutcome)
	}
	if log.LeaseRequeued {
		t.Fatal("expected lease_requeued=false")
	}
	if env.trans.DiscoverCalls != 1 {
		t.Fatalf("expected 1 DISCOVER call, got %d", env.trans.DiscoverCalls)
	}
	if env.trans.TransitionCalls != 1 {
		t.Fatalf("expected 1 TRANSITION call, got %d", env.trans.TransitionCalls)
	}
	// No CAS after CAS1
	if env.stateStore.CASCalls()-casCallsBefore != 1 {
		t.Fatalf("expected no CAS after CAS1, got %d", env.stateStore.CASCalls()-casCallsBefore)
	}
	rawAfter, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
	stAfter, _ := state.Decode(rawAfter)
	if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
		t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
	}
	hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
	if !hasEntry {
		t.Fatal("expected schedule entry 99 kept")
	}
}

// U-WO-16: CAS shortening lease error handling:
// conflict -> result=conflict, no further write;
// unknown but applied -> deferred, lease_requeued=true;
// unknown not applied -> dropped cas_unknown_not_applied.
func TestU_WO_16(t *testing.T) {
	nowSec := int64(100*60 + 20)

	// 1. Conflict on lease shortening CAS
	t.Run("conflict", func(t *testing.T) {
		env := newTestEnv(nowSec)
		env.cfg.TransitionRequeueDelayMs = 60000

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := env.trans.DefaultTransitionResp
			resp.JobID = req.JobID
			resp.Outcome = tp.OutcomeOverloaded
			return resp, nil
		}

		// Inject conflict only on the second CAS (requeue CAS)
		casCount := 0
		env.stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
			casCount++
			if casCount == 2 {
				return store.ErrCASConflict
			}
			return nil
		}

		claim := captureClaim(t, env)
		log := env.worker.Process(context.Background(), j)
		if log.Result != "conflict" || log.Path != "transition" || log.DropReason != "" {
			t.Fatalf("expected result=conflict path=transition drop_reason=\"\", got result=%s path=%s drop_reason=%s", log.Result, log.Path, log.DropReason)
		}
		rawAfter, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
		stAfter, _ := state.Decode(rawAfter)
		if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
			t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if !hasEntry {
			t.Fatal("expected schedule entry 99 kept")
		}
	})

	// 2. Unknown outcome but applied
	t.Run("unknown_applied", func(t *testing.T) {
		env := newTestEnv(nowSec)
		env.cfg.TransitionRequeueDelayMs = 60000

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := env.trans.DefaultTransitionResp
			resp.JobID = req.JobID
			resp.Outcome = tp.OutcomeOverloaded
			return resp, nil
		}

		casCount := 0
		env.stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
			casCount++
			if casCount == 2 {
				// Apply it anyway to the underlying store via CAS, then return ErrUnknownOutcome
				if err := env.stateStore.CAS(context.Background(), oid, key, cur, next); err != nil {
					t.Fatalf("internal CAS failed: %v", err)
				}
				return store.ErrUnknownOutcome
			}
			return nil
		}

		claim := captureClaim(t, env)
		log := env.worker.Process(context.Background(), j)
		if log.Result != "deferred" || !log.LeaseRequeued || log.Path != "transition" || log.DropReason != "" {
			t.Fatalf("expected deferred/lease_requeued=true path=transition drop_reason=\"\", got result=%s lease_requeued=%v path=%s drop_reason=%s",
				log.Result, log.LeaseRequeued, log.Path, log.DropReason)
		}
		rawAfter, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
		stAfter, _ := state.Decode(rawAfter)
		if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
			t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if !hasEntry {
			t.Fatal("expected schedule entry 99 kept")
		}
	})

	// 3. Unknown outcome not applied
	t.Run("unknown_not_applied", func(t *testing.T) {
		env := newTestEnv(nowSec)
		env.cfg.TransitionRequeueDelayMs = 60000

		j := defaultJob(99)
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 97,
			NextEvalDay: 99,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		schedOID99 := scheduleOID(99, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID99, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			resp := env.trans.DefaultTransitionResp
			resp.JobID = req.JobID
			resp.Outcome = tp.OutcomeOverloaded
			return resp, nil
		}

		casCount := 0
		env.stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
			casCount++
			if casCount == 2 {
				// Do not apply to store, return ErrUnknownOutcome
				return store.ErrUnknownOutcome
			}
			return nil
		}

		claim := captureClaim(t, env)
		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "cas_unknown_not_applied" || log.Path != "transition" {
			t.Fatalf("expected dropped/cas_unknown_not_applied path=transition, got result=%s drop_reason=%s path=%s", log.Result, log.DropReason, log.Path)
		}
		rawAfter, _ := env.stateStore.Read(context.Background(), oidState, j.Key)
		stAfter, _ := state.Decode(rawAfter)
		if stAfter.Pending == nil || stAfter.Pending.JobID != claim.State.Pending.JobID {
			t.Fatalf("expected PENDING with JobID %v, got %+v", claim.State.Pending.JobID, stAfter.Pending)
		}
		hasEntry, _ := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
		if !hasEntry {
			t.Fatal("expected schedule entry 99 kept")
		}
	})
}

// stopBlockedLane releases the transition barrier, waits for submitters that may still be blocked in Submit, and only
// then closes and waits for the lane. It never closes the lane while a submitter is pending, so a failed assertion
// ends the test with FAIL instead of a send-on-closed-channel panic or a hang.
func stopBlockedLane(t *testing.T, lane *TransitionLane, release func(), submitters ...<-chan struct{}) {
	release()
	for _, ch := range submitters {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Errorf("stopBlockedLane: timed out waiting for submitter")
			return
		}
	}
	lane.Close()
	done := make(chan struct{})
	go func() {
		lane.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Errorf("stopBlockedLane: timed out waiting for lane.Wait")
	}
}

// U-WO-18: Lane size 1: job A transition blocked in TransitionFunc; job B recalc (different K) via Handle completes and emits log while A is blocked; unblock A -> A committed; exactly 1 log per job
func TestU_WO_18(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)

	unblockA := make(chan struct{})
	releaseA := sync.OnceFunc(func() { close(unblockA) })
	lane := NewTransitionLane(1, 10, env.metrics)
	lane.Start(context.Background())
	defer stopBlockedLane(t, lane, releaseA)
	env.worker.SetTransitionLane(lane)

	// Setup Job A (transition)
	jA := defaultJob(99)
	jA.Key = "k_trans"
	oidStateA := protocol.StateOID(jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	stA := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	rawA, err := state.Encode(stA)
	if err != nil {
		t.Fatalf("state.Encode A failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidStateA, jA.Key, nil, rawA); err != nil {
		t.Fatalf("stateStore.CAS A failed: %v", err)
	}
	schedOIDA := scheduleOID(99, jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOIDA, jA.Key); err != nil {
		t.Fatalf("schedStore.Insert A failed: %v", err)
	}

	// Setup Job B (recalc)
	jB := defaultJob(99)
	jB.Key = "k_recalc"
	oidStateB := protocol.StateOID(jB.Tenant, jB.BucketInstance, jB.ShardVersion, jB.Shard)
	stB := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 98,
		NextEvalDay: 99,
		LastCnt:     2,
	}
	rawB, err := state.Encode(stB)
	if err != nil {
		t.Fatalf("state.Encode B failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidStateB, jB.Key, nil, rawB); err != nil {
		t.Fatalf("stateStore.CAS B failed: %v", err)
	}
	schedOIDB := scheduleOID(99, jB.Tenant, jB.BucketInstance, jB.ShardVersion, jB.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOIDB, jB.Key); err != nil {
		t.Fatalf("schedStore.Insert B failed: %v", err)
	}
	// Give B access delta to stay hot (score >= 1.0)
	cntOIDB := protocol.CounterOID(jB.Tenant, jB.BucketInstance, jB.ShardVersion, 1, jB.Shard)
	env.counterStore.Set(cntOIDB, jB.Key, 4)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	claimA := captureClaim(t, env)
	blockA := make(chan struct{})
	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == jA.Key {
			close(blockA)
			<-unblockA
		}
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	var logsMu sync.Mutex
	logsA := []observability.JobLog{}
	logsB := []observability.JobLog{}

	emitA := func(l observability.JobLog) {
		logsMu.Lock()
		logsA = append(logsA, l)
		logsMu.Unlock()
	}
	emitB := func(l observability.JobLog) {
		logsMu.Lock()
		logsB = append(logsB, l)
		logsMu.Unlock()
	}

	// 1. Submit A. Since it transitions, Handle submits to lane and returns immediately.
	env.worker.Handle(context.Background(), jA, emitA)

	// Wait until A enters TransitionFunc and blocks
	select {
	case <-blockA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job A to block in TransitionFunc")
	}

	// Assert A has not emitted log yet
	logsMu.Lock()
	if len(logsA) != 0 {
		t.Fatalf("expected 0 logs for A while blocked, got %d", len(logsA))
	}
	logsMu.Unlock()

	// 2. Call Handle for B. Since B is recalc, Handle completes synchronously and calls emitB
	env.worker.Handle(context.Background(), jB, emitB)

	// Assert B completed and emitted log while A is still blocked!
	logsMu.Lock()
	if len(logsB) != 1 {
		t.Fatalf("expected 1 log for B, got %d", len(logsB))
	}
	if logsB[0].Path != "recalc" || logsB[0].Result != "committed" {
		t.Fatalf("expected B path=recalc result=committed, got path=%s result=%s", logsB[0].Path, logsB[0].Result)
	}
	if len(logsA) != 0 {
		t.Fatalf("expected still 0 logs for A, got %d", len(logsA))
	}
	logsMu.Unlock()

	// 3. Unblock A
	releaseA()

	// Wait for A to complete and emit log
	for i := 0; i < 100; i++ {
		logsMu.Lock()
		countA := len(logsA)
		logsMu.Unlock()
		if countA == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	logsMu.Lock()
	defer logsMu.Unlock()
	if len(logsA) != 1 {
		t.Fatalf("expected exactly 1 log for A, got %d", len(logsA))
	}
	if logsA[0].Path != "transition" || logsA[0].Result != "committed" || logsA[0].DropReason != "" {
		t.Fatalf("expected A path=transition result=committed drop_reason=\"\", got path=%s result=%s drop_reason=%s", logsA[0].Path, logsA[0].Result, logsA[0].DropReason)
	}
	if claimA.State == nil {
		t.Fatal("expected claimA")
	}
	hasEntryA, _ := env.schedStore.HasKey(context.Background(), schedOIDA, jA.Key)
	if hasEntryA {
		t.Fatal("expected entry A deleted after commit")
	}
	if len(logsB) != 1 {
		t.Fatalf("expected exactly 1 log for B, got %d", len(logsB))
	}
}

// U-WO-19: Inflight: while A is waiting/running in lane, TryAdd(key A) returns false; after A's log is emitted, TryAdd returns true; inflight removed before emit
func TestU_WO_19(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)

	unblockA := make(chan struct{})
	releaseA := sync.OnceFunc(func() { close(unblockA) })
	lane := NewTransitionLane(1, 10, env.metrics)
	lane.Start(context.Background())
	defer stopBlockedLane(t, lane, releaseA)
	env.worker.SetTransitionLane(lane)

	jA := defaultJob(99)
	oidStateA := protocol.StateOID(jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	stA := state.State{
		Generation:  1,
		Score:       2.0,
		LastEvalDay: 97,
		NextEvalDay: 99,
		LastCnt:     4,
	}
	rawA, _ := state.Encode(stA)
	_ = env.stateStore.CAS(context.Background(), oidStateA, jA.Key, nil, rawA)
	schedOIDA := scheduleOID(99, jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOIDA, jA.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	claimA := captureClaim(t, env)
	blockA := make(chan struct{})
	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		close(blockA)
		<-unblockA
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	// Add key A to inflight before Handle (fast worker simulation)
	if !env.inf.TryAdd(jA.InflightKey()) {
		t.Fatal("expected TryAdd to succeed initially")
	}

	emitCalled := make(chan struct{})
	var emitLog observability.JobLog
	emitA := func(l observability.JobLog) {
		emitLog = l
		// WI5: verify inflight key was ALREADY removed before emit is called!
		if !env.inf.TryAdd(jA.InflightKey()) {
			t.Errorf("expected inflight to be removed before emit")
		} else {
			env.inf.Remove(jA.InflightKey())
		}
		close(emitCalled)
	}

	env.worker.Handle(context.Background(), jA, emitA)

	select {
	case <-blockA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blockA")
	}

	// While A is blocked in lane, TryAdd must return false
	if env.inf.TryAdd(jA.InflightKey()) {
		t.Fatal("expected TryAdd to fail while A is running in lane")
	}

	releaseA()

	select {
	case <-emitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for emitCalled")
	}

	if emitLog.Result != "committed" || emitLog.Path != "transition" || emitLog.DropReason != "" {
		t.Fatalf("expected committed path=transition drop_reason=\"\", got %s path=%s drop_reason=%s", emitLog.Result, emitLog.Path, emitLog.DropReason)
	}
	if claimA.State == nil {
		t.Fatal("expected claimA")
	}
	hasEntryA, _ := env.schedStore.HasKey(context.Background(), schedOIDA, jA.Key)
	if hasEntryA {
		t.Fatal("expected entry A deleted after commit")
	}

	// After emit, TryAdd must succeed
	if !env.inf.TryAdd(jA.InflightKey()) {
		t.Fatal("expected TryAdd to succeed after emit")
	}
}

// U-WO-20: Lease calculated at CAS1 in lane: lane busy with A; C waits; clock advances 10 minutes before C runs;
// C's CAS1 not called while waiting; C's lease_until = clock at CAS1 + lease_ms; C's lane_wait_ms >= 0 and not null
func TestU_WO_20(t *testing.T) {
	ds := int64(86400)
	nowSec := int64(100*86400 + 1000)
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

	unblockA := make(chan struct{})
	releaseA := sync.OnceFunc(func() { close(unblockA) })
	lane := NewTransitionLane(1, 10, metrics)
	lane.Start(context.Background())
	defer stopBlockedLane(t, lane, releaseA)
	w.SetTransitionLane(lane)

	// Job A
	jA := job.Job{Day: 99, Tenant: "", BucketInstance: "b1", ShardVersion: 0, Shard: 0, Key: "k_A"}
	oidStateA := protocol.StateOID(jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	stA := state.State{Generation: 1, Score: 2.0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 4}
	rawA, _ := state.Encode(stA)
	_ = stateStore.CAS(context.Background(), oidStateA, jA.Key, nil, rawA)
	schedOIDA := scheduleOID(99, jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	_ = schedStore.Insert(context.Background(), schedOIDA, jA.Key)

	// Job C
	jC := job.Job{Day: 99, Tenant: "", BucketInstance: "b1", ShardVersion: 0, Shard: 0, Key: "k_C"}
	oidStateC := protocol.StateOID(jC.Tenant, jC.BucketInstance, jC.ShardVersion, jC.Shard)
	stC := state.State{Generation: 1, Score: 2.0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 4}
	rawC, _ := state.Encode(stC)
	_ = stateStore.CAS(context.Background(), oidStateC, jC.Key, nil, rawC)
	schedOIDC := scheduleOID(99, jC.Tenant, jC.BucketInstance, jC.ShardVersion, jC.Shard)
	_ = schedStore.Insert(context.Background(), schedOIDC, jC.Key)

	trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	blockA := make(chan struct{})

	var cas1CountC atomic.Int32
	var capturedLeaseUntilC uint64

	stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
		if key == jC.Key {
			st, err := state.Decode(next)
			if err == nil && st.Pending != nil {
				cas1CountC.Add(1)
				capturedLeaseUntilC = st.Pending.LeaseUntilUnixMs
			}
		}
		return nil
	}

	trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == jA.Key {
			close(blockA)
			<-unblockA
		}
		resp := trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	w.Handle(context.Background(), jA, func(l observability.JobLog) {})

	select {
	case <-blockA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blockA")
	}

	// Submit C while A occupies lane
	doneC := make(chan struct{})
	var logC observability.JobLog
	w.Handle(context.Background(), jC, func(l observability.JobLog) {
		logC = l
		close(doneC)
	})

	// While C is waiting in lane, verify CAS1 for C was NOT called
	if cas1CountC.Load() != 0 {
		t.Fatalf("expected 0 CAS1 calls for C while waiting, got %d", cas1CountC.Load())
	}

	// Advance clock by 10 minutes (600 seconds)
	clk.Set(time.Unix(nowSec+600, 0))
	expectedLeaseUntil := uint64((nowSec+600)*1000) + uint64(cfg.LeaseMs)

	// Unblock A so C runs
	releaseA()

	select {
	case <-doneC:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for C to complete")
	}

	if logC.Result != "committed" || logC.Path != "transition" || logC.DropReason != "" {
		t.Fatalf("expected C committed path=transition drop_reason=\"\", got %s path=%s drop_reason=%s", logC.Result, logC.Path, logC.DropReason)
	}
	hasEntryC, _ := schedStore.HasKey(context.Background(), schedOIDC, jC.Key)
	if hasEntryC {
		t.Fatal("expected entry C deleted after commit")
	}
	if logC.LaneWaitMs == nil {
		t.Fatal("expected C lane_wait_ms != nil")
	}
	if *logC.LaneWaitMs < 0 {
		t.Fatalf("expected C lane_wait_ms >= 0, got %d", *logC.LaneWaitMs)
	}

	if cas1CountC.Load() == 0 {
		t.Fatal("expected CAS1 to have been called for C")
	}
	if capturedLeaseUntilC != expectedLeaseUntil {
		t.Fatalf("expected lease_until=%d, got %d", expectedLeaseUntil, capturedLeaseUntilC)
	}
}

// U-WO-21: Task waiting in lane across day boundary: drop transition_day_changed; no CAS1; no TRANSITION; state unchanged; entry kept; inflight removed
func TestU_WO_21(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)

	unblockA := make(chan struct{})
	releaseA := sync.OnceFunc(func() { close(unblockA) })
	lane := NewTransitionLane(1, 10, env.metrics)
	lane.Start(context.Background())
	defer stopBlockedLane(t, lane, releaseA)
	env.worker.SetTransitionLane(lane)

	// Job A
	jA := defaultJob(99)
	jA.Key = "k_A"
	oidStateA := protocol.StateOID(jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	stA := state.State{Generation: 1, Score: 2.0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 4}
	rawA, _ := state.Encode(stA)
	_ = env.stateStore.CAS(context.Background(), oidStateA, jA.Key, nil, rawA)
	schedOIDA := scheduleOID(99, jA.Tenant, jA.BucketInstance, jA.ShardVersion, jA.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOIDA, jA.Key)

	// Job C
	jC := defaultJob(99)
	jC.Key = "k_C"
	oidStateC := protocol.StateOID(jC.Tenant, jC.BucketInstance, jC.ShardVersion, jC.Shard)
	stC := state.State{Generation: 1, Score: 2.0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 4}
	rawC, _ := state.Encode(stC)
	_ = env.stateStore.CAS(context.Background(), oidStateC, jC.Key, nil, rawC)
	schedOIDC := scheduleOID(99, jC.Tenant, jC.BucketInstance, jC.ShardVersion, jC.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOIDC, jC.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	blockA := make(chan struct{})

	var cas1CountC atomic.Int32
	var transitionCallsC atomic.Int32

	env.stateStore.CASHook = func(n int, oid, key string, cur, next []byte) error {
		if key == jC.Key {
			cas1CountC.Add(1)
		}
		return nil
	}

	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == jA.Key {
			close(blockA)
			<-unblockA
		}
		if string(req.Key) == jC.Key {
			transitionCallsC.Add(1)
		}
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	env.worker.Handle(context.Background(), jA, func(l observability.JobLog) {})

	select {
	case <-blockA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blockA")
	}

	// Add C to inflight and submit
	env.inf.TryAdd(jC.InflightKey())
	doneC := make(chan struct{})
	var logC observability.JobLog
	env.worker.Handle(context.Background(), jC, func(l observability.JobLog) {
		logC = l
		close(doneC)
	})

	// Advance clock to day 101 (new day)
	env.clk.Set(time.Unix(101*60+10, 0))

	releaseA()

	select {
	case <-doneC:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for C")
	}

	if logC.Result != "dropped" || logC.DropReason != "transition_day_changed" {
		t.Fatalf("expected dropped/transition_day_changed, got result=%s drop_reason=%s", logC.Result, logC.DropReason)
	}

	if cas1CountC.Load() != 0 {
		t.Fatalf("expected 0 CAS1 for C, got %d", cas1CountC.Load())
	}
	if transitionCallsC.Load() != 0 {
		t.Fatalf("expected 0 TRANSITION calls for C, got %d", transitionCallsC.Load())
	}

	// State of C unchanged
	rawCurrentC, err := env.stateStore.Read(context.Background(), oidStateC, jC.Key)
	if err != nil {
		t.Fatalf("stateStore.Read C failed: %v", err)
	}
	if !bytes.Equal(rawCurrentC, rawC) {
		t.Fatal("expected state of C to be unchanged")
	}

	// Schedule entry kept
	hasC, err := env.schedStore.HasKey(context.Background(), schedOIDC, jC.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey C failed: %v", err)
	}
	if !hasC {
		t.Fatal("expected schedule entry for C to be kept")
	}

	// Inflight removed
	if !env.inf.TryAdd(jC.InflightKey()) {
		t.Fatal("expected inflight to be removed for C")
	}
}

// U-WO-22: Lane size 2, two tasks of the same Worker run concurrently with BUSY then COMPLETED: both committed; measured 2 concurrent TRANSITION; race-free
func TestU_WO_22(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)

	lane := NewTransitionLane(2, 10, env.metrics)
	lane.Start(context.Background())
	defer func() {
		lane.Close()
		lane.Wait()
	}()
	env.worker.SetTransitionLane(lane)

	// Job 1
	j1 := defaultJob(99)
	j1.Key = "k_1"
	oidState1 := protocol.StateOID(j1.Tenant, j1.BucketInstance, j1.ShardVersion, j1.Shard)
	st1 := state.State{Generation: 1, Score: 2.0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 4}
	raw1, _ := state.Encode(st1)
	_ = env.stateStore.CAS(context.Background(), oidState1, j1.Key, nil, raw1)
	schedOID1 := scheduleOID(99, j1.Tenant, j1.BucketInstance, j1.ShardVersion, j1.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID1, j1.Key)

	// Job 2
	j2 := defaultJob(99)
	j2.Key = "k_2"
	oidState2 := protocol.StateOID(j2.Tenant, j2.BucketInstance, j2.ShardVersion, j2.Shard)
	st2 := state.State{Generation: 1, Score: 2.0, LastEvalDay: 97, NextEvalDay: 99, LastCnt: 4}
	raw2, _ := state.Encode(st2)
	_ = env.stateStore.CAS(context.Background(), oidState2, j2.Key, nil, raw2)
	schedOID2 := scheduleOID(99, j2.Tenant, j2.BucketInstance, j2.ShardVersion, j2.Shard)
	_ = env.schedStore.Insert(context.Background(), schedOID2, j2.Key)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	var curConcurrent atomic.Int64
	var maxConcurrent atomic.Int64
	barrier := make(chan struct{})
	var inBarrier atomic.Int64

	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		c := curConcurrent.Add(1)
		defer curConcurrent.Add(-1)
		for {
			m := maxConcurrent.Load()
			if c > m {
				if maxConcurrent.CompareAndSwap(m, c) {
					break
				}
			} else {
				break
			}
		}

		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID

		// Attempt 1: synchronize in barrier, observe concurrency 2, return BUSY
		if n := inBarrier.Add(1); n <= 2 {
			if n == 2 {
				close(barrier)
			}
			select {
			case <-barrier:
			case <-time.After(2 * time.Second):
			}
			resp.Outcome = tp.OutcomeBusy
			return resp, nil
		}

		// Attempt 2: retry succeeded
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	var wg sync.WaitGroup
	wg.Add(2)
	var log1, log2 observability.JobLog

	env.worker.Handle(context.Background(), j1, func(l observability.JobLog) {
		log1 = l
		wg.Done()
	})
	env.worker.Handle(context.Background(), j2, func(l observability.JobLog) {
		log2 = l
		wg.Done()
	})

	wg.Wait()

	if maxConcurrent.Load() < 2 {
		t.Fatalf("expected max concurrent transitions >= 2, got %d", maxConcurrent.Load())
	}
	if log1.Result != "committed" || log1.Path != "transition" || log1.DropReason != "" {
		t.Fatalf("expected job 1 committed path=transition drop_reason=\"\", got %s path=%s drop_reason=%s", log1.Result, log1.Path, log1.DropReason)
	}
	if log2.Result != "committed" || log2.Path != "transition" || log2.DropReason != "" {
		t.Fatalf("expected job 2 committed path=transition drop_reason=\"\", got %s path=%s drop_reason=%s", log2.Result, log2.Path, log2.DropReason)
	}
	hasEntry1, _ := env.schedStore.HasKey(context.Background(), schedOID1, j1.Key)
	if hasEntry1 {
		t.Fatal("expected entry 1 deleted")
	}
	hasEntry2, _ := env.schedStore.HasKey(context.Background(), schedOID2, j2.Key)
	if hasEntry2 {
		t.Fatal("expected entry 2 deleted")
	}
}

// U-WO-27: Synchronous path (Process, lane nil), transition branch: (a) DISCOVER changes clock to next day then returns DISCOVERED needing transition -> result=dropped, drop_reason=transition_day_changed, path=transition; 1 DISCOVER; 0 TRANSITION; 0 CAS; state byte unchanged; entry kept; 0 Insert/DeleteKey schedule; (b) DISCOVER changes clock to before epoch (DayIndex error) -> same outcome
func TestU_WO_27(t *testing.T) {
	// (a) DISCOVER changes clock to next day
	{
		nowSec := int64(100*60 + 20) // day 100 with ds = 60
		env := newTestEnv(nowSec)

		j := defaultJob(100)
		j.Key = "k_uwo27a"
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 98,
			NextEvalDay: 100,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		casBefore := env.stateStore.CASCalls()
		insertCallsBefore := env.schedStore.InsertCalls()
		deleteCallsBefore := env.schedStore.DeleteKeyCalls()

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			// Change clock to next day: day 101
			env.clk.Set(time.Unix(101*60+10, 0))
			resp := env.trans.DefaultDiscoverResp
			resp.JobID = req.JobID
			return resp, nil
		}

		log := env.worker.Process(context.Background(), j)

		if log.Result != "dropped" || log.DropReason != "transition_day_changed" || log.Path != "transition" {
			t.Fatalf("subcase (a): expected result=dropped, drop_reason=transition_day_changed, path=transition; got result=%s, drop_reason=%s, path=%s",
				log.Result, log.DropReason, log.Path)
		}
		if env.trans.DiscoverCalls != 1 {
			t.Fatalf("subcase (a): expected 1 DISCOVER call, got %d", env.trans.DiscoverCalls)
		}
		if env.trans.TransitionCalls != 0 {
			t.Fatalf("subcase (a): expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
		}
		if env.stateStore.CASCalls()-casBefore != 0 {
			t.Fatalf("subcase (a): expected 0 CAS calls, got %d", env.stateStore.CASCalls()-casBefore)
		}
		rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
		if err != nil {
			t.Fatalf("subcase (a): stateStore.Read failed: %v", err)
		}
		if !bytes.Equal(rawAfter, raw) {
			t.Fatalf("subcase (a): expected state byte unchanged")
		}
		hasKey, err := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if err != nil {
			t.Fatalf("subcase (a): schedStore.HasKey failed: %v", err)
		}
		if !hasKey {
			t.Fatalf("subcase (a): expected schedule entry kept")
		}
		if env.schedStore.InsertCalls()-insertCallsBefore != 0 {
			t.Fatalf("subcase (a): expected 0 Insert schedule calls, got %d", env.schedStore.InsertCalls()-insertCallsBefore)
		}
		if env.schedStore.DeleteKeyCalls()-deleteCallsBefore != 0 {
			t.Fatalf("subcase (a): expected 0 DeleteKey schedule calls, got %d", env.schedStore.DeleteKeyCalls()-deleteCallsBefore)
		}
	}

	// (b) DISCOVER changes clock to before epoch (DayIndex error)
	{
		nowSec := int64(100*60 + 20)
		env := newTestEnv(nowSec)

		j := defaultJob(100)
		j.Key = "k_uwo27b"
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 98,
			NextEvalDay: 100,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode failed: %v", err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}

		casBefore := env.stateStore.CASCalls()
		insertCallsBefore := env.schedStore.InsertCalls()
		deleteCallsBefore := env.schedStore.DeleteKeyCalls()

		env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
		env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
		env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

		env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
			// Change clock to before epoch: negative timestamp causes DayIndex error
			env.clk.Set(time.Unix(-100, 0))
			resp := env.trans.DefaultDiscoverResp
			resp.JobID = req.JobID
			return resp, nil
		}

		log := env.worker.Process(context.Background(), j)

		if log.Result != "dropped" || log.DropReason != "transition_day_changed" || log.Path != "transition" {
			t.Fatalf("subcase (b): expected result=dropped, drop_reason=transition_day_changed, path=transition; got result=%s, drop_reason=%s, path=%s",
				log.Result, log.DropReason, log.Path)
		}
		if env.trans.DiscoverCalls != 1 {
			t.Fatalf("subcase (b): expected 1 DISCOVER call, got %d", env.trans.DiscoverCalls)
		}
		if env.trans.TransitionCalls != 0 {
			t.Fatalf("subcase (b): expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
		}
		if env.stateStore.CASCalls()-casBefore != 0 {
			t.Fatalf("subcase (b): expected 0 CAS calls, got %d", env.stateStore.CASCalls()-casBefore)
		}
		rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
		if err != nil {
			t.Fatalf("subcase (b): stateStore.Read failed: %v", err)
		}
		if !bytes.Equal(rawAfter, raw) {
			t.Fatalf("subcase (b): expected state byte unchanged")
		}
		hasKey, err := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
		if err != nil {
			t.Fatalf("subcase (b): schedStore.HasKey failed: %v", err)
		}
		if !hasKey {
			t.Fatalf("subcase (b): expected schedule entry kept")
		}
		if env.schedStore.InsertCalls()-insertCallsBefore != 0 {
			t.Fatalf("subcase (b): expected 0 Insert schedule calls, got %d", env.schedStore.InsertCalls()-insertCallsBefore)
		}
		if env.schedStore.DeleteKeyCalls()-deleteCallsBefore != 0 {
			t.Fatalf("subcase (b): expected 0 DeleteKey schedule calls, got %d", env.schedStore.DeleteKeyCalls()-deleteCallsBefore)
		}
	}
}

// U-WO-28: Synchronous path, resume branch (expired PENDING lease, class still differs from target): DISCOVER changes clock to next day -> result=dropped, drop_reason=transition_day_changed, path=resume; 0 CAS; 0 TRANSITION; old raw PENDING byte unchanged; entry kept
func TestU_WO_28(t *testing.T) {
	nowSec := int64(100*60 + 20) // day 100
	env := newTestEnv(nowSec)

	j := defaultJob(100)
	j.Key = "k_uwo28"
	oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	st := state.State{
		Generation:  1,
		Score:       0.5,
		LastEvalDay: 98,
		NextEvalDay: -1,
		LastCnt:     4,
		Pending: &state.Pending{
			LeaseUntilUnixMs: uint64((nowSec - 10) * 1000), // expired lease
			Target:           "COLD",
			JobID:            "0123456789abcdef",
		},
	}
	raw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
	if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	casBefore := env.stateStore.CASCalls()

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD" // differs from target "COLD"

	env.trans.DiscoverFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		// Change clock to next day: day 101
		env.clk.Set(time.Unix(101*60+10, 0))
		resp := env.trans.DefaultDiscoverResp
		resp.JobID = req.JobID
		return resp, nil
	}

	log := env.worker.Process(context.Background(), j)

	if log.Result != "dropped" || log.DropReason != "transition_day_changed" || log.Path != "resume" {
		t.Fatalf("expected result=dropped, drop_reason=transition_day_changed, path=resume; got result=%s, drop_reason=%s, path=%s",
			log.Result, log.DropReason, log.Path)
	}
	if env.trans.TransitionCalls != 0 {
		t.Fatalf("expected 0 TRANSITION calls, got %d", env.trans.TransitionCalls)
	}
	if env.stateStore.CASCalls()-casBefore != 0 {
		t.Fatalf("expected 0 CAS calls, got %d", env.stateStore.CASCalls()-casBefore)
	}
	rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
	if err != nil {
		t.Fatalf("stateStore.Read failed: %v", err)
	}
	if !bytes.Equal(rawAfter, raw) {
		t.Fatalf("expected old raw PENDING byte unchanged")
	}
	hasKey, err := env.schedStore.HasKey(context.Background(), schedOID, j.Key)
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !hasKey {
		t.Fatalf("expected schedule entry kept")
	}
}

// U-WO-29: Gauge lane size 1, capacity 1: A blocked in TransitionFunc, B in queue, C waiting to send (past beforeSend, Handle not returned) -> transition_lane_queued=1, transition_lane_active=1; unblock A, wait for all 3 logs, Close and Wait lane -> both gauges 0
func TestU_WO_29(t *testing.T) {
	nowSec := int64(100*60 + 20)
	env := newTestEnv(nowSec)

	unblockA := make(chan struct{})
	releaseA := sync.OnceFunc(func() { close(unblockA) })
	doneC := make(chan struct{})
	var cStarted atomic.Bool

	lane := NewTransitionLane(1, 1, env.metrics)
	lane.Start(context.Background())
	defer func() {
		if cStarted.Load() {
			stopBlockedLane(t, lane, releaseA, doneC)
		} else {
			stopBlockedLane(t, lane, releaseA)
		}
	}()
	env.worker.SetTransitionLane(lane)

	// Setup jobs A, B, C
	setupJob := func(key string) job.Job {
		j := defaultJob(100)
		j.Key = key
		oidState := protocol.StateOID(j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		st := state.State{
			Generation:  1,
			Score:       2.0,
			LastEvalDay: 98,
			NextEvalDay: 100,
			LastCnt:     4,
		}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("state.Encode %s failed: %v", key, err)
		}
		if err := env.stateStore.CAS(context.Background(), oidState, j.Key, nil, raw); err != nil {
			t.Fatalf("stateStore.CAS %s failed: %v", key, err)
		}
		schedOID := scheduleOID(100, j.Tenant, j.BucketInstance, j.ShardVersion, j.Shard)
		if err := env.schedStore.Insert(context.Background(), schedOID, j.Key); err != nil {
			t.Fatalf("schedStore.Insert %s failed: %v", key, err)
		}
		return j
	}

	jA := setupJob("k_A")
	jB := setupJob("k_B")
	jC := setupJob("k_C")

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent | tp.SnapshotIDTagReal | tp.SnapshotIsCurrent
	env.trans.DefaultDiscoverResp.StorageClass = "STANDARD"

	blockA := make(chan struct{})

	env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
		if string(req.Key) == jA.Key {
			close(blockA)
			<-unblockA
		}
		resp := env.trans.DefaultTransitionResp
		resp.JobID = req.JobID
		resp.Outcome = tp.OutcomeCompleted
		return resp, nil
	}

	var logsMu sync.Mutex
	logs := []observability.JobLog{}
	allLogsDone := make(chan struct{})

	emit := func(l observability.JobLog) {
		logsMu.Lock()
		logs = append(logs, l)
		if len(logs) == 3 {
			close(allLogsDone)
		}
		logsMu.Unlock()
	}

	// 1. Submit A: blocks in TransitionFunc
	env.worker.Handle(context.Background(), jA, emit)

	select {
	case <-blockA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job A to block in TransitionFunc")
	}

	// 2. Submit B: occupies channel buffer (capacity 1)
	env.worker.Handle(context.Background(), jB, emit)

	// 3. Set beforeSend seam and submit C in a separate goroutine
	cBeforeSend := make(chan struct{})
	lane.beforeSend = func() {
		close(cBeforeSend)
	}

	cStarted.Store(true)
	go func() {
		env.worker.Handle(context.Background(), jC, emit)
		close(doneC)
	}()

	select {
	case <-cBeforeSend:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for C to reach beforeSend")
	}

	// Verify Handle for C has not returned yet (still blocked on channel send)
	select {
	case <-doneC:
		t.Fatal("expected Handle for C to not have returned yet")
	default:
	}

	// Check gauges while C is waiting to send
	snap := env.metrics.Snapshot(0, 0)
	if snap.TransitionLaneActive != 1 {
		t.Fatalf("expected transition_lane_active = 1, got %d", snap.TransitionLaneActive)
	}
	if snap.TransitionLaneQueued != 1 {
		t.Fatalf("expected transition_lane_queued = 1, got %d", snap.TransitionLaneQueued)
	}

	// 4. Unblock A
	releaseA()

	// Wait for Handle of C to complete
	select {
	case <-doneC:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Handle of C to complete")
	}

	// Wait for all 3 logs
	select {
	case <-allLogsDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for all 3 logs")
	}

	// Close and Wait lane
	lane.Close()
	lane.Wait()

	snapFinal := env.metrics.Snapshot(0, 0)
	if snapFinal.TransitionLaneActive != 0 {
		t.Fatalf("expected final transition_lane_active = 0, got %d", snapFinal.TransitionLaneActive)
	}
	if snapFinal.TransitionLaneQueued != 0 {
		t.Fatalf("expected final transition_lane_queued = 0, got %d", snapFinal.TransitionLaneQueued)
	}
}
