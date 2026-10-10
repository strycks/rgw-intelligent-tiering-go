// Purpose: Unit tests for Worker optimizations (parallel reads/deletes, early defer, cache, lane).
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §4, §5, §6, §7, §8, §9.1 (U-WO-03..22).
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

	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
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
			Path:   log.Path,
			Result: log.Result,
		}, stAfter
	}

	parLog, parState := runTest(true)
	seqLog, seqState := runTest(false)

	if parLog.Result != "committed" || parLog.Path != "recalc" {
		t.Fatalf("expected path=recalc result=committed, got %+v", parLog)
	}
	if parLog != seqLog {
		t.Fatalf("parallel vs sequential log mismatch: par=%+v seq=%+v", parLog, seqLog)
	}
	if !bytes.Equal(parState, seqState) {
		t.Fatalf("parallel vs sequential state mismatch")
	}
}

type observabilityJobLog struct {
	Path   string
	Result string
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
	if log.Path != "gc" || log.Result != "committed" {
		t.Fatalf("expected path=gc result=committed, got path=%s result=%s", log.Path, log.Result)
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
	if log.Path != "gc" || log.Result != "conflict" {
		t.Fatalf("expected path=gc result=conflict, got path=%s result=%s", log.Path, log.Result)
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
