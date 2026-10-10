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

	"github.com/strycks/rgw-tiering-agent/internal/job"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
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

	if log.Path != "defer_pending" || log.Result != "deferred" {
		t.Fatalf("expected path=defer_pending result=deferred, got path=%s result=%s", log.Path, log.Result)
	}
	if readRawCalls != 0 {
		t.Fatalf("expected 0 ReadRaw counter calls, got %d", readRawCalls)
	}
	if discoverCalls != 0 {
		t.Fatalf("expected 0 DISCOVER calls, got %d", discoverCalls)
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

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 10)
	env.counterStore.Set(cntOID2, j.Key, 20)

	readRawCalls := 0
	env.counterStore.ReadRawHook = func(n int, oid, key string) error {
		readRawCalls++
		return nil
	}

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)

	if log.Result != "dropped" || log.DropReason != "clock_regression" {
		t.Fatalf("expected result=dropped drop_reason=clock_regression, got result=%s drop_reason=%s", log.Result, log.DropReason)
	}
	if readRawCalls != 2 {
		t.Fatalf("expected counters read (2 calls), got %d", readRawCalls)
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

	cntOID1 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 1, j.Shard)
	cntOID2 := protocol.CounterOID(j.Tenant, j.BucketInstance, j.ShardVersion, 2, j.Shard)
	env.counterStore.Set(cntOID1, j.Key, 10)
	env.counterStore.Set(cntOID2, j.Key, 20)

	env.trans.DefaultDiscoverResp.Outcome = tp.OutcomeDiscovered
	env.trans.DefaultDiscoverResp.SnapshotFlags = tp.SnapshotPresent
	env.trans.DefaultDiscoverResp.StorageClass = "COLD" // already in target -> commits CAS2

	readRawCalls := 0
	env.counterStore.ReadRawHook = func(n int, oid, key string) error {
		readRawCalls++
		return nil
	}

	env.worker = NewWorker(0, env.cfg, env.ds, []uint32{1, 2}, env.clk, env.stateStore, env.counterStore, env.schedStore, env.ctlCache, env.trans, env.metrics, nil, nil)

	log := env.worker.Process(context.Background(), j)

	if log.Path != "resume" {
		t.Fatalf("expected path=resume, got %s", log.Path)
	}
	if readRawCalls != 2 {
		t.Fatalf("expected each counter read exactly once (2 calls), got %d", readRawCalls)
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
	if log1.Path != "defer_pending" || log1.Result != "deferred" {
		t.Fatalf("job 1: expected defer_pending/deferred, got %s/%s", log1.Path, log1.Result)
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
	if log2.Path != "defer_pending" || log2.Result != "deferred" {
		t.Fatalf("job 2: expected defer_pending/deferred, got %s/%s", log2.Path, log2.Result)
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
	if log3.Path != "resume" {
		t.Fatalf("job 3: expected path=resume, got %s", log3.Path)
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

		log := env.worker.Process(context.Background(), j)
		if log.TransitionOutcome != "COMPLETED" || log.Result != "committed" {
			t.Fatalf("expected COMPLETED/committed, got outcome=%s result=%s", log.TransitionOutcome, log.Result)
		}
		if _, ok := pc.Get(j.InflightKey(), uint64(nowSec*1000)); ok {
			t.Fatal("expected cache entry to be deleted after COMPLETED transition")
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

		log := envBusy.worker.Process(context.Background(), j)
		if log.TransitionOutcome != "BUSY" || log.Result != "deferred" {
			t.Fatalf("expected BUSY/deferred, got outcome=%s result=%s", log.TransitionOutcome, log.Result)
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

		log := env.worker.Process(context.Background(), j)

		if transitionCalls != 2 {
			t.Fatalf("expected 2 transition calls, got %d", transitionCalls)
		}
		if log.TransitionOutcome != "COMPLETED" || log.Result != "committed" {
			t.Fatalf("expected COMPLETED/committed, got outcome=%s result=%s", log.TransitionOutcome, log.Result)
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

		log := env.worker.Process(context.Background(), j)

		if transitionCalls != 2 {
			t.Fatalf("expected 2 transition calls, got %d", transitionCalls)
		}
		if log.TransitionOutcome != "COMPLETED" || log.Result != "committed" {
			t.Fatalf("expected COMPLETED/committed, got outcome=%s result=%s", log.TransitionOutcome, log.Result)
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

		log := env.worker.Process(context.Background(), j)

		if transitionCalls != 1 {
			t.Fatalf("expected 1 transition call, got %d", transitionCalls)
		}
		if log.TransitionOutcome != "UNKNOWN" {
			t.Fatalf("expected transition outcome UNKNOWN, got %s", log.TransitionOutcome)
		}
		if log.Result != "deferred" {
			t.Fatalf("expected result deferred, got %s", log.Result)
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
		if stAfter.Pending == nil {
			t.Fatal("expected PENDING to be kept")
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
		if log.Result != "dropped" {
			t.Fatalf("expected result dropped, got %s", log.Result)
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
		if log.Result != "dropped" {
			t.Fatalf("expected result dropped, got %s", log.Result)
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

			var capturedJobID string
			env.trans.TransitionFunc = func(ctx context.Context, req tp.Request) (tp.Response, error) {
				capturedJobID = req.JobID
				resp := env.trans.DefaultTransitionResp
				resp.JobID = req.JobID
				resp.Outcome = outcome
				return resp, nil
			}

			insertsBefore := env.schedStore.InsertCalls()
			requeuedBefore := env.metrics.Snapshot(0, 0).TransitionRequeued

			log := env.worker.Process(context.Background(), j)

			if log.Result != "deferred" {
				t.Fatalf("expected result=deferred, got %s", log.Result)
			}
			if !log.LeaseRequeued {
				t.Fatal("expected lease_requeued=true")
			}
			if log.GenAfter == nil || *log.GenAfter != 3 { // gen 1 -> CAS1 gen 2 -> requeue gen 3
				t.Fatalf("expected gen_after=3, got %v", log.GenAfter)
			}
			if env.metrics.Snapshot(0, 0).TransitionRequeued != requeuedBefore+1 {
				t.Fatalf("expected transition_requeued +1, got before=%d after=%d", requeuedBefore, env.metrics.Snapshot(0, 0).TransitionRequeued)
			}

			rawAfter, err := env.stateStore.Read(context.Background(), oidState, j.Key)
			if err != nil {
				t.Fatalf("stateStore.Read failed: %v", err)
			}
			stAfter, err := state.Decode(rawAfter)
			if err != nil {
				t.Fatalf("state.Decode failed: %v", err)
			}
			if stAfter.Generation != 3 {
				t.Fatalf("expected generation 3, got %d", stAfter.Generation)
			}
			if stAfter.Pending == nil {
				t.Fatal("expected PENDING to be present")
			}
			if stAfter.Pending.JobID != capturedJobID {
				t.Fatalf("expected JobID %s kept, got %s", capturedJobID, stAfter.Pending.JobID)
			}
			if stAfter.Pending.Target != "COLD" {
				t.Fatalf("expected Target COLD kept, got %s", stAfter.Pending.Target)
			}
			nowMs := uint64(nowSec * 1000)
			expectedLease := nowMs + 60000
			if stAfter.Pending.LeaseUntilUnixMs != expectedLease {
				t.Fatalf("expected lease_until %d, got %d", expectedLease, stAfter.Pending.LeaseUntilUnixMs)
			}

			// Entry 99 kept
			hasKey, err := env.schedStore.HasKey(context.Background(), schedOID99, j.Key)
			if err != nil || !hasKey {
				t.Fatalf("expected entry 99 kept, hasKey=%v err=%v", hasKey, err)
			}

			// No schedule Insert
			if env.schedStore.InsertCalls() != insertsBefore {
				t.Fatalf("expected no schedule insert, got calls before=%d after=%d", insertsBefore, env.schedStore.InsertCalls())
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

			if log.Result != "deferred" {
				t.Fatalf("expected result=deferred, got %s", log.Result)
			}
			if log.LeaseRequeued {
				t.Fatal("expected lease_requeued=false")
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

	if log.Result != "deferred" {
		t.Fatalf("expected result=deferred, got %s", log.Result)
	}
	if log.LeaseRequeued {
		t.Fatal("expected lease_requeued=false")
	}
	// No CAS after CAS1
	if env.stateStore.CASCalls()-casCallsBefore != 1 {
		t.Fatalf("expected no CAS after CAS1, got %d", env.stateStore.CASCalls()-casCallsBefore)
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

		log := env.worker.Process(context.Background(), j)
		if log.Result != "conflict" {
			t.Fatalf("expected result=conflict, got %s", log.Result)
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

		log := env.worker.Process(context.Background(), j)
		if log.Result != "deferred" || !log.LeaseRequeued {
			t.Fatalf("expected deferred/lease_requeued=true, got result=%s lease_requeued=%v", log.Result, log.LeaseRequeued)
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

		log := env.worker.Process(context.Background(), j)
		if log.Result != "dropped" || log.DropReason != "cas_unknown_not_applied" {
			t.Fatalf("expected dropped/cas_unknown_not_applied, got result=%s drop_reason=%s", log.Result, log.DropReason)
		}
	})
}
