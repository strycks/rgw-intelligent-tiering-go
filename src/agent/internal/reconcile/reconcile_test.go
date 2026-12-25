// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for Reconciler service covering U-RC-01.
// Spec reference: PLAN_v1.md section 16, section 21.1 (U-RC-01).
// Key Invariant: Hints inserted only for unindexed deltas; unknown ingress IDs and already evaluated counts skipped.
// Boundary: In-memory reconciler tests.

package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// U-RC-01: reconcile: fake: key tot>last_cnt; state absent; state sufficient (tot==last_cnt); tombstone tot==last_cnt; counter OID of ingress not in file | hint exactly 2 keys
func TestU_RC_01(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// 1. Setup control
	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl)

	// 2. Setup counter OIDs
	validCntOID := ".b1.0.1.0"    // T="", B="b1", V=0, I=1, S=0
	invalidCntOID := ".b1.0.99.0" // I=99 (not in ingress IDs [1])

	oidState := ".b1.0.0"

	// Key 1: tot > last_cnt -> HINT
	counterStore.Set(validCntOID, "k1", 5)
	st1 := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 2}
	st1Raw, err := state.Encode(st1)
	if err != nil {
		t.Fatalf("Encode st1 failed: %v", err)
	}
	if err := stateStore.CAS(ctx, oidState, "k1", nil, st1Raw); err != nil {
		t.Fatalf("CAS k1 failed: %v", err)
	}

	// Key 2: state absent -> HINT
	counterStore.Set(validCntOID, "k2", 3)

	// Key 3: state sufficient (tot == last_cnt) -> NO HINT
	counterStore.Set(validCntOID, "k3", 4)
	st3 := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 4}
	st3Raw, err := state.Encode(st3)
	if err != nil {
		t.Fatalf("Encode st3 failed: %v", err)
	}
	if err := stateStore.CAS(ctx, oidState, "k3", nil, st3Raw); err != nil {
		t.Fatalf("CAS k3 failed: %v", err)
	}

	// Key 4: tombstone tot == last_cnt -> NO HINT
	counterStore.Set(validCntOID, "k4", 2)
	st4 := state.State{Generation: 2, Deleted: true, Score: 0, LastEvalDay: 90, NextEvalDay: 91, LastCnt: 2}
	st4Raw, err := state.Encode(st4)
	if err != nil {
		t.Fatalf("Encode st4 failed: %v", err)
	}
	if err := stateStore.CAS(ctx, oidState, "k4", nil, st4Raw); err != nil {
		t.Fatalf("CAS k4 failed: %v", err)
	}

	// Key 5: in invalid ingress ID OID -> NO HINT
	counterStore.Set(invalidCntOID, "k5", 10)

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Reconciler.Run failed: %v", err)
	}

	if summary.Controls != 1 {
		t.Fatalf("expected 1 control, got %d", summary.Controls)
	}
	if summary.CounterOIDs != 1 {
		t.Fatalf("expected 1 counter OID (ignoring I=99), got %d", summary.CounterOIDs)
	}
	if summary.Keys != 4 {
		t.Fatalf("expected 4 keys scanned, got %d", summary.Keys)
	}
	if summary.Hints != 2 {
		t.Fatalf("expected exactly 2 hints, got %d", summary.Hints)
	}
	if summary.Errors != 0 {
		t.Fatalf("expected 0 errors, got %d", summary.Errors)
	}

	// Verify hint OID in schedStore for today (100)
	todayOID, err := protocol.ScheduleOID(100, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("ScheduleOID failed: %v", err)
	}
	hasK1, err := schedStore.HasKey(ctx, todayOID, "k1")
	if err != nil {
		t.Fatalf("HasKey k1 failed: %v", err)
	}
	if !hasK1 {
		t.Fatal("expected k1 hint in today schedule")
	}
	hasK2, err := schedStore.HasKey(ctx, todayOID, "k2")
	if err != nil {
		t.Fatalf("HasKey k2 failed: %v", err)
	}
	if !hasK2 {
		t.Fatal("expected k2 hint in today schedule")
	}
	hasK3, err := schedStore.HasKey(ctx, todayOID, "k3")
	if err != nil {
		t.Fatalf("HasKey k3 failed: %v", err)
	}
	if hasK3 {
		t.Fatal("k3 should not have a hint")
	}
	hasK4, err := schedStore.HasKey(ctx, todayOID, "k4")
	if err != nil {
		t.Fatalf("HasKey k4 failed: %v", err)
	}
	if hasK4 {
		t.Fatal("k4 should not have a hint")
	}
}

// U-RC-02: counter overflow across 2 ingress IDs -> errors +1; no hint
func TestU_RC_02(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl)

	// 2 ingress IDs: 1 and 2
	cntOID1 := ".b1.0.1.0"
	cntOID2 := ".b1.0.2.0"
	counterStore.Set(cntOID1, "k1", math.MaxInt64)
	counterStore.Set(cntOID2, "k1", 1)

	rec := NewReconciler(cfg, 60, []uint32{1, 2}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if summary.Errors != 1 {
		t.Fatalf("expected 1 error, got %d", summary.Errors)
	}
	if summary.Hints != 0 {
		t.Fatalf("expected 0 hints on overflow, got %d", summary.Hints)
	}
}

// U-RC-03: fake 2500 counter OIDs, 1 state OID; fake limiter counts -> listing tokens = 1 + floor(2500/1000) for counter; all Read/ReadPage/Insert have tokens
type spyLimiter struct {
	tokens int
}

func (l *spyLimiter) Wait(ctx context.Context) error {
	l.tokens++
	return nil
}

type eventLimiter struct {
	tokens   int
	addEvent func(e string)
}

func (l *eventLimiter) Wait(ctx context.Context) error {
	l.tokens++
	l.addEvent("token")
	return nil
}

func TestU_RC_03(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl)

	// 2500 counter OIDs with ingress ID 9999
	for i := 0; i < 2500; i++ {
		oid := fmt.Sprintf(".b1.0.9999.%d", i)
		counterStore.Set(oid, "dummy", 1)
	}

	// 1 counter OID ingress 1 of b1 with 1 key k1 having tot=5 > last_cnt=2
	validCntOID := ".b1.0.1.0"
	counterStore.Set(validCntOID, "k1", 5)

	// State for k1 with last_cnt=2
	st := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 2}
	stRaw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("Encode st failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".b1.0.0", "k1", nil, stRaw); err != nil {
		t.Fatalf("CAS st failed: %v", err)
	}

	var mu sync.Mutex
	var events []string
	addEvent := func(e string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	}

	lim := &eventLimiter{addEvent: addEvent}

	ctlStore.ReadHook = func(n int, tenant, bucketInstance string) error {
		addEvent("ctl_read")
		return nil
	}
	counterStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		addEvent("cnt_read_page")
		return nil
	}
	stateStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		addEvent("state_read_page")
		return nil
	}
	schedStore.InsertHook = func(n int, oid, key string) error {
		addEvent("insert")
		return nil
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	rec.SetLimiter(lim)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if summary.Errors != 0 {
		t.Fatalf("expected 0 errors, got %d", summary.Errors)
	}

	expectedCounterListingTokens := 1 + (2501 / 1000) // = 3
	if expectedCounterListingTokens != 3 {
		t.Fatalf("expected 3 tokens for counter listing, got %d", expectedCounterListingTokens)
	}

	indexOf := func(target string) int {
		for i, ev := range events {
			if ev == target {
				return i
			}
		}
		return -1
	}

	for _, hookEv := range []string{"ctl_read", "cnt_read_page", "state_read_page", "insert"} {
		idx := indexOf(hookEv)
		if idx <= 0 || events[idx-1] != "token" {
			t.Fatalf("expected %s to be immediately preceded by a token, but events[%d-1] = %v (all events: %v)", hookEv, idx, events[idx-1], events)
		}
	}

	if counterStore.ReadCalls() != 0 || counterStore.ReadRawCalls() != 0 {
		t.Fatalf("expected 0 Read/ReadRaw counter calls, got Read=%d ReadRaw=%d", counterStore.ReadCalls(), counterStore.ReadRawCalls())
	}
	if stateStore.ReadCalls() != 0 {
		t.Fatalf("expected 0 Read state calls, got %d", stateStore.ReadCalls())
	}

	// 1 (open list control) + 1 (ctl read) + 3 (list counter) + 1 (cnt read page) + 1 (state read page) + 1 (insert)
	expectedTotalTokens := 1 + 1 + 3 + 1 + 1 + 1
	if lim.tokens != expectedTotalTokens {
		t.Fatalf("expected %d total tokens, got %d (events: %v)", expectedTotalTokens, lim.tokens, events)
	}
}

// U-RC-04: cancel ctx midway -> returns ctx.Err(); no store ops after cancel
func TestU_RC_04(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   1,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl)

	// 1 bucket, 3 keys
	counterStore.Set(".b1.0.1.0", "k1", 5)
	counterStore.Set(".b1.0.1.0", "k2", 5)
	counterStore.Set(".b1.0.1.0", "k3", 5)

	totalStoreCalls := func() int {
		return ctlStore.ReadCalls() + ctlStore.MarkDeletedCalls() + ctlStore.MarkPurgedCalls() + ctlStore.ListOIDsCalls() +
			counterStore.ReadCalls() + counterStore.ReadRawCalls() + counterStore.ReadPageCalls() + counterStore.CmpDeleteCalls() + counterStore.RemoveOIDCalls() +
			stateStore.ReadCalls() + stateStore.ReadPageCalls() + stateStore.CASCalls() + stateStore.CASDeleteCalls() + stateStore.RemoveOIDCalls() + stateStore.ListOIDsCalls() +
			schedStore.ListCalls() + schedStore.InsertCalls() + schedStore.DeleteKeyCalls() + schedStore.RemoveOIDCalls() + schedStore.HasKeyCalls()
	}

	var callsAtCancel int
	counterStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		if n == 2 {
			callsAtCancel = totalStoreCalls()
			cancel()
		}
		return nil
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	lim := &countNonBlockingLimiter{}
	rec.SetLimiter(lim)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err == nil {
		t.Fatal("expected context error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if summary == nil {
		t.Fatal("expected summary != nil")
	}
	if schedStore.InsertCalls() != 1 {
		t.Fatalf("expected exactly 1 Insert calls (only key 1), got %d", schedStore.InsertCalls())
	}
	callsAfterRun := totalStoreCalls()
	if callsAfterRun != callsAtCancel {
		t.Fatalf("expected 0 store calls after cancel, got %d (before=%d, after=%d)", callsAfterRun-callsAtCancel, callsAtCancel, callsAfterRun)
	}
}

// U-RC-05: dry-run with key K containing 0xFF -> every stdout line parses via json.Decoder; key_hex correct; inserted=false; 0 Insert
func TestU_RC_05(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl)

	keyWithFF := "obj\xffversion1"
	cntOID := ".b1.0.1.0"
	counterStore.Set(cntOID, keyWithFF, 5)

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, true, &out) // dryRun = true
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if summary.Hints != 1 {
		t.Fatalf("expected 1 hint, got %d", summary.Hints)
	}
	if schedStore.InsertCalls() != 0 {
		t.Fatalf("expected 0 insert calls in dry-run, got %d", schedStore.InsertCalls())
	}

	// Verify each line in stdout parses with json.Decoder
	dec := json.NewDecoder(&out)
	hintFound := false
	for dec.More() {
		var raw map[string]any
		if err := dec.Decode(&raw); err != nil {
			t.Fatalf("failed to decode JSON line: %v", err)
		}
		if raw["event"] == "reconcile_hint" {
			hintFound = true
			if raw["inserted"] != false {
				t.Fatalf("expected inserted=false in dry-run, got %v", raw["inserted"])
			}
			if raw["dry_run"] != true {
				t.Fatalf("expected dry_run=true, got %v", raw["dry_run"])
			}
			expectedHex := "6f626aff76657273696f6e31"
			if raw["key_hex"] != expectedHex {
				t.Fatalf("expected key_hex %s, got %v", expectedHex, raw["key_hex"])
			}
		}
	}
	if !hintFound {
		t.Fatal("expected reconcile_hint in output")
	}
}

// U-RC-06: Key present in counter page but ReadHook makes Read/ReadRaw observe absent (concurrent GC delete); state absent -> 0 Insert; hints=0; errors=0; keys=1
type rc06CounterWrapper struct {
	*store.FakeCounterStore
	stateStore *store.FakeStateStore
	cntOID     string
	key        string
}

func (w *rc06CounterWrapper) ReadPage(ctx context.Context, oid, startAfter string, max int) ([]store.KV, bool, error) {
	kvs, more, err := w.FakeCounterStore.ReadPage(ctx, oid, startAfter, max)
	if err == nil {
		w.FakeCounterStore.Delete(w.cntOID, w.key)
		w.stateStore.Delete(".b1.0.0", w.key)
	}
	return kvs, more, err
}

// U-RC-06: Key is in the counter page, counter and state are deleted right after the page is read (concurrent GC): the hint is still inserted because the value comes from the page; hints=1; errors=0; keys=1; 0 Read/ReadRaw counter
func TestU_RC_06(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl)

	cntOID := ".b1.0.1.0"
	counterStore.Set(cntOID, "k1", 5)

	wrappedCounterStore := &rc06CounterWrapper{
		FakeCounterStore: counterStore,
		stateStore:       stateStore,
		cntOID:           cntOID,
		key:              "k1",
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, wrappedCounterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if summary.Keys != 1 {
		t.Fatalf("expected keys=1, got %d", summary.Keys)
	}
	if summary.Hints != 1 {
		t.Fatalf("expected hints=1, got %d", summary.Hints)
	}
	if summary.Errors != 0 {
		t.Fatalf("expected errors=0, got %d", summary.Errors)
	}
	if schedStore.InsertCalls() != 1 {
		t.Fatalf("expected 1 insert, got %d", schedStore.InsertCalls())
	}
	if counterStore.ReadCalls() != 0 || counterStore.ReadRawCalls() != 0 {
		t.Fatalf("expected 0 Read/ReadRaw counter calls, got Read=%d ReadRaw=%d", counterStore.ReadCalls(), counterStore.ReadRawCalls())
	}
}

// U-RC-07: Bucket DELETED deleted_day=100, today 100 (not due, after 1), has counter/state/schedule -> 0 hints for bucket; 0 RemoveOID; no reconcile_purge line; summary deleted_buckets=1, purge_due_buckets=0; ListStateOIDs called exactly once
func TestU_RC_07(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    100,
	}
	ctlStore.Set("", "b1", ctl)

	counterStore.Set(".b1.0.1.0", "k1", 5)
	if err := stateStore.CAS(ctx, ".b1.0.0", "k1", nil, []byte("raw1")); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	if err := schedStore.Insert(ctx, "100..b1.0.0", "k1"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if summary.DeletedBuckets != 1 {
		t.Fatalf("expected deleted_buckets=1, got %d", summary.DeletedBuckets)
	}
	if summary.PurgeDueBuckets != 0 {
		t.Fatalf("expected purge_due_buckets=0, got %d", summary.PurgeDueBuckets)
	}
	if summary.Hints != 0 {
		t.Fatalf("expected hints=0, got %d", summary.Hints)
	}
	if summary.PurgedBuckets != 0 {
		t.Fatalf("expected purged_buckets=0, got %d", summary.PurgedBuckets)
	}
	if summary.RemovedOIDs != 0 {
		t.Fatalf("expected removed_oids=0, got %d", summary.RemovedOIDs)
	}
	if stateStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 state RemoveOID calls, got %d", stateStore.RemoveOIDCalls())
	}
	if counterStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 counter RemoveOID calls, got %d", counterStore.RemoveOIDCalls())
	}
	if schedStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 sched RemoveOID calls, got %d", schedStore.RemoveOIDCalls())
	}
	if ctlStore.ListOIDsCalls() != 1 {
		t.Fatalf("expected ListOIDs called exactly 1 time, got %d", ctlStore.ListOIDsCalls())
	}

	// Verify no reconcile_purge log line in output
	if bytes.Contains(out.Bytes(), []byte("reconcile_purge")) {
		t.Fatalf("output should not contain reconcile_purge, got:\n%s", out.String())
	}
}

// U-RC-08: Bucket B="bk" DELETED deleted_day=98, today 100; OIDs: state .bk.0.3, .bk.1.7; cnt .bk.0.1.3, .bk.0.9.3 (ID 9 not in file); schedule 99..bk.0.3; control .bk; other bucket B2="bk.0" has state .bk.0.0.3, control .bk.0 (ACTIVE) -> Remove exactly 5 OIDs of bk; do not remove .bk, .bk.0, .bk.0.0.3; MarkPurged(bk) called once; reconcile_purge log counts 2/2/1, removed=5, purged=true; summary purged_buckets=1, removed_oids=5
func TestU_RC_08(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// Bucket "bk" (DELETED)
	ctlBk := &protocol.BucketControl{
		BucketName:    "bk",
		NumShards:     4,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    98,
	}
	ctlStore.Set("", "bk", ctlBk)

	// Bucket "bk.0" (ACTIVE)
	ctlBk0 := &protocol.BucketControl{
		BucketName:    "bk.0",
		NumShards:     4,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	}
	ctlStore.Set("", "bk.0", ctlBk0)

	// Counter OIDs
	counterStore.Set(".bk.0.1.3", "k1", 1)
	counterStore.Set(".bk.0.9.3", "k1", 1) // ID 9 is not in ingressIDs

	// Schedule OID
	if err := schedStore.Insert(ctx, "99..bk.0.3", "k1"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	// State OIDs
	if err := stateStore.CAS(ctx, ".bk.0.3", "k1", nil, []byte("raw1")); err != nil {
		t.Fatalf("stateStore.CAS 1 failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.1.7", "k1", nil, []byte("raw2")); err != nil {
		t.Fatalf("stateStore.CAS 2 failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.0.0.3", "k1", nil, []byte("raw3")); err != nil {
		t.Fatalf("stateStore.CAS 3 failed: %v", err)
	} // bucket bk.0

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if summary.DeletedBuckets != 1 {
		t.Fatalf("expected deleted_buckets=1, got %d", summary.DeletedBuckets)
	}
	if summary.PurgeDueBuckets != 1 {
		t.Fatalf("expected purge_due_buckets=1, got %d", summary.PurgeDueBuckets)
	}
	if summary.PurgedBuckets != 1 {
		t.Fatalf("expected purged_buckets=1, got %d", summary.PurgedBuckets)
	}
	if summary.RemovedOIDs != 5 {
		t.Fatalf("expected removed_oids=5, got %d", summary.RemovedOIDs)
	}

	// Verify exactly 5 OIDs of bk removed
	if schedStore.RemoveOIDCalls() != 1 {
		t.Fatalf("expected 1 sched RemoveOID, got %d", schedStore.RemoveOIDCalls())
	}
	if counterStore.RemoveOIDCalls() != 2 {
		t.Fatalf("expected 2 counter RemoveOID, got %d", counterStore.RemoveOIDCalls())
	}
	if stateStore.RemoveOIDCalls() != 2 {
		t.Fatalf("expected 2 state RemoveOID, got %d", stateStore.RemoveOIDCalls())
	}

	// Verify bk.0 state is NOT removed
	rawBk0, err := stateStore.Read(ctx, ".bk.0.0.3", "k1")
	if err != nil || rawBk0 == nil {
		t.Fatalf("state .bk.0.0.3 should not have been removed, err=%v", err)
	}

	// Verify MarkPurged called exactly once for bk
	if ctlStore.MarkPurgedCalls() != 1 {
		t.Fatalf("expected MarkPurged called 1 time, got %d", ctlStore.MarkPurgedCalls())
	}
	ctlBkAfter, err := ctlStore.Read(ctx, "", "bk")
	if err != nil || ctlBkAfter == nil || ctlBkAfter.ReshardStatus != protocol.ControlStatusPurged {
		t.Fatalf("expected bk status PURGED, got %v (err=%v)", ctlBkAfter, err)
	}
	ctlBk0After, err := ctlStore.Read(ctx, "", "bk.0")
	if err != nil || ctlBk0After == nil || ctlBk0After.ReshardStatus != protocol.ControlStatusActive {
		t.Fatalf("expected bk.0 status ACTIVE, got %v (err=%v)", ctlBk0After, err)
	}

	// Verify reconcile_purge log line
	dec := json.NewDecoder(&out)
	var purgeLogFound bool
	for dec.More() {
		var raw map[string]any
		if err := dec.Decode(&raw); err != nil {
			t.Fatalf("failed to decode JSON line: %v", err)
		}
		if raw["event"] == "reconcile_purge" {
			purgeLogFound = true
			if raw["dry_run"] != false {
				t.Fatalf("expected dry_run=false, got %v", raw["dry_run"])
			}
			if raw["tenant"] != "" {
				t.Fatalf("expected tenant empty, got %v", raw["tenant"])
			}
			if raw["bucket_instance"] != "bk" {
				t.Fatalf("expected bucket_instance=bk, got %v", raw["bucket_instance"])
			}
			if int64(raw["deleted_day"].(float64)) != 98 {
				t.Fatalf("expected deleted_day=98, got %v", raw["deleted_day"])
			}
			if int(raw["state_oids"].(float64)) != 2 {
				t.Fatalf("expected state_oids=2, got %v", raw["state_oids"])
			}
			if int(raw["counter_oids"].(float64)) != 2 {
				t.Fatalf("expected counter_oids=2, got %v", raw["counter_oids"])
			}
			if int(raw["schedule_oids"].(float64)) != 1 {
				t.Fatalf("expected schedule_oids=1, got %v", raw["schedule_oids"])
			}
			if int(raw["removed"].(float64)) != 5 {
				t.Fatalf("expected removed=5, got %v", raw["removed"])
			}
			if int(raw["errors"].(float64)) != 0 {
				t.Fatalf("expected errors=0, got %v", raw["errors"])
			}
			if raw["purged"] != true {
				t.Fatalf("expected purged=true, got %v", raw["purged"])
			}
		}
	}
	if !purgeLogFound {
		t.Fatal("expected reconcile_purge in output")
	}
}

// U-RC-09: Like U-RC-08 but RemoveOID on 1 counter OID returns transient error; retry 2nd time without error -> Run 1: errors=1, purged=false, 0 MarkPurged, status remains DELETED. Run 2: purged=true
func TestU_RC_09(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctlBk := &protocol.BucketControl{
		BucketName:    "bk",
		NumShards:     4,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    98,
	}
	ctlStore.Set("", "bk", ctlBk)

	counterStore.Set(".bk.0.1.3", "k1", 1)
	counterStore.Set(".bk.0.9.3", "k1", 1)

	if err := schedStore.Insert(ctx, "99..bk.0.3", "k1"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.0.3", "k1", nil, []byte("raw1")); err != nil {
		t.Fatalf("stateStore.CAS 1 failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.1.7", "k1", nil, []byte("raw2")); err != nil {
		t.Fatalf("stateStore.CAS 2 failed: %v", err)
	}

	// Inject transient error on 1 counter RemoveOID
	counterStore.NextRemoveOIDError = errors.New("transient counter remove error")

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	// Run 1
	var out1 bytes.Buffer
	summary1, err1 := rec.Run(ctx, false, &out1)
	if err1 != nil {
		t.Fatalf("unexpected error in run 1: %v", err1)
	}
	if summary1.Errors != 1 {
		t.Fatalf("run 1: expected errors=1, got %d", summary1.Errors)
	}
	if summary1.PurgedBuckets != 0 {
		t.Fatalf("run 1: expected purged_buckets=0, got %d", summary1.PurgedBuckets)
	}
	if ctlStore.MarkPurgedCalls() != 0 {
		t.Fatalf("run 1: expected 0 MarkPurged calls, got %d", ctlStore.MarkPurgedCalls())
	}
	ctlBk1, err := ctlStore.Read(ctx, "", "bk")
	if err != nil || ctlBk1 == nil || ctlBk1.ReshardStatus != protocol.ControlStatusDeleted {
		t.Fatalf("run 1: expected status DELETED, got %v (err=%v)", ctlBk1, err)
	}

	// Verify run 1 log line has purged=false, errors=1
	dec1 := json.NewDecoder(&out1)
	var log1Found bool
	for dec1.More() {
		var raw map[string]any
		if err := dec1.Decode(&raw); err != nil {
			t.Fatalf("failed to decode JSON line: %v", err)
		}
		if raw["event"] == "reconcile_purge" {
			log1Found = true
			if raw["purged"] != false {
				t.Fatalf("run 1: expected purged=false, got %v", raw["purged"])
			}
			if int(raw["errors"].(float64)) != 1 {
				t.Fatalf("run 1: expected errors=1, got %v", raw["errors"])
			}
		}
	}
	if !log1Found {
		t.Fatal("expected reconcile_purge log in run 1")
	}

	// Run 2: no injected errors
	var out2 bytes.Buffer
	summary2, err2 := rec.Run(ctx, false, &out2)
	if err2 != nil {
		t.Fatalf("unexpected error in run 2: %v", err2)
	}
	if summary2.Errors != 0 {
		t.Fatalf("run 2: expected errors=0, got %d", summary2.Errors)
	}
	if summary2.PurgedBuckets != 1 {
		t.Fatalf("run 2: expected purged_buckets=1, got %d", summary2.PurgedBuckets)
	}
	if ctlStore.MarkPurgedCalls() != 1 {
		t.Fatalf("run 2: expected 1 MarkPurged call, got %d", ctlStore.MarkPurgedCalls())
	}
	ctlBk2, err := ctlStore.Read(ctx, "", "bk")
	if err != nil || ctlBk2 == nil || ctlBk2.ReshardStatus != protocol.ControlStatusPurged {
		t.Fatalf("run 2: expected status PURGED, got %v (err=%v)", ctlBk2, err)
	}

	dec2 := json.NewDecoder(&out2)
	var log2Found bool
	for dec2.More() {
		var raw map[string]any
		if err := dec2.Decode(&raw); err != nil {
			t.Fatalf("failed to decode JSON line: %v", err)
		}
		if raw["event"] == "reconcile_purge" {
			log2Found = true
			if raw["purged"] != true {
				t.Fatalf("run 2: expected purged=true, got %v", raw["purged"])
			}
			if int(raw["errors"].(float64)) != 0 {
				t.Fatalf("run 2: expected errors=0, got %v", raw["errors"])
			}
		}
	}
	if !log2Found {
		t.Fatal("expected reconcile_purge log in run 2")
	}
}

// U-RC-10: Like U-RC-08 with dry-run -> 0 RemoveOID; 0 MarkPurged; log dry_run=true, removed=0, purged=false, OID counts match U-RC-08
func TestU_RC_10(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctlBk := &protocol.BucketControl{
		BucketName:    "bk",
		NumShards:     4,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    98,
	}
	ctlStore.Set("", "bk", ctlBk)

	counterStore.Set(".bk.0.1.3", "k1", 1)
	counterStore.Set(".bk.0.9.3", "k1", 1)

	if err := schedStore.Insert(ctx, "99..bk.0.3", "k1"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.0.3", "k1", nil, []byte("raw1")); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.1.7", "k1", nil, []byte("raw2")); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, true, &out) // dryRun = true
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if summary.PurgedBuckets != 0 {
		t.Fatalf("expected purged_buckets=0 in dry-run, got %d", summary.PurgedBuckets)
	}
	if summary.RemovedOIDs != 0 {
		t.Fatalf("expected removed_oids=0 in dry-run, got %d", summary.RemovedOIDs)
	}
	if schedStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 sched RemoveOID in dry-run, got %d", schedStore.RemoveOIDCalls())
	}
	if counterStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 counter RemoveOID in dry-run, got %d", counterStore.RemoveOIDCalls())
	}
	if stateStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 state RemoveOID in dry-run, got %d", stateStore.RemoveOIDCalls())
	}
	if ctlStore.MarkPurgedCalls() != 0 {
		t.Fatalf("expected 0 MarkPurged in dry-run, got %d", ctlStore.MarkPurgedCalls())
	}

	dec := json.NewDecoder(&out)
	var purgeLogFound bool
	for dec.More() {
		var raw map[string]any
		if err := dec.Decode(&raw); err != nil {
			t.Fatalf("failed to decode JSON line: %v", err)
		}
		if raw["event"] == "reconcile_purge" {
			purgeLogFound = true
			if raw["dry_run"] != true {
				t.Fatalf("expected dry_run=true, got %v", raw["dry_run"])
			}
			if int(raw["removed"].(float64)) != 0 {
				t.Fatalf("expected removed=0, got %v", raw["removed"])
			}
			if raw["purged"] != false {
				t.Fatalf("expected purged=false, got %v", raw["purged"])
			}
			if int(raw["state_oids"].(float64)) != 2 {
				t.Fatalf("expected state_oids=2, got %v", raw["state_oids"])
			}
			if int(raw["counter_oids"].(float64)) != 2 {
				t.Fatalf("expected counter_oids=2, got %v", raw["counter_oids"])
			}
			if int(raw["schedule_oids"].(float64)) != 1 {
				t.Fatalf("expected schedule_oids=1, got %v", raw["schedule_oids"])
			}
		}
	}
	if !purgeLogFound {
		t.Fatal("expected reconcile_purge in dry-run output")
	}
}

// U-RC-11: Bucket PURGED deleted_day=1 -> 0 hints; 0 RemoveOID; no second state listing; 0 ScheduleStore.ListOIDs
func TestU_RC_11(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctl := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusPurged,
		DeletedDay:    1,
	}
	ctlStore.Set("", "b1", ctl)

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if summary.DeletedBuckets != 1 {
		t.Fatalf("expected deleted_buckets=1, got %d", summary.DeletedBuckets)
	}
	if summary.PurgeDueBuckets != 0 {
		t.Fatalf("expected purge_due_buckets=0, got %d", summary.PurgeDueBuckets)
	}
	if summary.Hints != 0 {
		t.Fatalf("expected hints=0, got %d", summary.Hints)
	}
	if ctlStore.ListOIDsCalls() != 1 {
		t.Fatalf("expected ListOIDs called exactly 1 time (no 2nd listing), got %d", ctlStore.ListOIDsCalls())
	}
	if schedStore.ListCalls() != 0 {
		t.Fatalf("expected 0 ScheduleStore.ListOIDs calls, got %d", schedStore.ListCalls())
	}
	if stateStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 state RemoveOID calls, got %d", stateStore.RemoveOIDCalls())
	}
	if counterStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 counter RemoveOID calls, got %d", counterStore.RemoveOIDCalls())
	}
	if schedStore.RemoveOIDCalls() != 0 {
		t.Fatalf("expected 0 sched RemoveOID calls, got %d", schedStore.RemoveOIDCalls())
	}
}

// U-RC-12: Spy limiter; U-RC-08 with 2500 schedule OIDs (other bucket, non-matching) -> Additional listing tokens: state 1 + floor(n_state/1000), schedule 1 + floor(2500/1000); exactly 1 token per RemoveOID and MarkPurged
func TestU_RC_12(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// Bucket "bk" (DELETED)
	ctlBk := &protocol.BucketControl{
		BucketName:    "bk",
		NumShards:     4,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    98,
	}
	ctlStore.Set("", "bk", ctlBk)

	// Bucket "bk.0" (ACTIVE)
	ctlBk0 := &protocol.BucketControl{
		BucketName:    "bk.0",
		NumShards:     4,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	}
	ctlStore.Set("", "bk.0", ctlBk0)

	// Counter OIDs for bk: 2 OIDs
	counterStore.Set(".bk.0.1.3", "k1", 1)
	counterStore.Set(".bk.0.9.3", "k1", 1)

	// Schedule OID for bk: 1 OID
	if err := schedStore.Insert(ctx, "99..bk.0.3", "k1"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	// 2500 schedule OIDs for other buckets (do not match)
	for i := 0; i < 2500; i++ {
		if err := schedStore.Insert(ctx, fmt.Sprintf("99.other.bucket%d.0.0", i), "k"); err != nil {
			t.Fatalf("schedStore.Insert[%d] failed: %v", i, err)
		}
	}

	// State OIDs data
	if err := stateStore.CAS(ctx, ".bk.0.3", "k1", nil, []byte("raw1")); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.1.7", "k1", nil, []byte("raw2")); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".bk.0.0.3", "k1", nil, []byte("raw3")); err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	lim := &spyLimiter{}
	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	rec.SetLimiter(lim)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if summary.PurgedBuckets != 1 {
		t.Fatalf("expected purged_buckets=1, got %d", summary.PurgedBuckets)
	}

	// Tokens breakdown:
	// FIX_v3 §5.8: 1 (open list control) + 2 (ControlStore.Read for bk, bk.0) + 1 (open list counter) + 1 (open list state for purge) + 3 (list schedule) + 5 (remove OIDs) + 1 (mark purged) = 14
	// Discovery phase:
	//   1 (open first ListOIDs on control store)
	//   + 2 (ControlStore.Read for bk, bk.0)
	//   + 1 (open CounterStore.ListOIDs)
	//   = 4 tokens
	// Additional listings:
	//   State listing 2: 1 (open) + floor(3/1000) = 1 token
	//   Schedule listing: 1 (open) + floor(2501/1000) = 1 + 2 = 3 tokens
	// Removals and Mark:
	//   5 RemoveOID calls (1 sched + 2 cnt + 2 state) = 5 tokens
	//   1 MarkPurged call = 1 token
	// Total tokens = 4 + (1 + 3) + (5 + 1) = 14 tokens
	expectedControlTokens := 4
	expectedStateList2Tokens := 1 + (3 / 1000)   // = 1
	expectedSchedListTokens := 1 + (2501 / 1000) // = 3
	expectedRemoveTokens := 5
	expectedMarkTokens := 1
	expectedTotalTokens := expectedControlTokens + expectedStateList2Tokens + expectedSchedListTokens + expectedRemoveTokens + expectedMarkTokens

	if lim.tokens != expectedTotalTokens {
		t.Fatalf("expected total tokens %d, got %d", expectedTotalTokens, lim.tokens)
	}
}

// U-RC-13: Like U-RC-08; MarkPurged transient / unknown-outcome-applied error; error counts towards errors in reconcile_purge line per FIX_v1 section 5.4, section 6.2.
func TestU_RC_13(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)

	setupFixture := func(t *testing.T) (
		*config.ResolvedConfig,
		*clock.FakeClock,
		*store.FakeStateStore,
		*store.FakeCounterStore,
		*store.FakeScheduleStore,
		*store.FakeControlStore,
	) {
		clk := clock.NewFakeClock(time.Unix(nowSec, 0))
		cfg := &config.ResolvedConfig{
			SchedulePageSize:   10,
			ReconcileOpsPerSec: 100000,
			GCAfterDays:        1,
			GCSpreadDays:       7,
		}
		stateStore := store.NewFakeStateStore()
		counterStore := store.NewFakeCounterStore()
		schedStore := store.NewFakeScheduleStore()
		ctlStore := store.NewFakeControlStore()

		ctlBk := &protocol.BucketControl{
			BucketName:    "bk",
			NumShards:     4,
			ShardVersion:  0,
			ReshardStatus: protocol.ControlStatusDeleted,
			DeletedDay:    98,
		}
		ctlStore.Set("", "bk", ctlBk)

		ctlBk0 := &protocol.BucketControl{
			BucketName:    "bk.0",
			NumShards:     4,
			ShardVersion:  0,
			ReshardStatus: protocol.ControlStatusActive,
		}
		ctlStore.Set("", "bk.0", ctlBk0)

		counterStore.Set(".bk.0.1.3", "k1", 1)
		counterStore.Set(".bk.0.9.3", "k1", 1)
		if err := schedStore.Insert(ctx, "99..bk.0.3", "k1"); err != nil {
			t.Fatalf("schedStore.Insert failed: %v", err)
		}
		if err := stateStore.CAS(ctx, ".bk.0.3", "k1", nil, []byte("raw1")); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		if err := stateStore.CAS(ctx, ".bk.1.7", "k1", nil, []byte("raw2")); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}
		if err := stateStore.CAS(ctx, ".bk.0.0.3", "k1", nil, []byte("raw3")); err != nil {
			t.Fatalf("stateStore.CAS failed: %v", err)
		}

		return cfg, clk, stateStore, counterStore, schedStore, ctlStore
	}

	findPurgeLog := func(output string, bucketInstance string) *ReconcilePurgeLog {
		for _, line := range strings.Split(output, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var pl ReconcilePurgeLog
			if err := json.Unmarshal([]byte(line), &pl); err == nil && pl.Event == "reconcile_purge" && pl.BucketInstance == bucketInstance {
				return &pl
			}
		}
		return nil
	}

	// (a) Run 1: NextMarkPurgedError = transient; run 2 no error.
	t.Run("TransientError", func(t *testing.T) {
		cfg, clk, stateStore, counterStore, schedStore, ctlStore := setupFixture(t)
		rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

		ctlStore.NextMarkPurgedError = fmt.Errorf("%w: injected transient", store.ErrTransient)

		var out1 bytes.Buffer
		summary1, err := rec.Run(ctx, false, &out1)
		if err != nil {
			t.Fatalf("run 1 unexpected error: %v", err)
		}

		pLog1 := findPurgeLog(out1.String(), "bk")
		if pLog1 == nil {
			t.Fatal("run 1 expected reconcile_purge line for bk")
		}
		if pLog1.Removed != 5 {
			t.Fatalf("run 1 expected removed==5, got %d", pLog1.Removed)
		}
		if pLog1.Errors != 1 {
			t.Fatalf("run 1 expected errors==1, got %d", pLog1.Errors)
		}
		if pLog1.Purged {
			t.Fatal("run 1 expected purged==false")
		}
		if summary1.Errors != 1 {
			t.Fatalf("run 1 expected summary.Errors==1, got %d", summary1.Errors)
		}
		if summary1.PurgedBuckets != 0 {
			t.Fatalf("run 1 expected summary.PurgedBuckets==0, got %d", summary1.PurgedBuckets)
		}
		if summary1.RemovedOIDs != 5 {
			t.Fatalf("run 1 expected summary.RemovedOIDs==5, got %d", summary1.RemovedOIDs)
		}
		ctlAfter1, err := ctlStore.Read(ctx, "", "bk")
		if err != nil || ctlAfter1.ReshardStatus != protocol.ControlStatusDeleted {
			t.Fatalf("run 1 expected control status DELETED, got err=%v ctl=%+v", err, ctlAfter1)
		}
		if ctlStore.MarkPurgedCalls() != 1 {
			t.Fatalf("run 1 expected MarkPurgedCalls()==1, got %d", ctlStore.MarkPurgedCalls())
		}

		// Run 2: no error
		ctlStore.NextMarkPurgedError = nil
		var out2 bytes.Buffer
		summary2, err := rec.Run(ctx, false, &out2)
		if err != nil {
			t.Fatalf("run 2 unexpected error: %v", err)
		}

		pLog2 := findPurgeLog(out2.String(), "bk")
		if pLog2 == nil {
			t.Fatal("run 2 expected reconcile_purge line for bk")
		}
		if pLog2.Errors != 0 {
			t.Fatalf("run 2 expected errors==0, got %d", pLog2.Errors)
		}
		if !pLog2.Purged {
			t.Fatal("run 2 expected purged==true")
		}
		ctlAfter2, err := ctlStore.Read(ctx, "", "bk")
		if err != nil || ctlAfter2.ReshardStatus != protocol.ControlStatusPurged {
			t.Fatalf("run 2 expected control status PURGED, got err=%v ctl=%+v", err, ctlAfter2)
		}
		if summary2.PurgedBuckets != 1 {
			t.Fatalf("run 2 expected summary.PurgedBuckets==1, got %d", summary2.PurgedBuckets)
		}
	})

	// (b) New fixture: MarkPurgedHook on call n==1 calls ctlStore.Set to set bk PURGED (DeletedDay 98) then returns unknown; followed by run 2.
	t.Run("UnknownApplied", func(t *testing.T) {
		cfg, clk, stateStore, counterStore, schedStore, ctlStore := setupFixture(t)
		rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

		ctlStore.MarkPurgedHook = func(n int, tenant, bucketInstance string) error {
			if n == 1 {
				ctlStore.Set("", "bk", &protocol.BucketControl{
					BucketName:    "bk",
					NumShards:     4,
					ShardVersion:  0,
					ReshardStatus: protocol.ControlStatusPurged,
					DeletedDay:    98,
				})
				return fmt.Errorf("%w: injected unknown", store.ErrUnknownOutcome)
			}
			return nil
		}

		var out1 bytes.Buffer
		summary1, err := rec.Run(ctx, false, &out1)
		if err != nil {
			t.Fatalf("run 1 unexpected error: %v", err)
		}

		pLog1 := findPurgeLog(out1.String(), "bk")
		if pLog1 == nil {
			t.Fatal("run 1 expected reconcile_purge line for bk")
		}
		if pLog1.Errors != 1 {
			t.Fatalf("run 1 expected errors==1, got %d", pLog1.Errors)
		}
		if pLog1.Purged {
			t.Fatal("run 1 expected purged==false")
		}
		if summary1.Errors != 1 {
			t.Fatalf("run 1 expected summary.Errors==1, got %d", summary1.Errors)
		}
		if summary1.PurgedBuckets != 0 {
			t.Fatalf("run 1 expected summary.PurgedBuckets==0, got %d", summary1.PurgedBuckets)
		}
		ctlAfter1, err := ctlStore.Read(ctx, "", "bk")
		if err != nil || ctlAfter1.ReshardStatus != protocol.ControlStatusPurged {
			t.Fatalf("run 1 expected control status PURGED, got err=%v ctl=%+v", err, ctlAfter1)
		}

		// Run 2: no reconcile_purge line for bk; summary purge_due_buckets==0
		var out2 bytes.Buffer
		summary2, err := rec.Run(ctx, false, &out2)
		if err != nil {
			t.Fatalf("run 2 unexpected error: %v", err)
		}

		pLog2 := findPurgeLog(out2.String(), "bk")
		if pLog2 != nil {
			t.Fatalf("run 2 expected no reconcile_purge line for bk, got %+v", pLog2)
		}
		if summary2.PurgeDueBuckets != 0 {
			t.Fatalf("run 2 expected summary.PurgeDueBuckets==0, got %d", summary2.PurgeDueBuckets)
		}
	})
}

type countNonBlockingLimiter struct {
	count int
}

func (l *countNonBlockingLimiter) Wait(ctx context.Context) error {
	l.count++
	return ctx.Err()
}

// U-RC-14: Cancel at the last store call of every boundary returns a context error, no further op afterwards
func TestU_RC_14(t *testing.T) {
	boundaries := []string{
		"control_read",
		"read_counter_page",
		"read_state_page",
		"insert",
		"remove_schedule",
		"remove_counter",
		"remove_state",
		"mark_purged",
	}

	for _, bName := range boundaries {
		t.Run(bName, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			nowSec := int64(100 * 60)
			clk := clock.NewFakeClock(time.Unix(nowSec, 0))

			cfg := &config.ResolvedConfig{
				SchedulePageSize:   10,
				ReconcileOpsPerSec: 100000,
				GCAfterDays:        1,
			}

			stateStore := store.NewFakeStateStore()
			counterStore := store.NewFakeCounterStore()
			schedStore := store.NewFakeScheduleStore()
			ctlStore := store.NewFakeControlStore()

			totalStoreCalls := func() int {
				return ctlStore.ReadCalls() + ctlStore.MarkDeletedCalls() + ctlStore.MarkPurgedCalls() + ctlStore.ListOIDsCalls() + stateStore.ListOIDsCalls() +
					counterStore.ReadCalls() + counterStore.ReadRawCalls() + counterStore.ReadPageCalls() + counterStore.CmpDeleteCalls() + counterStore.RemoveOIDCalls() +
					stateStore.ReadCalls() + stateStore.ReadPageCalls() + stateStore.CASCalls() + stateStore.CASDeleteCalls() + stateStore.RemoveOIDCalls() +
					schedStore.ListCalls() + schedStore.InsertCalls() + schedStore.DeleteKeyCalls() + schedStore.RemoveOIDCalls() + schedStore.HasKeyCalls()
			}

			var callsAtHook int
			hookTriggered := false

			recordAndCancel := func() {
				hookTriggered = true
				callsAtHook = totalStoreCalls()
				cancel()
			}

			switch bName {
			case "control_read":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: "ACTIVE",
				}
				ctlStore.Set("", "b1", ctl)
				ctlStore.ReadHook = func(n int, tenant, bucketInstance string) error {
					recordAndCancel()
					return context.Canceled
				}

			case "read_counter_page":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: "ACTIVE",
				}
				ctlStore.Set("", "b1", ctl)
				counterStore.Set(".b1.0.1.0", "k1", 5)
				counterStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
					recordAndCancel()
					return context.Canceled
				}

			case "read_state_page":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: "ACTIVE",
				}
				ctlStore.Set("", "b1", ctl)
				counterStore.Set(".b1.0.1.0", "k1", 5)
				stateStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
					recordAndCancel()
					return context.Canceled
				}

			case "insert":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: "ACTIVE",
				}
				ctlStore.Set("", "b1", ctl)
				counterStore.Set(".b1.0.1.0", "k1", 5)
				schedStore.InsertHook = func(n int, oid, key string) error {
					recordAndCancel()
					return context.Canceled
				}

			case "remove_schedule":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: protocol.ControlStatusDeleted,
					DeletedDay:    98,
				}
				ctlStore.Set("", "b1", ctl)
				stateStore.CreateOID(".b1.0.0")
				counterStore.Set(".b1.0.1.0", "k1", 5)
				err := schedStore.Insert(ctx, "98..b1.0.0", "k1")
				if err != nil {
					t.Fatalf("setup Insert failed: %v", err)
				}
				schedStore.RemoveOIDHook = func(n int, oid string) error {
					recordAndCancel()
					return context.Canceled
				}

			case "remove_counter":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: protocol.ControlStatusDeleted,
					DeletedDay:    98,
				}
				ctlStore.Set("", "b1", ctl)
				stateStore.CreateOID(".b1.0.0")
				counterStore.Set(".b1.0.1.0", "k1", 5)
				err := schedStore.Insert(ctx, "98..b1.0.0", "k1")
				if err != nil {
					t.Fatalf("setup Insert failed: %v", err)
				}
				counterStore.RemoveOIDHook = func(n int, oid string) error {
					recordAndCancel()
					return context.Canceled
				}

			case "remove_state":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: protocol.ControlStatusDeleted,
					DeletedDay:    98,
				}
				ctlStore.Set("", "b1", ctl)
				stateStore.CreateOID(".b1.0.0")
				counterStore.Set(".b1.0.1.0", "k1", 5)
				err := schedStore.Insert(ctx, "98..b1.0.0", "k1")
				if err != nil {
					t.Fatalf("setup Insert failed: %v", err)
				}
				stateStore.RemoveOIDHook = func(n int, oid string) error {
					recordAndCancel()
					return context.Canceled
				}

			case "mark_purged":
				ctl := &protocol.BucketControl{
					BucketName:    "b1",
					NumShards:     1,
					ShardVersion:  0,
					ReshardStatus: protocol.ControlStatusDeleted,
					DeletedDay:    98,
				}
				ctlStore.Set("", "b1", ctl)
				stateStore.CreateOID(".b1.0.0")
				counterStore.Set(".b1.0.1.0", "k1", 5)
				err := schedStore.Insert(ctx, "98..b1.0.0", "k1")
				if err != nil {
					t.Fatalf("setup Insert failed: %v", err)
				}
				ctlStore.MarkPurgedHook = func(n int, tenant, bucketInstance string) error {
					recordAndCancel()
					return context.Canceled
				}
			}

			rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
			lim := &countNonBlockingLimiter{}
			rec.SetLimiter(lim)

			var out bytes.Buffer
			summary, err := rec.Run(ctx, false, &out)

			if !hookTriggered {
				t.Fatal("hook was not triggered")
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
			if summary == nil {
				t.Fatal("expected summary != nil")
			}
			callsAfterRun := totalStoreCalls()
			if callsAfterRun != callsAtHook {
				t.Fatalf("expected 0 store calls after hook, got %d (before=%d, after=%d)", callsAfterRun-callsAtHook, callsAtHook, callsAfterRun)
			}
			if bName == "insert" {
				if bytes.Contains(out.Bytes(), []byte(`"inserted":true`)) {
					t.Fatal("expected no reconcile_hint inserted=true on cancel")
				}
			}
			if bName == "mark_purged" {
				if summary.PurgedBuckets != 0 {
					t.Fatalf("expected summary.PurgedBuckets == 0, got %d", summary.PurgedBuckets)
				}
			}
		})
	}
}

// U-RC-15: A control read error other than context is counted in errors and skips only that bucket
func TestU_RC_15(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// b1 and b2 ACTIVE
	ctl1 := &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctl2 := &protocol.BucketControl{
		BucketName:    "b2",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: "ACTIVE",
	}
	ctlStore.Set("", "b1", ctl1)
	ctlStore.Set("", "b2", ctl2)

	// Counter and State for b1: tot=5 > last_cnt=2
	counterStore.Set(".b1.0.1.0", "k1", 5)
	st1 := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 2}
	st1Raw, err := state.Encode(st1)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	err = stateStore.CAS(ctx, ".b1.0.0", "k1", nil, st1Raw)
	if err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	// Counter and State for b2: tot=5 > last_cnt=2
	counterStore.Set(".b2.0.1.0", "k2", 5)
	st2 := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 2}
	st2Raw, err := state.Encode(st2)
	if err != nil {
		t.Fatalf("state.Encode failed: %v", err)
	}
	err = stateStore.CAS(ctx, ".b2.0.0", "k2", nil, st2Raw)
	if err != nil {
		t.Fatalf("stateStore.CAS failed: %v", err)
	}

	// ctlStore returns wrapped ErrTransient for b1
	ctlStore.ReadHook = func(n int, tenant, bucketInstance string) error {
		if bucketInstance == "b1" {
			return fmt.Errorf("%w: simulated rados transient read error", store.ErrTransient)
		}
		return nil
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Reconciler.Run unexpected error: %v", err)
	}
	if summary.Errors != 1 {
		t.Fatalf("expected summary.Errors == 1, got %d", summary.Errors)
	}

	// Parse output lines
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var hintLines []string
	for _, l := range lines {
		if strings.Contains(l, `"reconcile_hint"`) {
			hintLines = append(hintLines, l)
		}
	}
	if len(hintLines) != 1 {
		t.Fatalf("expected exactly 1 reconcile_hint line, got %d: %v", len(hintLines), hintLines)
	}
	if !strings.Contains(hintLines[0], `"b2"`) || !strings.Contains(hintLines[0], `"6b32"`) {
		t.Fatalf("expected hint line to be for b2/k2, got: %s", hintLines[0])
	}

	// 0 Insert into OID of b1
	todayOID1, err := protocol.ScheduleOID(100, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("protocol.ScheduleOID failed: %v", err)
	}
	hasKey, err := schedStore.HasKey(ctx, todayOID1, "k1")
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if hasKey {
		t.Fatal("expected 0 Insert into OID of b1")
	}

	// Check b2 was inserted
	todayOID2, err := protocol.ScheduleOID(100, "", "b2", 0, 0)
	if err != nil {
		t.Fatalf("protocol.ScheduleOID failed: %v", err)
	}
	hasKey2, err := schedStore.HasKey(ctx, todayOID2, "k2")
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !hasKey2 {
		t.Fatal("expected b2/k2 to be inserted into schedule")
	}
}

// U-RC-16: Token bucket returns immediately when the context is canceled while waiting
func TestU_RC_16(t *testing.T) {
	tb := newTokenBucket(1)
	// First Wait acquires the initial token immediately
	err := tb.Wait(context.Background())
	if err != nil {
		t.Fatalf("first Wait failed: %v", err)
	}

	// Second Wait: bucket is empty (rate = 1 token/sec). Needs to wait 1 second.
	// Cancel context after 20ms.
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)

	start := time.Now()
	err = tb.Wait(ctx)
	dur := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if dur >= 200*time.Millisecond {
		t.Fatalf("expected Wait to return in < 200ms, took %v", dur)
	}
}

// U-RC-17: Discovery only reads control and counts every error per FIX_v3 §5.9
func TestU_RC_17(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// Control ACTIVE (NumShards 1, ShardVersion 0, BucketName = bucket name) for b1, b2, b3
	for _, b := range []string{"b1", "b2", "b3"} {
		ctlStore.Set("", b, &protocol.BucketControl{
			BucketName:    b,
			NumShards:     1,
			ShardVersion:  0,
			ReshardStatus: protocol.ControlStatusActive,
		})
	}

	var hookMu sync.Mutex
	var readInstances []string
	ctlStore.ReadHook = func(n int, tenant, bucketInstance string) error {
		hookMu.Lock()
		readInstances = append(readInstances, bucketInstance)
		hookMu.Unlock()
		if bucketInstance == "b2" {
			return fmt.Errorf("read control: %w", protocol.ErrControlCorrupt)
		}
		if bucketInstance == "b3" {
			return fmt.Errorf("read control: %w", store.ErrObjectNotFound)
		}
		return nil
	}

	ctlStore.AddRawOID("nodot")

	for _, oid := range []string{".b1.0.1", ".b1.0.2", ".b2.0.0", ".b3.0.0", ".b9.0.0"} {
		stateStore.CreateOID(oid)
	}

	for _, b := range []string{"b1", "b2", "b3"} {
		counterStore.Set(protocol.CounterOID("", b, 0, 1, 0), "k1", 3)
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error from Run: %v", err)
	}
	if summary.Errors != 3 {
		t.Fatalf("expected summary.Errors == 3, got %d", summary.Errors)
	}
	if summary.Controls != 1 {
		t.Fatalf("expected summary.Controls == 1, got %d", summary.Controls)
	}

	sort.Strings(readInstances)
	if !reflect.DeepEqual(readInstances, []string{"b1", "b2", "b3"}) {
		t.Fatalf("expected readInstances [b1 b2 b3], got %v", readInstances)
	}
	if ctlStore.ReadCalls() != 3 {
		t.Fatalf("expected ctlStore.ReadCalls() == 3, got %d", ctlStore.ReadCalls())
	}

	// Exactly one reconcile_hint line, for b1, inserted=true
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var hintLines []string
	for _, l := range lines {
		if strings.Contains(l, `"reconcile_hint"`) {
			hintLines = append(hintLines, l)
		}
	}
	if len(hintLines) != 1 {
		t.Fatalf("expected exactly 1 reconcile_hint line, got %d: %v", len(hintLines), hintLines)
	}
	if !strings.Contains(hintLines[0], `"b1"`) || !strings.Contains(hintLines[0], `"inserted":true`) {
		t.Fatalf("expected hint line to be for b1 with inserted=true, got: %s", hintLines[0])
	}

	// schedStore has key k1 in ScheduleOID(100, "", "b1", 0, 0) and no schedule OID of b2, b3
	todayOID1, err := protocol.ScheduleOID(100, "", "b1", 0, 0)
	if err != nil {
		t.Fatalf("protocol.ScheduleOID failed: %v", err)
	}
	hasKey, err := schedStore.HasKey(ctx, todayOID1, "k1")
	if err != nil {
		t.Fatalf("schedStore.HasKey failed: %v", err)
	}
	if !hasKey {
		t.Fatalf("expected key k1 in schedule OID %s", todayOID1)
	}

	var schedOIDs []string
	if err := schedStore.ListOIDs(ctx, func(oid string) error {
		schedOIDs = append(schedOIDs, oid)
		return nil
	}); err != nil {
		t.Fatalf("schedStore.ListOIDs failed: %v", err)
	}
	for _, oid := range schedOIDs {
		if strings.Contains(oid, "b2") || strings.Contains(oid, "b3") {
			t.Fatalf("expected no schedule OID for b2 or b3, found: %s", oid)
		}
	}

	if stateStore.ListOIDsCalls() != 0 {
		t.Fatalf("expected stateStore.ListOIDsCalls() == 0, got %d", stateStore.ListOIDsCalls())
	}
	if ctlStore.MarkDeletedCalls() != 0 {
		t.Fatalf("expected ctlStore.MarkDeletedCalls() == 0, got %d", ctlStore.MarkDeletedCalls())
	}
	if ctlStore.MarkPurgedCalls() != 0 {
		t.Fatalf("expected ctlStore.MarkPurgedCalls() == 0, got %d", ctlStore.MarkPurgedCalls())
	}
}

// U-RC-18: Purge does not touch buckets with an extended ID per FIX_v3 §5.9
func TestU_RC_18(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   10,
		ReconcileOpsPerSec: 100000,
		GCAfterDays:        1,
		GCSpreadDays:       7,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// bk DELETED DeletedDay 98 (due); bk.7.3 ACTIVE; both have NumShards 1
	ctlStore.Set("", "bk", &protocol.BucketControl{
		BucketName:    "bk",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusDeleted,
		DeletedDay:    98,
	})
	ctlStore.Set("", "bk.7.3", &protocol.BucketControl{
		BucketName:    "bk.7.3",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})

	// State
	stateStore.Set(".bk.0.0", "k1", []byte("s1"))
	stateStore.Set(".bk.7.3.0.0", "k2", []byte("s2"))

	// Counter: ingress 9 is not in the list so bk.7.3 gets no hint
	counterStore.Set(".bk.0.1.0", "k1", 1)
	counterStore.Set(".bk.7.3.0.9.0", "k2", 1)

	// Schedule
	if err := schedStore.Insert(ctx, "99..bk.0.0", "k1"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}
	if err := schedStore.Insert(ctx, "99..bk.7.3.0.0", "k2"); err != nil {
		t.Fatalf("schedStore.Insert failed: %v", err)
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error from Run: %v", err)
	}
	if summary.Errors != 0 {
		t.Fatalf("expected summary.Errors == 0, got %d", summary.Errors)
	}
	if summary.PurgedBuckets != 1 {
		t.Fatalf("expected summary.PurgedBuckets == 1, got %d", summary.PurgedBuckets)
	}
	if summary.RemovedOIDs != 3 {
		t.Fatalf("expected summary.RemovedOIDs == 3, got %d", summary.RemovedOIDs)
	}
	if !reflect.DeepEqual(stateStore.OIDs(), []string{".bk.7.3.0.0"}) {
		t.Fatalf("expected stateStore.OIDs [\".bk.7.3.0.0\"], got %v", stateStore.OIDs())
	}
	if !reflect.DeepEqual(counterStore.OIDs(), []string{".bk.7.3.0.9.0"}) {
		t.Fatalf("expected counterStore.OIDs [\".bk.7.3.0.9.0\"], got %v", counterStore.OIDs())
	}

	var schedOIDs []string
	if err := schedStore.ListOIDs(ctx, func(oid string) error {
		schedOIDs = append(schedOIDs, oid)
		return nil
	}); err != nil {
		t.Fatalf("schedStore.ListOIDs failed: %v", err)
	}
	sort.Strings(schedOIDs)
	if !reflect.DeepEqual(schedOIDs, []string{"99..bk.7.3.0.0"}) {
		t.Fatalf("expected schedOIDs [\"99..bk.7.3.0.0\"], got %v", schedOIDs)
	}

	ctlBk, err := ctlStore.Read(ctx, "", "bk")
	if err != nil || ctlBk == nil || ctlBk.ReshardStatus != protocol.ControlStatusPurged {
		t.Fatalf("expected bk to be PURGED, got %v, err=%v", ctlBk, err)
	}
	ctlBk73, err := ctlStore.Read(ctx, "", "bk.7.3")
	if err != nil || ctlBk73 == nil || ctlBk73.ReshardStatus != protocol.ControlStatusActive {
		t.Fatalf("expected bk.7.3 to be ACTIVE, got %v, err=%v", ctlBk73, err)
	}

	// Exactly one reconcile_purge line (for bk) with state_oids=1, counter_oids=1, schedule_oids=1, removed=3, purged=true
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var purgeLines []string
	for _, l := range lines {
		if strings.Contains(l, `"reconcile_purge"`) {
			purgeLines = append(purgeLines, l)
		}
	}
	if len(purgeLines) != 1 {
		t.Fatalf("expected exactly 1 reconcile_purge line, got %d: %v", len(purgeLines), purgeLines)
	}
	var purgeLog map[string]any
	if err := json.Unmarshal([]byte(purgeLines[0]), &purgeLog); err != nil {
		t.Fatalf("failed to unmarshal purge line: %v", err)
	}
	if purgeLog["bucket_instance"] != "bk" {
		t.Fatalf("expected bucket_instance == bk, got %v", purgeLog["bucket_instance"])
	}
	if int(purgeLog["state_oids"].(float64)) != 1 {
		t.Fatalf("expected state_oids == 1, got %v", purgeLog["state_oids"])
	}
	if int(purgeLog["counter_oids"].(float64)) != 1 {
		t.Fatalf("expected counter_oids == 1, got %v", purgeLog["counter_oids"])
	}
	if int(purgeLog["schedule_oids"].(float64)) != 1 {
		t.Fatalf("expected schedule_oids == 1, got %v", purgeLog["schedule_oids"])
	}
	if int(purgeLog["removed"].(float64)) != 3 {
		t.Fatalf("expected removed == 3, got %v", purgeLog["removed"])
	}
	if purgeLog["purged"] != true {
		t.Fatalf("expected purged == true, got %v", purgeLog["purged"])
	}
}

// U-RC-19: Token bucket returns the context error even with tokens left and does not consume a token per FIX_v3 §6
func TestU_RC_19(t *testing.T) {
	tb := newTokenBucket(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := tb.Wait(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	start := time.Now()
	err = tb.Wait(context.Background())
	if err != nil {
		t.Fatalf("expected nil from Wait(context.Background()), got %v", err)
	}
	dur := time.Since(start)
	if dur >= 100*time.Millisecond {
		t.Fatalf("expected token not consumed, waited %v >= 100ms", dur)
	}
}
