// Purpose: Unit tests for reconcile OID splitting, map matching, and page merging (U-SR-13..U-SR-21).
// Spec reference: docs/PLANS/sched-recon/PLAN_v1.md §5, §6, §8.1.
// Key Invariant: SRI3, SRI4, SRI5; Invariant I9.
// Boundary: In-memory reconciler tests using fake stores and token counting limiter.

package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// U-SR-13: splitCounterOID and splitStateOID: .b.0.1.3; .a.b.c.0.1.3 (B=a.b.c); t.b.0.1.3;
// error on too few tokens, V=01, I=0, I=4294967296, B empty (..0.1.3); state .b.0.3 and t.b.c.0.3
func TestU_SR_13(t *testing.T) {
	// splitCounterOID: .b.0.1.3; .a.b.c.0.1.3 (B=a.b.c); t.b.0.1.3
	tenant, b, v, i, s, ok := splitCounterOID(".b.0.1.3")
	if !ok || tenant != "" || b != "b" || v != 0 || i != 1 || s != 3 {
		t.Fatalf("unexpected .b.0.1.3: ok=%v t=%q b=%q v=%d i=%d s=%d", ok, tenant, b, v, i, s)
	}

	tenant, b, v, i, s, ok = splitCounterOID(".a.b.c.0.1.3")
	if !ok || tenant != "" || b != "a.b.c" || v != 0 || i != 1 || s != 3 {
		t.Fatalf("unexpected .a.b.c.0.1.3: ok=%v t=%q b=%q v=%d i=%d s=%d", ok, tenant, b, v, i, s)
	}

	tenant, b, v, i, s, ok = splitCounterOID("t.b.0.1.3")
	if !ok || tenant != "t" || b != "b" || v != 0 || i != 1 || s != 3 {
		t.Fatalf("unexpected t.b.0.1.3: ok=%v t=%q b=%q v=%d i=%d s=%d", ok, tenant, b, v, i, s)
	}

	// Error cases for counter
	errorCases := []string{
		"b.0.1.3",           // too few tokens
		".b.01.1.3",         // V=01 non-canonical
		".b.0.0.3",          // I=0 out of range
		".b.0.4294967296.3", // I=4294967296 out of range
		"..0.1.3",           // B empty
	}
	for _, tc := range errorCases {
		if _, _, _, _, _, ok := splitCounterOID(tc); ok {
			t.Fatalf("expected splitCounterOID to fail for %q", tc)
		}
	}

	// splitStateOID: .b.0.3 and t.b.c.0.3
	tenant, b, v, s, ok = splitStateOID(".b.0.3")
	if !ok || tenant != "" || b != "b" || v != 0 || s != 3 {
		t.Fatalf("unexpected state .b.0.3: ok=%v t=%q b=%q v=%d s=%d", ok, tenant, b, v, s)
	}

	tenant, b, v, s, ok = splitStateOID("t.b.c.0.3")
	if !ok || tenant != "t" || b != "b.c" || v != 0 || s != 3 {
		t.Fatalf("unexpected state t.b.c.0.3: ok=%v t=%q b=%q v=%d s=%d", ok, tenant, b, v, s)
	}

	// Error cases for state
	stateErrorCases := []string{
		"b.0.3",   // too few tokens
		"..0.3",   // B empty
		".b.01.3", // V=01 non-canonical
		".b.0.03", // S=03 non-canonical
	}
	for _, tc := range stateErrorCases {
		if _, _, _, _, ok := splitStateOID(tc); ok {
			t.Fatalf("expected splitStateOID to fail for %q", tc)
		}
	}
}

// U-SR-14: Control b, b.0 and x are all ACTIVE, shard_version 0, num_shards 1, ingress file {1}, state absent;
// counter .b.0.1.0 belongs to b, .b.0.0.1.0 belongs to b.0, .x.1.1.0 has the wrong shard version for x: counter_oids=2;
// hints have the right keys of b and b.0 with the right bucket_instance; no hint for x
func TestU_SR_14(t *testing.T) {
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

	ctlStore.Set("", "b", &protocol.BucketControl{
		BucketName:    "b",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})
	ctlStore.Set("", "b.0", &protocol.BucketControl{
		BucketName:    "b.0",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})
	ctlStore.Set("", "x", &protocol.BucketControl{
		BucketName:    "x",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})

	// Counters:
	// .b.0.1.0 -> b (v=0, i=1, s=0) -> belongs to b
	counterStore.Set(".b.0.1.0", "key_b", 1)
	// .b.0.0.1.0 -> b.0 (v=0, i=1, s=0) -> belongs to b.0
	counterStore.Set(".b.0.0.1.0", "key_b0", 1)
	// .x.1.1.0 -> x (v=1, i=1, s=0) -> wrong shard version for x (ctl has 0)
	counterStore.Set(".x.1.1.0", "key_x", 1)

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if summary.CounterOIDs != 2 {
		t.Fatalf("expected counter_oids=2, got %d", summary.CounterOIDs)
	}
	if summary.Hints != 2 {
		t.Fatalf("expected hints=2, got %d", summary.Hints)
	}

	// Parse reconcile_hint logs
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var hints []ReconcileHintLog
	for _, l := range lines {
		var h ReconcileHintLog
		if err := json.Unmarshal([]byte(l), &h); err == nil && h.Event == "reconcile_hint" {
			hints = append(hints, h)
		}
	}

	if len(hints) != 2 {
		t.Fatalf("expected 2 reconcile_hint logs, got %d", len(hints))
	}

	hintMap := make(map[string]ReconcileHintLog)
	for _, h := range hints {
		hintMap[h.BucketInstance] = h
	}

	hb, okB := hintMap["b"]
	if !okB || hb.KeyHex != observability.KeyToHex("key_b") {
		t.Fatalf("expected hint for b with key_b, got %+v", hb)
	}

	hb0, okB0 := hintMap["b.0"]
	if !okB0 || hb0.KeyHex != observability.KeyToHex("key_b0") {
		t.Fatalf("expected hint for b.0 with key_b0, got %+v", hb0)
	}

	if _, okX := hintMap["x"]; okX {
		t.Fatalf("did not expect hint for x")
	}
}

// U-SR-15: Merge 3 ingresses (ingress 3 has no OID), page size 2:
// ing1 {a:1,c:1,d:1,f:1}, ing2 {a:2,b:2,f:2}, state {a:last 3, b:last 1, d:last 1, e:last 9, f:last 2}
// -> hints are exactly {b,c,f} in key order; keys=5; counter_pages=4; state_pages=3; 0 Read/ReadRaw counter; 0 Read state;
// total tokens = tokens for listing and control reads (same formula as U-RC-03) + 7 ReadPage + 3 Insert
func TestU_SR_15(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   2,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})

	// ing1 (.b1.0.1.0): a:1, c:1, d:1, f:1
	counterStore.Set(".b1.0.1.0", "a", 1)
	counterStore.Set(".b1.0.1.0", "c", 1)
	counterStore.Set(".b1.0.1.0", "d", 1)
	counterStore.Set(".b1.0.1.0", "f", 1)

	// ing2 (.b1.0.2.0): a:2, b:2, f:2
	counterStore.Set(".b1.0.2.0", "a", 2)
	counterStore.Set(".b1.0.2.0", "b", 2)
	counterStore.Set(".b1.0.2.0", "f", 2)

	// state (.b1.0.0): a:last 3, b:last 1, d:last 1, e:last 9, f:last 2
	setState := func(key string, lastCnt int64) {
		st := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: lastCnt}
		raw, err := state.Encode(st)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		if err := stateStore.CAS(ctx, ".b1.0.0", key, nil, raw); err != nil {
			t.Fatalf("CAS failed: %v", err)
		}
	}
	setState("a", 3)
	setState("b", 1)
	setState("d", 1)
	setState("e", 9)
	setState("f", 2)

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

	ingressIDs := []uint32{1, 2, 3} // ingress 3 has no counter OID
	rec := NewReconciler(cfg, 60, ingressIDs, clk, stateStore, counterStore, schedStore, ctlStore)
	rec.SetLimiter(lim)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if summary.Errors != 0 {
		t.Fatalf("expected 0 errors, got %d", summary.Errors)
	}
	if summary.Keys != 5 {
		t.Fatalf("expected 5 keys, got %d", summary.Keys)
	}
	if summary.Hints != 3 {
		t.Fatalf("expected 3 hints, got %d", summary.Hints)
	}
	if summary.CounterPages != 4 {
		t.Fatalf("expected 4 counter_pages, got %d", summary.CounterPages)
	}
	if summary.StatePages != 3 {
		t.Fatalf("expected 3 state_pages, got %d", summary.StatePages)
	}
	if counterStore.ReadCalls() != 0 || counterStore.ReadRawCalls() != 0 {
		t.Fatalf("expected 0 Read/ReadRaw counter calls, got Read=%d ReadRaw=%d", counterStore.ReadCalls(), counterStore.ReadRawCalls())
	}
	if stateStore.ReadCalls() != 0 {
		t.Fatalf("expected 0 Read state calls, got %d", stateStore.ReadCalls())
	}

	// Verify hint order: {b, c, f}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var hintedKeys []string
	for _, l := range lines {
		var h ReconcileHintLog
		if err := json.Unmarshal([]byte(l), &h); err == nil && h.Event == "reconcile_hint" {
			hintedKeys = append(hintedKeys, h.KeyHex)
		}
	}
	expectedHints := []string{observability.KeyToHex("b"), observability.KeyToHex("c"), observability.KeyToHex("f")}
	if len(hintedKeys) != len(expectedHints) {
		t.Fatalf("expected %d hints, got %d: %+v", len(expectedHints), len(hintedKeys), hintedKeys)
	}
	for i := range expectedHints {
		if hintedKeys[i] != expectedHints[i] {
			t.Fatalf("hint[%d]: expected %s, got %s", i, expectedHints[i], hintedKeys[i])
		}
	}

	// Token listing and control:
	// 1 (list ctl) + 1 (ctl read) + 1 (list counter) = 3
	// + 7 ReadPage (4 counter + 3 state) + 3 Insert = 13
	expectedTokens := 1 + 1 + 1 + 7 + 3
	if lim.tokens != expectedTokens {
		t.Fatalf("expected %d tokens, got %d", expectedTokens, lim.tokens)
	}
}

// U-SR-16: Page boundary alignment: page size 2, ing1 {a:1,c:4} (ends after 1 page), ing2 {a:1,b:1,c:1},
// state c last_cnt=4 -> hint c (tot=5 summed over both ingresses); a, b have no state -> hint; hints=3
func TestU_SR_16(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   2,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})

	// ing1: a:1, c:4
	counterStore.Set(".b1.0.1.0", "a", 1)
	counterStore.Set(".b1.0.1.0", "c", 4)

	// ing2: a:1, b:1, c:1
	counterStore.Set(".b1.0.2.0", "a", 1)
	counterStore.Set(".b1.0.2.0", "b", 1)
	counterStore.Set(".b1.0.2.0", "c", 1)

	// state c last_cnt=4
	st := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 4}
	raw, err := state.Encode(st)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if err := stateStore.CAS(ctx, ".b1.0.0", "c", nil, raw); err != nil {
		t.Fatalf("CAS failed: %v", err)
	}

	rec := NewReconciler(cfg, 60, []uint32{1, 2}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if summary.Hints != 3 {
		t.Fatalf("expected 3 hints, got %d", summary.Hints)
	}
}

// U-SR-17: Errors are isolated per group: counter ReadPage has a transient error on page 2 of group G1 -> errors=1,
// page 1 keys of G1 are already processed, the rest of G1 is skipped; state ReadPage error at G2 -> errors +1, G2 is skipped;
// G3 is fully processed, hints are inserted
func TestU_SR_17(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   1, // page size 1 to have multiple pages
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	// 3 controls: b1, b2, b3
	for _, b := range []string{"b1", "b2", "b3"} {
		ctlStore.Set("", b, &protocol.BucketControl{
			BucketName:    b,
			NumShards:     1,
			ShardVersion:  0,
			ReshardStatus: protocol.ControlStatusActive,
		})
	}

	// G1 (.b1.0.1.0): 2 keys: "k1", "k2"
	counterStore.Set(".b1.0.1.0", "k1", 5)
	counterStore.Set(".b1.0.1.0", "k2", 5)

	// G2 (.b2.0.1.0): 1 key: "k1"
	counterStore.Set(".b2.0.1.0", "k1", 5)

	// G3 (.b3.0.1.0): 1 key: "k1"
	counterStore.Set(".b3.0.1.0", "k1", 5)

	// In G1, page 2 of counter ReadPage fails
	g1CounterCalls := 0
	counterStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		if oid == ".b1.0.1.0" {
			g1CounterCalls++
			if g1CounterCalls == 2 {
				return errors.New("transient counter error in G1 page 2")
			}
		}
		return nil
	}

	// In G2, state ReadPage fails
	stateStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		if oid == ".b2.0.0" {
			return errors.New("state error in G2")
		}
		return nil
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected fatal error: %v", err)
	}

	if summary.Errors != 2 {
		t.Fatalf("expected 2 errors (1 from G1, 1 from G2), got %d", summary.Errors)
	}

	// G1 key 1 had no state -> hinted (1 hint). G3 key 1 had no state -> hinted (1 hint).
	// Total hints = 2
	if summary.Hints != 2 {
		t.Fatalf("expected 2 hints, got %d", summary.Hints)
	}
}

// U-SR-18: A group with only tot=0 keys does not read state (state_pages=0, 0 hint);
// key overflows int64 across 2 ingresses -> errors +1, no hint, other keys of the group are still processed
func TestU_SR_18(t *testing.T) {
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

	// Bucket 1: only key tot=0
	ctlStore.Set("", "b0", &protocol.BucketControl{
		BucketName:    "b0",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})
	counterStore.Set(".b0.0.1.0", "zero_key", 0)

	rec0 := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	var out0 bytes.Buffer
	summary0, err := rec0.Run(ctx, false, &out0)
	if err != nil {
		t.Fatalf("Run b0 failed: %v", err)
	}
	if summary0.StatePages != 0 {
		t.Fatalf("expected state_pages=0 for tot=0 group, got %d", summary0.StatePages)
	}
	if summary0.Hints != 0 {
		t.Fatalf("expected hints=0, got %d", summary0.Hints)
	}

	// Bucket 2: key overflow and normal key
	ctlStore2 := store.NewFakeControlStore()
	ctlStore2.Set("", "b_ovf", &protocol.BucketControl{
		BucketName:    "b_ovf",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})
	counterStore2 := store.NewFakeCounterStore()
	// overflow key across 2 ingress: ing1 has 9223372036854775807, ing2 has 1
	counterStore2.Set(".b_ovf.0.1.0", "k_ovf", 9223372036854775807)
	counterStore2.Set(".b_ovf.0.2.0", "k_ovf", 1)
	// normal key: ing1 has 5
	counterStore2.Set(".b_ovf.0.1.0", "k_valid", 5)

	stateStore2 := store.NewFakeStateStore()
	schedStore2 := store.NewFakeScheduleStore()

	rec2 := NewReconciler(cfg, 60, []uint32{1, 2}, clk, stateStore2, counterStore2, schedStore2, ctlStore2)
	var out2 bytes.Buffer
	summary2, err := rec2.Run(ctx, false, &out2)
	if err != nil {
		t.Fatalf("Run b_ovf failed: %v", err)
	}

	if summary2.Errors != 1 {
		t.Fatalf("expected 1 error for overflow, got %d", summary2.Errors)
	}
	if summary2.Hints != 1 {
		t.Fatalf("expected 1 hint for k_valid, got %d", summary2.Hints)
	}
}

// U-SR-19: Dry run on the U-SR-15 data: 0 Insert; same set of hint key_hex as the non-dry run;
// every line has inserted=false; summary counter_pages/state_pages as in the non-dry run
func TestU_SR_19(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   2,
		ReconcileOpsPerSec: 100000,
	}

	setupStores := func() (*store.FakeStateStore, *store.FakeCounterStore, *store.FakeScheduleStore, *store.FakeControlStore) {
		stateStore := store.NewFakeStateStore()
		counterStore := store.NewFakeCounterStore()
		schedStore := store.NewFakeScheduleStore()
		ctlStore := store.NewFakeControlStore()

		ctlStore.Set("", "b1", &protocol.BucketControl{
			BucketName:    "b1",
			NumShards:     1,
			ShardVersion:  0,
			ReshardStatus: protocol.ControlStatusActive,
		})

		counterStore.Set(".b1.0.1.0", "a", 1)
		counterStore.Set(".b1.0.1.0", "c", 1)
		counterStore.Set(".b1.0.1.0", "d", 1)
		counterStore.Set(".b1.0.1.0", "f", 1)

		counterStore.Set(".b1.0.2.0", "a", 2)
		counterStore.Set(".b1.0.2.0", "b", 2)
		counterStore.Set(".b1.0.2.0", "f", 2)

		setState := func(key string, lastCnt int64) {
			st := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: lastCnt}
			raw, _ := state.Encode(st)
			_ = stateStore.CAS(ctx, ".b1.0.0", key, nil, raw)
		}
		setState("a", 3)
		setState("b", 1)
		setState("d", 1)
		setState("e", 9)
		setState("f", 2)
		return stateStore, counterStore, schedStore, ctlStore
	}

	// 1. Non-dry-run run
	st1, cs1, sc1, ct1 := setupStores()
	rec1 := NewReconciler(cfg, 60, []uint32{1, 2, 3}, clk, st1, cs1, sc1, ct1)
	var out1 bytes.Buffer
	sum1, err := rec1.Run(ctx, false, &out1)
	if err != nil {
		t.Fatalf("Run non-dry-run failed: %v", err)
	}

	// 2. Dry-run run
	st2, cs2, sc2, ct2 := setupStores()
	rec2 := NewReconciler(cfg, 60, []uint32{1, 2, 3}, clk, st2, cs2, sc2, ct2)
	var out2 bytes.Buffer
	sum2, err := rec2.Run(ctx, true, &out2)
	if err != nil {
		t.Fatalf("Run dry-run failed: %v", err)
	}

	if sc2.InsertCalls() != 0 {
		t.Fatalf("expected 0 Insert calls on dry-run, got %d", sc2.InsertCalls())
	}
	if sum2.CounterPages != sum1.CounterPages || sum2.StatePages != sum1.StatePages {
		t.Fatalf("counter_pages/state_pages mismatch: dry=(%d,%d) non-dry=(%d,%d)",
			sum2.CounterPages, sum2.StatePages, sum1.CounterPages, sum1.StatePages)
	}

	// Parse logs
	getHintKeys := func(buf string) ([]string, bool) {
		var keys []string
		allInsertedFalse := true
		lines := strings.Split(strings.TrimSpace(buf), "\n")
		for _, l := range lines {
			var h ReconcileHintLog
			if err := json.Unmarshal([]byte(l), &h); err == nil && h.Event == "reconcile_hint" {
				keys = append(keys, h.KeyHex)
				if h.Inserted {
					allInsertedFalse = false
				}
			}
		}
		return keys, allInsertedFalse
	}

	keys1, _ := getHintKeys(out1.String())
	keys2, allFalse := getHintKeys(out2.String())

	if !allFalse {
		t.Fatalf("expected every hint in dry-run to have inserted=false")
	}
	if len(keys1) != len(keys2) {
		t.Fatalf("expected same number of hint keys: non-dry=%d dry=%d", len(keys1), len(keys2))
	}
	for i := range keys1 {
		if keys1[i] != keys2[i] {
			t.Fatalf("key mismatch at %d: %s vs %s", i, keys1[i], keys2[i])
		}
	}
}

// U-SR-20: Cancel ctx during the first state ReadPage: returns context.Canceled, 0 Insert, no store call after the cancel
func TestU_SR_20(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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

	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})

	counterStore.Set(".b1.0.1.0", "k1", 5)

	totalStoreCalls := func() int {
		return ctlStore.ReadCalls() + ctlStore.MarkDeletedCalls() + ctlStore.MarkPurgedCalls() + ctlStore.ListOIDsCalls() +
			counterStore.ReadCalls() + counterStore.ReadRawCalls() + counterStore.ReadPageCalls() + counterStore.CmpDeleteCalls() + counterStore.RemoveOIDCalls() +
			stateStore.ReadCalls() + stateStore.ReadPageCalls() + stateStore.CASCalls() + stateStore.CASDeleteCalls() + stateStore.RemoveOIDCalls() + stateStore.ListOIDsCalls() +
			schedStore.ListCalls() + schedStore.InsertCalls() + schedStore.DeleteKeyCalls() + schedStore.RemoveOIDCalls() + schedStore.HasKeyCalls()
	}

	var callsAtCancel int
	stateStore.ReadPageHook = func(n int, oid, startAfter string, max int) error {
		if n == 1 {
			callsAtCancel = totalStoreCalls()
			cancel()
			return context.Canceled
		}
		return nil
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	var out bytes.Buffer
	_, err := rec.Run(ctx, false, &out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if schedStore.InsertCalls() != 0 {
		t.Fatalf("expected 0 Insert calls, got %d", schedStore.InsertCalls())
	}

	callsAfterRun := totalStoreCalls()
	if callsAfterRun != callsAtCancel {
		t.Fatalf("expected 0 store calls after cancel, got %d (before=%d, after=%d)", callsAfterRun-callsAtCancel, callsAtCancel, callsAfterRun)
	}
}

// U-SR-21: the reconcile_summary JSON line has counter_pages and state_pages equal to Summary; old fields keep their names
func TestU_SR_21(t *testing.T) {
	ctx := context.Background()
	nowSec := int64(100 * 60)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		SchedulePageSize:   2,
		ReconcileOpsPerSec: 100000,
	}

	stateStore := store.NewFakeStateStore()
	counterStore := store.NewFakeCounterStore()
	schedStore := store.NewFakeScheduleStore()
	ctlStore := store.NewFakeControlStore()

	ctlStore.Set("", "b1", &protocol.BucketControl{
		BucketName:    "b1",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})
	counterStore.Set(".b1.0.1.0", "k1", 5)

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	lastLine := lines[len(lines)-1]

	var rawMap map[string]interface{}
	if err := json.Unmarshal([]byte(lastLine), &rawMap); err != nil {
		t.Fatalf("Unmarshal summary json failed: %v", err)
	}

	requiredFields := []string{
		"event", "controls", "counter_oids", "keys", "hints", "errors",
		"deleted_buckets", "purge_due_buckets", "purged_buckets", "removed_oids",
		"counter_pages", "state_pages",
	}
	for _, field := range requiredFields {
		if _, ok := rawMap[field]; !ok {
			t.Fatalf("missing field %q in JSON summary: %s", field, lastLine)
		}
	}

	if int(rawMap["counter_pages"].(float64)) != summary.CounterPages {
		t.Fatalf("counter_pages in JSON (%v) != summary (%d)", rawMap["counter_pages"], summary.CounterPages)
	}
	if int(rawMap["state_pages"].(float64)) != summary.StatePages {
		t.Fatalf("state_pages in JSON (%v) != summary (%d)", rawMap["state_pages"], summary.StatePages)
	}
}

// U-SR-23: Regression coverage: Group skips cleanly on ErrCounterInvalid during ReadPage without corrupted summary
func TestU_SR_23(t *testing.T) {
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

	ctlStore.Set("", "b_inv", &protocol.BucketControl{
		BucketName:    "b_inv",
		NumShards:     1,
		ShardVersion:  0,
		ReshardStatus: protocol.ControlStatusActive,
	})

	counterStore.Set(".b_inv.0.1.0", "k1", 5)
	counterStore.NextReadPageError = store.ErrCounterInvalid

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Run should not return fatal error on ErrCounterInvalid: %v", err)
	}

	if summary.Errors != 1 {
		t.Fatalf("expected errors=1, got %d", summary.Errors)
	}
	if summary.Hints != 0 {
		t.Fatalf("expected hints=0, got %d", summary.Hints)
	}
}

// U-SR-24: Regression coverage: Groups processed strictly in increasing stateOID order regardless of ListOIDs iteration order
func TestU_SR_24(t *testing.T) {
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

	// Insert 3 buckets: z_bucket, a_bucket, m_bucket
	for _, b := range []string{"z_bucket", "a_bucket", "m_bucket"} {
		ctlStore.Set("", b, &protocol.BucketControl{
			BucketName:    b,
			NumShards:     1,
			ShardVersion:  0,
			ReshardStatus: protocol.ControlStatusActive,
		})
		counterStore.Set(fmt.Sprintf(".%s.0.1.0", b), "k1", 5)
	}

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	var out bytes.Buffer
	summary, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if summary.Hints != 3 {
		t.Fatalf("expected 3 hints, got %d", summary.Hints)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var hintedBuckets []string
	for _, l := range lines {
		var h ReconcileHintLog
		if err := json.Unmarshal([]byte(l), &h); err == nil && h.Event == "reconcile_hint" {
			hintedBuckets = append(hintedBuckets, h.BucketInstance)
		}
	}

	expectedOrder := []string{"a_bucket", "m_bucket", "z_bucket"}
	if len(hintedBuckets) != 3 {
		t.Fatalf("expected 3 hinted buckets, got %d", len(hintedBuckets))
	}
	for i := range expectedOrder {
		if hintedBuckets[i] != expectedOrder[i] {
			t.Fatalf("order mismatch at %d: expected %s, got %s", i, expectedOrder[i], hintedBuckets[i])
		}
	}
}
