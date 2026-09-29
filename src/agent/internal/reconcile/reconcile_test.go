// Purpose: Unit tests for Reconciler service covering U-RC-01.
// Spec reference: PLAN_v1.md §16, §21.1 (U-RC-01).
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
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/state"
	"github.com/strycks/rgw-tiering-agent/internal/store"
	"github.com/strycks/rgw-tiering-ingress/protocol"
)

// U-RC-01: reconcile: fake: key tot>last_cnt; state absent; state up to date (tot==last_cnt); tombstone tot==last_cnt; cnt OID of an I that is not in the file | hints for exactly 2 keys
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
	ctlStore.SetStateOIDs([]string{".b1"}) // T="", B="b1"

	// 2. Setup counter OIDs
	validCntOID := ".b1.0.1.0"   // T="", B="b1", V=0, I=1, S=0
	invalidCntOID := ".b1.0.99.0" // I=99 (not in ingress IDs [1])

	oidState := ".b1.0.0"

	// Key 1: tot > last_cnt -> HINT
	counterStore.Set(validCntOID, "k1", 5)
	st1 := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 2}
	st1Raw, _ := state.Encode(st1)
	_ = stateStore.CAS(ctx, oidState, "k1", nil, st1Raw)

	// Key 2: state absent -> HINT
	counterStore.Set(validCntOID, "k2", 3)

	// Key 3: state sufficient (tot == last_cnt) -> NO HINT
	counterStore.Set(validCntOID, "k3", 4)
	st3 := state.State{Generation: 1, Score: 1.0, LastEvalDay: 90, NextEvalDay: 92, LastCnt: 4}
	st3Raw, _ := state.Encode(st3)
	_ = stateStore.CAS(ctx, oidState, "k3", nil, st3Raw)

	// Key 4: tombstone tot == last_cnt -> NO HINT
	counterStore.Set(validCntOID, "k4", 2)
	st4 := state.State{Generation: 2, Deleted: true, Score: 0, LastEvalDay: 90, NextEvalDay: 91, LastCnt: 2}
	st4Raw, _ := state.Encode(st4)
	_ = stateStore.CAS(ctx, oidState, "k4", nil, st4Raw)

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
	todayOID, _ := protocol.ScheduleOID(100, "", "b1", 0, 0)
	hasK1, _ := schedStore.HasKey(ctx, todayOID, "k1")
	if !hasK1 {
		t.Fatal("expected k1 hint in today schedule")
	}
	hasK2, _ := schedStore.HasKey(ctx, todayOID, "k2")
	if !hasK2 {
		t.Fatal("expected k2 hint in today schedule")
	}
	hasK3, _ := schedStore.HasKey(ctx, todayOID, "k3")
	if hasK3 {
		t.Fatal("k3 should not have a hint")
	}
	hasK4, _ := schedStore.HasKey(ctx, todayOID, "k4")
	if hasK4 {
		t.Fatal("k4 should not have a hint")
	}
}

// U-RC-02: counter overflows across 2 ingress IDs -> errors +1; no hint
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
	ctlStore.SetStateOIDs([]string{".b1"})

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

// U-RC-03: fake 2500 counter OID, 1 state OID; counting fake limiter -> token listing = 1 + ⌊2500/1000⌋ for counter; every Read/ReadPage/Insert has a token
type spyLimiter struct {
	tokens int
}

func (l *spyLimiter) Wait(ctx context.Context) error {
	l.tokens++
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
	ctlStore.SetStateOIDs([]string{".b1"}) // 1 state OID

	// 2500 counter OIDs
	for i := 0; i < 2500; i++ {
		// Use invalid ingress ID 9999 so they don't match and don't do ReadPage
		oid := fmt.Sprintf(".b1.0.9999.%d", i)
		counterStore.Set(oid, "dummy", 1)
	}

	lim := &spyLimiter{}
	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)
	rec.SetLimiter(lim)

	var out bytes.Buffer
	_, err := rec.Run(ctx, false, &out)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// State listing: 1 (open iterator) + floor(1/1000) = 1 token
	// ControlStore.Read: 1 token
	// Counter listing: 1 (open iterator) + floor(2500/1000) = 1 + 2 = 3 tokens
	// Total tokens should be 1 + 1 + 3 = 5
	expectedCounterListingTokens := 1 + (2500 / 1000) // = 3
	if expectedCounterListingTokens != 3 {
		t.Fatalf("expected 3 tokens for counter listing, got %d", expectedCounterListingTokens)
	}
	if lim.tokens != 5 {
		t.Fatalf("expected 5 total tokens (1 state list + 1 control read + 3 counter list), got %d", lim.tokens)
	}
}

// U-RC-04: cancel ctx midway -> returns ctx.Err(); no store op after the cancel
func TestU_RC_04(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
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
	ctlStore.SetStateOIDs([]string{".b1"})
	counterStore.Set(".b1.0.1.0", "k1", 5)

	// Cancel context
	cancel()

	rec := NewReconciler(cfg, 60, []uint32{1}, clk, stateStore, counterStore, schedStore, ctlStore)

	var out bytes.Buffer
	_, err := rec.Run(ctx, false, &out)
	if err == nil {
		t.Fatal("expected context error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if schedStore.InsertCalls() != 0 {
		t.Fatalf("expected 0 inserts after cancellation, got %d", schedStore.InsertCalls())
	}
}

// U-RC-05: dry-run with K containing 0xFF -> every stdout line parses with json.Decoder; key_hex is correct; inserted=false; 0 Insert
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
	ctlStore.SetStateOIDs([]string{".b1"})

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
