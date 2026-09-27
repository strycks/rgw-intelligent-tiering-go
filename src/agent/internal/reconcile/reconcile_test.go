// Purpose: Unit tests for Reconciler service covering U-RC-01.
// Spec reference: PLAN_v1.md §16, §21.1 (U-RC-01).
// Key Invariant: Hints inserted only for unindexed deltas; unknown ingress IDs and already evaluated counts skipped.
// Boundary: In-memory reconciler tests.

package reconcile

import (
	"bytes"
	"context"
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
	st4 := state.State{Generation: 2, Deleted: true, Score: 0, LastEvalDay: 90, NextEvalDay: -1, LastCnt: 2}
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
