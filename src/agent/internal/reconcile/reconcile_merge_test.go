// Purpose: Unit tests for reconcile OID splitting, map matching, and page merging (U-SR-13..U-SR-21).
// Spec reference: docs/PLANS/sched-recon/PLAN_v1.md §5, §6, §8.1.
// Key Invariant: SRI3, SRI4, SRI5; Invariant I9.
// Boundary: In-memory reconciler tests using fake stores and token counting limiter.

package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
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
