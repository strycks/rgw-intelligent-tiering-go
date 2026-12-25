// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for Scheduler service covering U-DAY-02, U-OID-01, and U-SC-01..U-SC-05.
// Spec reference: PLAN_v1.md §21.1.
// Key Invariant: Enforces strict closed day indexing, schedule OID parsing, and job dispatch guarantees.
// Boundary: In-memory scheduler tests using fake stores and clocks.

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/inflight"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/queue"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

// U-DAY-02: now=185 s, ds=60, grace=15000 -> closed_day = DayIndex(170,60) − 1 = 1; now=5 s, grace 10000 -> error
func TestU_DAY_02(t *testing.T) {
	// Case 1: now=185s, ds=60, grace=15000ms -> 185 - 15 = 170 -> DayIndex(170, 60) = 2 -> closed_day = 1
	cd, err := ClosedDay(185, 15000, 60)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cd != 1 {
		t.Fatalf("expected closed_day 1, got %d", cd)
	}

	// Case 2: now=5s, ds=60, grace=10000ms -> 5 - 10 = -5 < 0 -> error
	_, err = ClosedDay(5, 10000, 60)
	if err == nil {
		t.Fatal("expected error for now < grace, got nil")
	}
}

// U-OID-01: parse 5..a.b.c.0.7 (T empty, B a.b.c); 5.t.b.0.7; error: 4 tokens; D 05; V -1; B empty (5.t..0.7)
func TestU_OID_01(t *testing.T) {
	// 1. 5..a.b.c.0.7 -> T="", B="a.b.c", D=5, V=0, S=7
	info, err := ParseScheduleOID("5..a.b.c.0.7")
	if err != nil {
		t.Fatalf("unexpected error parsing 5..a.b.c.0.7: %v", err)
	}
	if info.Day != 5 || info.Tenant != "" || info.BucketInstance != "a.b.c" || info.ShardVersion != 0 || info.Shard != 7 {
		t.Fatalf("unexpected parsed info: %+v", info)
	}

	// 2. 5.t.b.0.7 -> T="t", B="b", D=5, V=0, S=7
	info, err = ParseScheduleOID("5.t.b.0.7")
	if err != nil {
		t.Fatalf("unexpected error parsing 5.t.b.0.7: %v", err)
	}
	if info.Day != 5 || info.Tenant != "t" || info.BucketInstance != "b" || info.ShardVersion != 0 || info.Shard != 7 {
		t.Fatalf("unexpected parsed info: %+v", info)
	}

	// 3. Error cases
	errorCases := []string{
		"1.2.3.4",     // 4 tokens
		"05.t.b.0.7",   // non-canonical D
		"5.t.b.-1.7",   // negative V
		"5.t..0.7",     // empty bucket instance
		"-1.t.b.0.7",   // negative D
	}

	for _, tc := range errorCases {
		_, err := ParseScheduleOID(tc)
		if err == nil {
			t.Fatalf("expected parse error for %q, got nil", tc)
		}
	}
}

// U-SC-01: fake: OID D=1,2 closed, D=3 open; an identity present at D=1 and D=2 -> push in ascending D; duplicate identity pushed once; D=3 not pushed
func TestU_SC_01(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	// now = 200s, ds = 60, grace = 10000ms -> closed_day = DayIndex(190, 60) - 1 = 3 - 1 = 2
	// So D=1,2 are closed; D=3 is open.
	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oid1 := "1..b.0.0"
	oid2 := "2..b.0.0"
	oid3 := "3..b.0.0"

	// Key "k1" is present in D=1 and D=2
	if err := schedStore.Insert(ctx, oid1, "k1"); err != nil {
		t.Fatalf("Insert oid1 failed: %v", err)
	}
	if err := schedStore.Insert(ctx, oid2, "k1"); err != nil {
		t.Fatalf("Insert oid2 k1 failed: %v", err)
	}
	// Key "k2" is present in D=2
	if err := schedStore.Insert(ctx, oid2, "k2"); err != nil {
		t.Fatalf("Insert oid2 k2 failed: %v", err)
	}
	// Key "k3" is present in D=3 (open)
	if err := schedStore.Insert(ctx, oid3, "k3"); err != nil {
		t.Fatalf("Insert oid3 failed: %v", err)
	}

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	err := sch.RunPass(ctx, Selection{ClosedDay: 2})
	if err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}

	// Should push (D=1, k1) and (D=2, k2)
	// (D=2, k1) should be suppressed by inflight!
	// (D=3, k3) should not be pushed!
	if q.Len() != 2 {
		t.Fatalf("expected 2 jobs in queue, got %d", q.Len())
	}

	j1, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("Pop j1 failed: %v", err)
	}
	if j1.Day != 1 || j1.Key != "k1" {
		t.Fatalf("expected first job (D=1, k1), got %+v", j1)
	}

	j2, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("Pop j2 failed: %v", err)
	}
	if j2.Day != 2 || j2.Key != "k2" {
		t.Fatalf("expected second job (D=2, k2), got %+v", j2)
	}
}

// U-SC-02: fake: OID closed empty; OID open empty -> only closed OID gets RemoveOID
func TestU_SC_02(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	// now = 200s, ds = 60, grace = 10000ms -> closed_day = 2
	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oidClosedEmpty := "1..b.0.0"
	oidOpenEmpty := "3..b.0.0"

	// Create empty OIDs by inserting and then deleting key
	if err := schedStore.Insert(ctx, oidClosedEmpty, "dummy"); err != nil {
		t.Fatalf("Insert oidClosedEmpty failed: %v", err)
	}
	if err := schedStore.DeleteKey(ctx, oidClosedEmpty, "dummy"); err != nil {
		t.Fatalf("DeleteKey oidClosedEmpty failed: %v", err)
	}

	if err := schedStore.Insert(ctx, oidOpenEmpty, "dummy"); err != nil {
		t.Fatalf("Insert oidOpenEmpty failed: %v", err)
	}
	if err := schedStore.DeleteKey(ctx, oidOpenEmpty, "dummy"); err != nil {
		t.Fatalf("DeleteKey oidOpenEmpty failed: %v", err)
	}

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Run pass including open day so both are examined
	err := sch.RunPass(ctx, Selection{ClosedDay: 2, IncludeOpenDay: true})
	if err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}

	// Verify only oidClosedEmpty was removed
	var remaining []string
	if err := schedStore.ListOIDs(ctx, func(oid string) error {
		remaining = append(remaining, oid)
		return nil
	}); err != nil {
		t.Fatalf("ListOIDs failed: %v", err)
	}

	if len(remaining) != 1 || remaining[0] != oidOpenEmpty {
		t.Fatalf("expected only open OID %q to remain, got %v", oidOpenEmpty, remaining)
	}
}

// U-SC-03: page_size 2, 5 keys -> 5 jobs; startAfter correct
func TestU_SC_03(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 2,
	}

	oid := "1..b.0.0"
	for i := 1; i <= 5; i++ {
		if err := schedStore.Insert(ctx, oid, fmt.Sprintf("key-%d", i)); err != nil {
			t.Fatalf("Insert key-%d failed: %v", i, err)
		}
	}

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)
	err := sch.RunPass(ctx, Selection{ClosedDay: 2})
	if err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}

	if q.Len() != 5 {
		t.Fatalf("expected 5 jobs, got %d", q.Len())
	}
}

// U-SC-04: queue cap 1, slow worker, short tick -> Push blocks, no lost jobs, no overlapping passes
func TestU_SC_04(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(1) // capacity 1
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	clk := clock.NewFakeClock(time.Unix(200, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
		SchedulerTickMs:  10, // short tick
	}

	oid := "1..b.0.0"
	if err := schedStore.Insert(ctx, oid, "k1"); err != nil {
		t.Fatalf("Insert k1 failed: %v", err)
	}
	if err := schedStore.Insert(ctx, oid, "k2"); err != nil {
		t.Fatalf("Insert k2 failed: %v", err)
	}

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Start scheduler in background
	go func() {
		if err := sch.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			panic(err)
		}
	}()

	// Read job 1 slowly
	time.Sleep(50 * time.Millisecond)
	j1, err := q.Pop(ctx)
	if err != nil || j1.Key != "k1" {
		t.Fatalf("expected k1, got %+v (err: %v)", j1, err)
	}

	// Read job 2
	time.Sleep(50 * time.Millisecond)
	j2, err := q.Pop(ctx)
	if err != nil || j2.Key != "k2" {
		t.Fatalf("expected k2, got %+v (err: %v)", j2, err)
	}
}

// U-SC-05: --include-open-day with empty open OID -> does NOT RemoveOID
func TestU_SC_05(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	// now = 200s, ds = 60, grace = 10000ms -> closed_day = 2; day 3 is open
	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oidOpenEmpty := "3..b.0.0"
	if err := schedStore.Insert(ctx, oidOpenEmpty, "dummy"); err != nil {
		t.Fatalf("Insert oidOpenEmpty failed: %v", err)
	}
	if err := schedStore.DeleteKey(ctx, oidOpenEmpty, "dummy"); err != nil {
		t.Fatalf("DeleteKey oidOpenEmpty failed: %v", err)
	}

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, nil)

	// Pass with includeOpenDay = true
	err := sch.RunPass(ctx, Selection{ClosedDay: 2, IncludeOpenDay: true})
	if err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}

	// Open OID must NOT be removed
	var remaining []string
	if err := schedStore.ListOIDs(ctx, func(oid string) error {
		remaining = append(remaining, oid)
		return nil
	}); err != nil {
		t.Fatalf("ListOIDs failed: %v", err)
	}

	if len(remaining) != 1 || remaining[0] != oidOpenEmpty {
		t.Fatalf("expected open OID %q to remain intact, got %v", oidOpenEmpty, remaining)
	}
}

// U-SC-06: RemoveOID error -> schedule_oid_removed does NOT increment; diag remove_oid emitted
func TestU_SC_06(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	var buf bytes.Buffer
	logger := observability.NewLogger(&buf)

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	oidClosedEmpty := "1..b.0.0"
	if err := schedStore.Insert(ctx, oidClosedEmpty, "dummy"); err != nil {
		t.Fatalf("Insert oidClosedEmpty failed: %v", err)
	}
	if err := schedStore.DeleteKey(ctx, oidClosedEmpty, "dummy"); err != nil {
		t.Fatalf("DeleteKey oidClosedEmpty failed: %v", err)
	}

	// Inject error into RemoveOID
	schedStore.NextRemoveOIDError = errors.New("simulated remove error")

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, logger)
	err := sch.RunPass(ctx, Selection{ClosedDay: 2})
	if err != nil {
		t.Fatalf("RunPass failed: %v", err)
	}

	snap := metrics.Snapshot(0, 0)
	if snap.ScheduleOidRemoved != 0 {
		t.Fatalf("expected ScheduleOidRemoved == 0, got %d", snap.ScheduleOidRemoved)
	}

	// Verify diag event was logged
	out := buf.String()
	if !strings.Contains(out, `"event":"diag"`) || !strings.Contains(out, `"op":"remove_oid"`) || !strings.Contains(out, `"level":"warn"`) {
		t.Fatalf("expected diag remove_oid with warn level, got: %s", out)
	}
}

// U-SC-07: ListOIDs error -> list_error +1; diag list_oids level error; RunPass returns error
func TestU_SC_07(t *testing.T) {
	ctx := context.Background()
	schedStore := store.NewFakeScheduleStore()
	q := queue.NewChannelQueue(10)
	inf := inflight.NewSet()
	metrics := observability.NewMetrics()

	var buf bytes.Buffer
	logger := observability.NewLogger(&buf)

	nowSec := int64(200)
	clk := clock.NewFakeClock(time.Unix(nowSec, 0))

	cfg := &config.ResolvedConfig{
		CloseGraceMs:     10000,
		SchedulePageSize: 10,
	}

	// Inject error into ListOIDs
	schedStore.NextListError = errors.New("simulated list error")

	sch := NewScheduler(cfg, 60, clk, schedStore, q, inf, metrics, logger)
	err := sch.RunPass(ctx, Selection{ClosedDay: 2})
	if err == nil {
		t.Fatal("expected RunPass to return error on ListOIDs failure, got nil")
	}

	snap := metrics.Snapshot(0, 0)
	if snap.ListError != 1 {
		t.Fatalf("expected ListError == 1, got %d", snap.ListError)
	}

	out := buf.String()
	if !strings.Contains(out, `"event":"diag"`) || !strings.Contains(out, `"op":"list_oids"`) || !strings.Contains(out, `"level":"error"`) {
		t.Fatalf("expected diag list_oids with error level, got: %s", out)
	}
}
