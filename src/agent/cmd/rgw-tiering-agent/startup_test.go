// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit test for daemon startup log serialization.
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §8.1; docs/PLANS/worker-v1/FIX_v1.md §2.3, §3.2; docs/PLANS/agent-backoff/PLAN_v1.md §5.3, §6.3, §9.1; docs/PLANS/sched-scale/PLAN_v1.md §7, §8; docs/PLANS/sched-scale/FIX_v1.md §3.5.4.
// Key Invariant: JSON startup log contains transition_lane_size and transition_lane_capacity matching resolved config; dispatch guard fields serialized at end.
// Boundary: Unit tests for cmd/rgw-tiering-agent.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/strycks/rgw-tiering-agent/internal/clock"
	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/dispatch"
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/scheduler"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

func recvWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
	var zero T
	return zero
}

func TestU_WO_30(t *testing.T) {
	ds := int64(86400)
	ns := "tiering"
	ingressIDs := []uint32{1, 2}

	pol := policy.Policy{
		EWMAAlpha: 0.5,
		Tiers: []policy.Tier{
			{StorageClass: "STANDARD", AlsoMatches: []string{}, MinScore: 1.0},
			{StorageClass: "COLD", AlsoMatches: []string{}, MinScore: 0.25},
		},
		MinObjectSizeBytes: 0,
		DeferDays:          1,
		MaxEvalHorizonDays: 3650,
	}

	// 1. Default config: transition_lane_size=1, transition_lane_capacity=64
	cfgDefault := &config.ResolvedConfig{
		WorkerCount:            4,
		TransitionSocket:       "/run/transition.sock",
		TransitionLaneSize:     1,
		TransitionLaneCapacity: 64,
		Policy:                 pol,
	}

	sLog1 := newStartupLog(cfgDefault, ds, ns, ingressIDs)
	data1, err := json.Marshal(sLog1)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var m1 map[string]any
	if err := json.Unmarshal(data1, &m1); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if m1["event"] != "startup" {
		t.Fatalf("expected event=startup, got %v", m1["event"])
	}
	if int64(m1["day_seconds"].(float64)) != ds {
		t.Fatalf("expected day_seconds=%d, got %v", ds, m1["day_seconds"])
	}
	if m1["namespace"] != ns {
		t.Fatalf("expected namespace=%s, got %v", ns, m1["namespace"])
	}
	if int(m1["worker_count"].(float64)) != cfgDefault.WorkerCount {
		t.Fatalf("expected worker_count=%d, got %v", cfgDefault.WorkerCount, m1["worker_count"])
	}
	if m1["transition_socket"] != cfgDefault.TransitionSocket {
		t.Fatalf("expected transition_socket=%s, got %v", cfgDefault.TransitionSocket, m1["transition_socket"])
	}
	if int(m1["transition_lane_size"].(float64)) != 1 {
		t.Fatalf("expected transition_lane_size=1, got %v", m1["transition_lane_size"])
	}
	if int(m1["transition_lane_capacity"].(float64)) != 64 {
		t.Fatalf("expected transition_lane_capacity=64, got %v", m1["transition_lane_capacity"])
	}

	rawIDs, ok := m1["ingress_ids"].([]any)
	if !ok || len(rawIDs) != 2 || int(rawIDs[0].(float64)) != 1 || int(rawIDs[1].(float64)) != 2 {
		t.Fatalf("expected ingress_ids=[1, 2], got %v", m1["ingress_ids"])
	}

	// Verify policy round-tripped
	polBytes, _ := json.Marshal(m1["policy"])
	var parsedPol policy.Policy
	if err := json.Unmarshal(polBytes, &parsedPol); err != nil {
		t.Fatalf("unmarshal policy failed: %v", err)
	}
	if !reflect.DeepEqual(parsedPol, pol) {
		t.Fatalf("expected policy %+v, got %+v", pol, parsedPol)
	}

	// 2. Custom config: transition_lane_size=2, transition_lane_capacity=8
	cfgCustom := &config.ResolvedConfig{
		WorkerCount:            4,
		TransitionSocket:       "/run/transition.sock",
		TransitionLaneSize:     2,
		TransitionLaneCapacity: 8,
		Policy:                 pol,
	}

	sLog2 := newStartupLog(cfgCustom, ds, ns, ingressIDs)
	data2, err := json.Marshal(sLog2)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var m2 map[string]any
	if err := json.Unmarshal(data2, &m2); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if int(m2["transition_lane_size"].(float64)) != 2 {
		t.Fatalf("expected transition_lane_size=2, got %v", m2["transition_lane_size"])
	}
	if int(m2["transition_lane_capacity"].(float64)) != 8 {
		t.Fatalf("expected transition_lane_capacity=8, got %v", m2["transition_lane_capacity"])
	}
}

// U-AB-29: newStartupLog contains dispatch_rate_per_sec, transitiond_breaker_failures,
// holdoff_max_entries, drop_log_full_per_interval at end with resolved config values.
func TestU_AB_29(t *testing.T) {
	ds := int64(86400)
	ns := "tiering"
	ingressIDs := []uint32{1}

	cfg := &config.ResolvedConfig{
		WorkerCount:                2,
		TransitionSocket:           "/run/t.sock",
		TransitionLaneSize:         1,
		TransitionLaneCapacity:     10,
		DispatchRatePerSec:         50,
		TransitiondBreakerFailures: 7,
		HoldoffMaxEntries:          500,
		DropLogFullPerInterval:     3,
	}

	sLog := newStartupLog(cfg, ds, ns, ingressIDs)
	data, err := json.Marshal(sLog)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if int(m["dispatch_rate_per_sec"].(float64)) != 50 {
		t.Fatalf("expected dispatch_rate_per_sec=50, got %v", m["dispatch_rate_per_sec"])
	}
	if int(m["transitiond_breaker_failures"].(float64)) != 7 {
		t.Fatalf("expected transitiond_breaker_failures=7, got %v", m["transitiond_breaker_failures"])
	}
	if int(m["holdoff_max_entries"].(float64)) != 500 {
		t.Fatalf("expected holdoff_max_entries=500, got %v", m["holdoff_max_entries"])
	}
	if int(m["drop_log_full_per_interval"].(float64)) != 3 {
		t.Fatalf("expected drop_log_full_per_interval=3, got %v", m["drop_log_full_per_interval"])
	}

	// Verify the 4 fields appear at the end of the JSON object
	str := string(data)
	idx1 := strings.Index(str, `"dispatch_rate_per_sec":`)
	idx2 := strings.Index(str, `"transitiond_breaker_failures":`)
	idx3 := strings.Index(str, `"holdoff_max_entries":`)
	idx4 := strings.Index(str, `"drop_log_full_per_interval":`)

	if !(idx1 < idx2 && idx2 < idx3 && idx3 < idx4) {
		t.Fatalf("expected 4 dispatch fields at end in order, got indices: %d, %d, %d, %d in %s", idx1, idx2, idx3, idx4, str)
	}
}

// U-AB-30: buildDispatchGuard: defaults -> Limiter, Breaker, Holdoff, DropLog non-nil;
// dispatch_rate_per_sec 0 -> Limiter nil; transitiond_breaker_failures 0 -> Breaker nil;
// holdoff_max_entries 0 -> Holdoff nil.
func TestU_AB_30(t *testing.T) {
	tmpDir := t.TempDir()
	confPath := filepath.Join(tmpDir, "ceph.conf")
	keyPath := filepath.Join(tmpDir, "keyring")
	ingPath := filepath.Join(tmpDir, "ingress")
	_ = os.WriteFile(confPath, []byte("#"), 0600)
	_ = os.WriteFile(keyPath, []byte("#"), 0600)
	_ = os.WriteFile(ingPath, []byte("1\n"), 0600)
	jsonStr := fmt.Sprintf(`{
		"ceph_conf": %q,
		"ceph_identity": "client.admin",
		"keyring_path": %q,
		"state_pool": "sp",
		"control_pool": "cp",
		"counter_pool": "cntp",
		"schedule_pool": "schp",
		"ingress_ids_file": %q,
		"transition_socket": "/tmp/t.sock",
		"policy": {
			"ewma_alpha": 0.5,
			"tiers": [{"storage_class": "STANDARD", "also_matches": [], "min_score": 0}],
			"min_object_size_bytes": 0,
			"defer_days": 1,
			"max_eval_horizon_days": 365
		}
	}`, confPath, keyPath, ingPath)

	resolved, err := config.Load(strings.NewReader(jsonStr))
	if err != nil {
		t.Fatalf("config.Load failed: %v", err)
	}

	clk := clock.NewRealClock()
	m := observability.NewMetrics()

	// 1. Defaults: all non-nil
	g, dl := buildDispatchGuard(resolved, clk, m)
	if g.Limiter == nil {
		t.Fatal("expected Limiter non-nil by default")
	}
	if g.Breaker == nil {
		t.Fatal("expected Breaker non-nil by default")
	}
	if g.Holdoff == nil {
		t.Fatal("expected Holdoff non-nil by default")
	}
	if dl == nil {
		t.Fatal("expected DropLog non-nil by default")
	}

	// 2. dispatch_rate_per_sec = 0 -> Limiter nil
	cfgNoLimiter := *resolved
	cfgNoLimiter.DispatchRatePerSec = 0
	g2, dl2 := buildDispatchGuard(&cfgNoLimiter, clk, m)
	if g2.Limiter != nil {
		t.Fatal("expected Limiter nil when dispatch_rate_per_sec=0")
	}
	if g2.Breaker == nil || g2.Holdoff == nil || dl2 == nil {
		t.Fatal("expected other components non-nil")
	}

	// 3. transitiond_breaker_failures = 0 -> Breaker nil
	cfgNoBreaker := *resolved
	cfgNoBreaker.TransitiondBreakerFailures = 0
	g3, dl3 := buildDispatchGuard(&cfgNoBreaker, clk, m)
	if g3.Breaker != nil {
		t.Fatal("expected Breaker nil when transitiond_breaker_failures=0")
	}
	if g3.Limiter == nil || g3.Holdoff == nil || dl3 == nil {
		t.Fatal("expected other components non-nil")
	}

	// 4. holdoff_max_entries = 0 -> Holdoff nil
	cfgNoHoldoff := *resolved
	cfgNoHoldoff.HoldoffMaxEntries = 0
	g4, dl4 := buildDispatchGuard(&cfgNoHoldoff, clk, m)
	if g4.Holdoff != nil {
		t.Fatal("expected Holdoff nil when holdoff_max_entries=0")
	}
	if g4.Limiter == nil || g4.Breaker == nil || dl4 == nil {
		t.Fatal("expected other components non-nil")
	}
}

// U-SS-18: newStartupLog contains agent_shard_count, agent_shard_index, scheduler_scan_concurrency,
// schedule_reap_workers, schedule_reap_ops_per_sec at the end with config values.
func TestU_SS_18(t *testing.T) {
	ds := int64(86400)
	ns := "tiering"
	ingressIDs := []uint32{1}

	cfg := &config.ResolvedConfig{
		WorkerCount:              2,
		TransitionSocket:         "/run/t.sock",
		TransitionLaneSize:       1,
		TransitionLaneCapacity:   10,
		AgentShardCount:          4,
		AgentShardIndex:          2,
		SchedulerScanConcurrency: 8,
		ScheduleReapWorkers:      3,
		ScheduleReapOpsPerSec:    25,
	}

	sLog := newStartupLog(cfg, ds, ns, ingressIDs)
	data, err := json.Marshal(sLog)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if int(m["agent_shard_count"].(float64)) != 4 {
		t.Fatalf("expected agent_shard_count=4, got %v", m["agent_shard_count"])
	}
	if int(m["agent_shard_index"].(float64)) != 2 {
		t.Fatalf("expected agent_shard_index=2, got %v", m["agent_shard_index"])
	}
	if int(m["scheduler_scan_concurrency"].(float64)) != 8 {
		t.Fatalf("expected scheduler_scan_concurrency=8, got %v", m["scheduler_scan_concurrency"])
	}
	if int(m["schedule_reap_workers"].(float64)) != 3 {
		t.Fatalf("expected schedule_reap_workers=3, got %v", m["schedule_reap_workers"])
	}
	if int(m["schedule_reap_ops_per_sec"].(float64)) != 25 {
		t.Fatalf("expected schedule_reap_ops_per_sec=25, got %v", m["schedule_reap_ops_per_sec"])
	}

	// Verify order at end
	str := string(data)
	idx1 := strings.Index(str, `"agent_shard_count":`)
	idx2 := strings.Index(str, `"agent_shard_index":`)
	idx3 := strings.Index(str, `"scheduler_scan_concurrency":`)
	idx4 := strings.Index(str, `"schedule_reap_workers":`)
	idx5 := strings.Index(str, `"schedule_reap_ops_per_sec":`)

	if !(idx1 < idx2 && idx2 < idx3 && idx3 < idx4 && idx4 < idx5) {
		t.Fatalf("expected 5 scale fields at end in order, got indices: %d, %d, %d, %d, %d in %s", idx1, idx2, idx3, idx4, idx5, str)
	}
}

// U-SS-19: buildScanAndReaper store creation and reaper wiring.
func TestU_SS_19(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(1000, 0))
	var logBuf bytes.Buffer
	logger := observability.NewLogger(&logBuf)

	type limiterCall struct {
		rate int
		res  *dispatch.Limiter
	}
	var limiterCalls []limiterCall
	origLimiter := newReapLimiter
	newReapLimiter = func(rate int, c clock.Clock, s dispatch.SleepFunc) *dispatch.Limiter {
		res := dispatch.NewLimiter(rate, c, s)
		limiterCalls = append(limiterCalls, limiterCall{rate: rate, res: res})
		return res
	}
	t.Cleanup(func() {
		newReapLimiter = origLimiter
	})

	// Case 1: concurrency 3, workers 2, ops 0, capacity 10
	cfg1 := &config.ResolvedConfig{
		SchedulerScanConcurrency:  3,
		ScheduleReapWorkers:       2,
		ScheduleReapOpsPerSec:     0,
		ScheduleReapQueueCapacity: 10,
	}

	base := store.NewFakeScheduleStore()
	var made []*store.FakeScheduleStore
	newStore1 := func() (store.ScheduleStore, error) {
		fs := store.NewFakeScheduleStore()
		fs.ShareDataFrom(base)
		made = append(made, fs)
		return fs, nil
	}

	m1 := observability.NewMetrics()
	scanStores, reaper, err := buildScanAndReaper(cfg1, newStore1, clk, m1, logger)
	if err != nil {
		t.Fatalf("unexpected error in Case 1: %v", err)
	}
	if len(made) != 5 {
		t.Fatalf("expected 5 stores made, got %d", len(made))
	}
	for i := 0; i < 3; i++ {
		if scanStores[i] != made[i] {
			t.Fatalf("expected scanStores[%d] == made[%d]", i, i)
		}
	}
	if len(limiterCalls) != 0 {
		t.Fatalf("expected no newReapLimiter calls for ops 0, got %d", len(limiterCalls))
	}
	if reaper == nil {
		t.Fatal("expected non-nil reaper")
	}

	// Create 5 empty OIDs "1..r.0.<i>" in base
	ctx := context.Background()
	vers := make([]uint64, 5)
	for i := 0; i < 5; i++ {
		oid := fmt.Sprintf("1..r.0.%d", i)
		_ = base.Insert(ctx, oid, "v")
		_ = base.DeleteKey(ctx, oid, "v")
		_, _, ver, _ := base.ReadPageVersioned(ctx, oid, "", 10)
		vers[i] = ver
	}

	hookCh := make(chan string, 5)
	for i := 3; i <= 4; i++ {
		made[i].RemoveOIDHook = func(n int, oid string) error {
			hookCh <- oid
			return nil
		}
	}

	reapCtx, cancelReap := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancelReap()
		reaper.Wait()
	})
	reaper.Start(reapCtx)

	for i := 0; i < 5; i++ {
		oid := fmt.Sprintf("1..r.0.%d", i)
		res := reaper.Enqueue(oid, vers[i])
		if res != scheduler.ReapAccepted {
			t.Fatalf("expected ReapAccepted for %s, got %v", oid, res)
		}
	}

	for i := 0; i < 5; i++ {
		recvWithin(t, hookCh, fmt.Sprintf("hook item %d", i))
	}

	cancelReap()
	reaper.Wait()

	snap1 := m1.Snapshot(0, 0)
	if snap1.ScheduleOidRemoved != 5 {
		t.Fatalf("expected schedule_oid_removed=5, got %d", snap1.ScheduleOidRemoved)
	}
	if reaper.PendingLen() != 0 {
		t.Fatalf("expected PendingLen()==0, got %d", reaper.PendingLen())
	}
	var remainingOIDs []string
	_ = base.ListOIDs(ctx, func(oid string) error {
		if strings.HasPrefix(oid, "1..r.") {
			remainingOIDs = append(remainingOIDs, oid)
		}
		return nil
	})
	if len(remainingOIDs) != 0 {
		t.Fatalf("expected 5 OIDs gone, found remaining: %v", remainingOIDs)
	}
	for i := 0; i < 3; i++ {
		if made[i].RemoveOIDCalls() != 0 {
			t.Fatalf("expected made[%d].RemoveOIDCalls() == 0, got %d", i, made[i].RemoveOIDCalls())
		}
	}
	if made[3].RemoveOIDCalls()+made[4].RemoveOIDCalls() != 5 {
		t.Fatalf("expected made[3]+made[4] RemoveOIDCalls == 5, got %d", made[3].RemoveOIDCalls()+made[4].RemoveOIDCalls())
	}

	// Case 2: ops 7
	cfg2 := &config.ResolvedConfig{
		SchedulerScanConcurrency:  3,
		ScheduleReapWorkers:       2,
		ScheduleReapOpsPerSec:     7,
		ScheduleReapQueueCapacity: 10,
	}
	m2 := observability.NewMetrics()
	limiterCalls = nil
	newStore2 := func() (store.ScheduleStore, error) {
		return store.NewFakeScheduleStore(), nil
	}
	_, reaper2, err2 := buildScanAndReaper(cfg2, newStore2, clk, m2, logger)
	if err2 != nil {
		t.Fatalf("unexpected error in Case 2: %v", err2)
	}
	if len(limiterCalls) != 1 {
		t.Fatalf("expected 1 call to newReapLimiter, got %d", len(limiterCalls))
	}
	if limiterCalls[0].rate != 7 || limiterCalls[0].res == nil {
		t.Fatalf("expected limiterCall rate 7 and non-nil res, got rate %d, res %v", limiterCalls[0].rate, limiterCalls[0].res)
	}
	if reaper2 == nil {
		t.Fatal("expected non-nil reaper in Case 2")
	}

	// Case 3: fails on 4th call
	failCalls := 0
	newStoreFailAt4 := func() (store.ScheduleStore, error) {
		failCalls++
		if failCalls == 4 {
			return nil, errors.New("simulated error at store 4")
		}
		return store.NewFakeScheduleStore(), nil
	}
	scanFail, reapFail, errFail := buildScanAndReaper(cfg1, newStoreFailAt4, clk, m1, logger)
	if errFail == nil {
		t.Fatal("expected error on 4th call, got nil")
	}
	if scanFail != nil {
		t.Fatalf("expected scanFail=nil, got %v", scanFail)
	}
	if reapFail != nil {
		t.Fatalf("expected reapFail=nil, got %v", reapFail)
	}
	if failCalls != 4 {
		t.Fatalf("expected failCalls=4, got %d", failCalls)
	}
}
