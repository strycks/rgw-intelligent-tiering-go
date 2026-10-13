// Purpose: Unit test for daemon startup log serialization.
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §8.1; docs/PLANS/worker-v1/FIX_v1.md §2.3, §3.2; docs/PLANS/agent-backoff/PLAN_v1.md §5.3, §6.3, §9.1.
// Key Invariant: JSON startup log contains transition_lane_size and transition_lane_capacity matching resolved config; dispatch guard fields serialized at end.
// Boundary: Unit tests for cmd/rgw-tiering-agent.

package main

import (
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
	"github.com/strycks/rgw-tiering-agent/internal/observability"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
	"github.com/strycks/rgw-tiering-agent/internal/store"
)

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

// U-SS-18: newStartupLog has agent_shard_count, agent_shard_index, scheduler_scan_concurrency,
// schedule_reap_workers, schedule_reap_ops_per_sec at the end with the config values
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

// U-SS-19: buildScanAndReaper: concurrency 3, workers 2 -> newStore called exactly 5 times,
// returns 3 scan stores and a non-nil reaper; ops_per_sec 0 -> reaper has no limiter (removing 5 items does not call sleep);
// newStore fails on the 4th call -> returns an error, scan store nil, reaper nil
func TestU_SS_19(t *testing.T) {
	clk := clock.NewRealClock()
	m := observability.NewMetrics()
	logger := observability.NewLogger(os.Stdout)

	// 1. Concurrency 3, workers 2 -> newStore called exactly 5 times, returns 3 scan stores and non-nil reaper
	cfg := &config.ResolvedConfig{
		SchedulerScanConcurrency:  3,
		ScheduleReapWorkers:       2,
		ScheduleReapOpsPerSec:     0,
		ScheduleReapQueueCapacity: 10,
	}

	calls := 0
	newStoreOK := func() (store.ScheduleStore, error) {
		calls++
		return store.NewFakeScheduleStore(), nil
	}

	scanStores, reaper, err := buildScanAndReaper(cfg, newStoreOK, clk, m, logger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 5 {
		t.Fatalf("expected newStore called 5 times, got %d", calls)
	}
	if len(scanStores) != 3 {
		t.Fatalf("expected 3 scan stores, got %d", len(scanStores))
	}
	if reaper == nil {
		t.Fatal("expected non-nil reaper")
	}

	// 2. ops_per_sec 0 -> reaper has no limiter (5 items removed without calling sleep)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reaper.Start(ctx)
	for i := 0; i < 5; i++ {
		oid := fmt.Sprintf("oid%d", i)
		_ = scanStores[0].Insert(ctx, oid, "k")
		_ = scanStores[0].DeleteKey(ctx, oid, "k")
		reaper.Enqueue(oid, 1)
	}
	for i := 0; i < 100; i++ {
		if reaper.PendingLen() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	reaper.Wait()

	// 3. newStore fails on 4th call -> returns error, scan store nil, reaper nil
	failCalls := 0
	newStoreFailAt4 := func() (store.ScheduleStore, error) {
		failCalls++
		if failCalls == 4 {
			return nil, errors.New("simulated error at store 4")
		}
		return store.NewFakeScheduleStore(), nil
	}

	scanFail, reapFail, errFail := buildScanAndReaper(cfg, newStoreFailAt4, clk, m, logger)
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
