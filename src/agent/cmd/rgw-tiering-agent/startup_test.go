// Purpose: Unit test for daemon startup log serialization.
// Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §8.1; docs/PLANS/worker-v1/FIX_v1.md §2.3, §3.2.
// Key Invariant: JSON startup log contains transition_lane_size and transition_lane_capacity matching resolved config.
// Boundary: Unit tests for cmd/rgw-tiering-agent.

package main

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/strycks/rgw-tiering-agent/internal/config"
	"github.com/strycks/rgw-tiering-agent/internal/policy"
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
