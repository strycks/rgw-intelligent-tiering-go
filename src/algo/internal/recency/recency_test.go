// SPDX-License-Identifier: LGPL-2.1-or-later

package recency_test

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/aggregate"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
	"github.com/strycks/rgw-tiering-algo/internal/recency"
	"github.com/strycks/rgw-tiering-algo/internal/trace"
)

func buildTestCostModel(t *testing.T) *cost.Model {
	t.Helper()
	raw := map[string]any{
		"schema":  cost.ExpectedSchema,
		"example": true,
		"source":  "test",
		"unit":    "cu",
		"media": map[string]any{
			"hdd": map[string]any{
				"io_per_gib": 100,
			},
		},
		"tiers": map[string]any{
			"A": map[string]any{
				"media":               "hdd",
				"ec_k":                4,
				"ec_m":                2,
				"storage_per_gib_day": 300,
				"get_per_1000":        5,
				"put_per_1000":        10,
				"min_billable_bytes":  0,
				"latency_ms":          10,
			},
			"B": map[string]any{
				"media":               "hdd",
				"ec_k":                4,
				"ec_m":                2,
				"storage_per_gib_day": 200,
				"get_per_1000":        10,
				"put_per_1000":        10,
				"min_billable_bytes":  0,
				"latency_ms":          20,
			},
			"C": map[string]any{
				"media":               "hdd",
				"ec_k":                4,
				"ec_m":                2,
				"storage_per_gib_day": 100,
				"get_per_1000":        20,
				"put_per_1000":        10,
				"min_billable_bytes":  0,
				"latency_ms":          50,
			},
		},
		"transitions": []map[string]any{
			{"from": "A", "to": "B", "kind": "lifecycle", "per_1000": 20},
			{"from": "A", "to": "C", "kind": "lifecycle", "per_1000": 30},
			{"from": "B", "to": "A", "kind": "copy", "per_1000": 10},
			{"from": "B", "to": "C", "kind": "lifecycle", "per_1000": 25},
			{"from": "C", "to": "A", "kind": "copy", "per_1000": 15},
			{"from": "C", "to": "B", "kind": "copy", "per_1000": 12},
		},
		"evaluation": map[string]any{
			"per_job": 0,
		},
	}
	bytes, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("marshal cost model: %v", err)
	}
	cm, err := cost.Parse(bytes)
	if err != nil {
		t.Fatalf("parse cost model: %v", err)
	}
	return cm
}

func closeRel(a, b float64, tol float64) bool {
	diff := math.Abs(a - b)
	if diff <= tol {
		return true
	}
	denom := math.Max(math.Abs(a), math.Abs(b))
	return diff/denom <= tol
}

func checkFloat(t *testing.T, name string, got, want float64) {
	t.Helper()
	if !closeRel(got, want, 1e-9) {
		t.Errorf("%s: got %.12g, want %.12g (diff=%.12g)", name, got, want, math.Abs(got-want))
	}
}

// TestU_REC_01 verifies hand-computed replay with demotion at idle_days and promotion the day after an access.
func TestU_REC_01(t *testing.T) {
	cm := buildTestCostModel(t)
	tiers := []string{"A", "B", "C"}
	size := int64(1048576) // 1 MiB

	ds := &aggregate.Dataset{
		Objects: []*aggregate.Object{
			{
				ID:        "obj1",
				Index:     0,
				Class:     "test",
				CreateDay: 0,
				EndDay:    12,
				Size:      size,
				Accesses: []aggregate.DayCount{
					{Day: 0, Count: 1},
					{Day: 6, Count: 2},
				},
			},
		},
		Config: aggregate.Config{StartDay: 0, NDays: 12},
		TraceMeta: trace.Meta{
			NDays: 12,
		},
	}

	cfg := recency.Config{
		IdleDays:           []int64{3, 5},
		MinObjectSizeBytes: 0,
	}

	w := config.Windows{
		Start:      0,
		TrainStart: 0,
		Split:      6,
		End:        12,
	}

	res, err := recency.Run(ds, cm, tiers, 0, cfg, w)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	// Transitions
	wantTrainTrans := map[string]int64{"A->B": 1, "B->C": 1}
	if !reflect.DeepEqual(res.Train.Transitions, wantTrainTrans) {
		t.Errorf("train transitions: got %v, want %v", res.Train.Transitions, wantTrainTrans)
	}
	wantTestTrans := map[string]int64{"C->A": 1, "A->B": 1, "B->C": 1}
	if !reflect.DeepEqual(res.Test.Transitions, wantTestTrans) {
		t.Errorf("test transitions: got %v, want %v", res.Test.Transitions, wantTestTrans)
	}
	wantTotalTrans := map[string]int64{"A->B": 2, "B->C": 2, "C->A": 1}
	if !reflect.DeepEqual(res.Transitions, wantTotalTrans) {
		t.Errorf("total transitions: got %v, want %v", res.Transitions, wantTotalTrans)
	}

	// Costs:
	// train storage = 3*S(A) + 2*S(B) + 1*S(C)
	wantTrainStorage := 3*cm.StorageCost(size, "A") + 2*cm.StorageCost(size, "B") + 1*cm.StorageCost(size, "C")
	checkFloat(t, "train storage", res.Train.Storage, wantTrainStorage)

	// test storage = 1*S(C) + 2*S(A) + 2*S(B) + 1*S(C)
	// (Day 6: C; Days 7-8: A; Days 9-10: B; Day 11: C per §2.2)
	wantTestStorage := 1*cm.StorageCost(size, "C") + 2*cm.StorageCost(size, "A") + 2*cm.StorageCost(size, "B") + 1*cm.StorageCost(size, "C")
	checkFloat(t, "test storage", res.Test.Storage, wantTestStorage)

	// train access = AC(A, 1)
	wantTrainAccess := cm.AccessCost(size, "A", 1)
	checkFloat(t, "train access", res.Train.Access, wantTrainAccess)

	// test access = AC(C, 2)
	wantTestAccess := cm.AccessCost(size, "C", 2)
	checkFloat(t, "test access", res.Test.Access, wantTestAccess)

	// move costs
	wantTrainMove := cm.MoveCost(size, "A", "B") + cm.MoveCost(size, "B", "C")
	checkFloat(t, "train move", res.Train.Move, wantTrainMove)

	wantTestMove := cm.MoveCost(size, "C", "A") + cm.MoveCost(size, "A", "B") + cm.MoveCost(size, "B", "C")
	checkFloat(t, "test move", res.Test.Move, wantTestMove)

	checkFloat(t, "train total", res.Train.Total, wantTrainStorage+wantTrainAccess+wantTrainMove)
	checkFloat(t, "test total", res.Test.Total, wantTestStorage+wantTestAccess+wantTestMove)

	// cold_access_ratio
	if len(res.Train.ColdAccessRatio) != 2 || res.Train.ColdAccessRatio[0] != 0 || res.Train.ColdAccessRatio[1] != 0 {
		t.Errorf("train cold_access_ratio: got %v, want [0, 0]", res.Train.ColdAccessRatio)
	}
	if len(res.Test.ColdAccessRatio) != 2 || res.Test.ColdAccessRatio[0] != 1 || res.Test.ColdAccessRatio[1] != 1 {
		t.Errorf("test cold_access_ratio: got %v, want [1, 1]", res.Test.ColdAccessRatio)
	}

	// final_tier_fraction
	wantFinalFrac := []float64{0, 0, 1}
	if !reflect.DeepEqual(res.FinalTierFraction, wantFinalFrac) {
		t.Errorf("final_tier_fraction: got %v, want %v", res.FinalTierFraction, wantFinalFrac)
	}
}

// TestU_REC_02 verifies objects below min_object_size_bytes never move.
func TestU_REC_02(t *testing.T) {
	cm := buildTestCostModel(t)
	tiers := []string{"A", "B", "C"}
	size := int64(1048576) // 1 MiB

	makeDs := func(s int64) *aggregate.Dataset {
		return &aggregate.Dataset{
			Objects: []*aggregate.Object{
				{
					ID:        "obj1",
					Index:     0,
					Class:     "test",
					CreateDay: 0,
					EndDay:    12,
					Size:      s,
					Accesses: []aggregate.DayCount{
						{Day: 0, Count: 1},
						{Day: 6, Count: 2},
					},
				},
			},
			Config: aggregate.Config{StartDay: 0, NDays: 12},
			TraceMeta: trace.Meta{
				NDays: 12,
			},
		}
	}

	w := config.Windows{
		Start:      0,
		TrainStart: 0,
		Split:      6,
		End:        12,
	}

	// Case 1: min_object_size_bytes = size + 1 -> never moves
	cfg1 := recency.Config{
		IdleDays:           []int64{3, 5},
		MinObjectSizeBytes: size + 1,
	}
	res1, err := recency.Run(makeDs(size), cm, tiers, 0, cfg1, w)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if len(res1.Transitions) != 0 {
		t.Errorf("expected 0 total transitions, got %v", res1.Transitions)
	}
	if len(res1.Train.Transitions) != 0 {
		t.Errorf("expected 0 train transitions, got %v", res1.Train.Transitions)
	}
	if len(res1.Test.Transitions) != 0 {
		t.Errorf("expected 0 test transitions, got %v", res1.Test.Transitions)
	}
	wantFinal1 := []float64{1, 0, 0}
	if !reflect.DeepEqual(res1.FinalTierFraction, wantFinal1) {
		t.Errorf("final_tier_fraction: got %v, want %v", res1.FinalTierFraction, wantFinal1)
	}
	// All storage and access in A
	checkFloat(t, "case 1 train storage", res1.Train.Storage, 6*cm.StorageCost(size, "A"))
	checkFloat(t, "case 1 test storage", res1.Test.Storage, 6*cm.StorageCost(size, "A"))
	checkFloat(t, "case 1 train access", res1.Train.Access, cm.AccessCost(size, "A", 1))
	checkFloat(t, "case 1 test access", res1.Test.Access, cm.AccessCost(size, "A", 2))

	// Case 2: min_object_size_bytes == size -> moves identically to U-REC-01
	cfg2 := recency.Config{
		IdleDays:           []int64{3, 5},
		MinObjectSizeBytes: size,
	}
	res2, err := recency.Run(makeDs(size), cm, tiers, 0, cfg2, w)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	wantTotalTrans := map[string]int64{"A->B": 2, "B->C": 2, "C->A": 1}
	if !reflect.DeepEqual(res2.Transitions, wantTotalTrans) {
		t.Errorf("case 2 total transitions: got %v, want %v", res2.Transitions, wantTotalTrans)
	}
	wantFinal2 := []float64{0, 0, 1}
	if !reflect.DeepEqual(res2.FinalTierFraction, wantFinal2) {
		t.Errorf("case 2 final_tier_fraction: got %v, want %v", res2.FinalTierFraction, wantFinal2)
	}
}

// TestU_REC_03 verifies config validation of idle_days and min_object_size_bytes per PLAN_v1 §2.1.
func TestU_REC_03(t *testing.T) {
	// 3 tiers requires 2 idle_days
	nTiers := 3

	validCfg := recency.Config{
		IdleDays:           []int64{30, 90},
		MinObjectSizeBytes: 131072,
	}
	if err := validCfg.Validate(nTiers); err != nil {
		t.Errorf("expected valid for [30, 90] with 3 tiers, got error: %v", err)
	}

	valid2Tiers := recency.Config{
		IdleDays:           []int64{2},
		MinObjectSizeBytes: 0,
	}
	if err := valid2Tiers.Validate(2); err != nil {
		t.Errorf("expected valid for [2] with 2 tiers, got error: %v", err)
	}

	invalids := []struct {
		name string
		cfg  recency.Config
		n    int
	}{
		{"wrong_length_short", recency.Config{IdleDays: []int64{30}, MinObjectSizeBytes: 0}, 3},
		{"wrong_length_long", recency.Config{IdleDays: []int64{30, 60, 90}, MinObjectSizeBytes: 0}, 3},
		{"not_strictly_increasing_equal", recency.Config{IdleDays: []int64{30, 30}, MinObjectSizeBytes: 0}, 3},
		{"not_strictly_increasing_decreasing", recency.Config{IdleDays: []int64{90, 30}, MinObjectSizeBytes: 0}, 3},
		{"element_1", recency.Config{IdleDays: []int64{1, 90}, MinObjectSizeBytes: 0}, 3},
		{"element_0", recency.Config{IdleDays: []int64{0, 90}, MinObjectSizeBytes: 0}, 3},
		{"element_negative", recency.Config{IdleDays: []int64{-5, 90}, MinObjectSizeBytes: 0}, 3},
		{"element_36501", recency.Config{IdleDays: []int64{30, 36501}, MinObjectSizeBytes: 0}, 3},
		{"min_size_negative", recency.Config{IdleDays: []int64{30, 90}, MinObjectSizeBytes: -1}, 3},
	}

	for _, tc := range invalids {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(tc.n); err == nil {
				t.Errorf("expected error for case %s, got nil", tc.name)
			}
		})
	}
}
