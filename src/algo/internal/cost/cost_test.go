// SPDX-License-Identifier: LGPL-2.1-or-later

// Package cost tests storage and transition cost evaluation, validation, and invariants.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §8, §14.2
// Key Invariant: A4: Cost is evaluated strictly through package cost without hardcoded price constants.
// Boundary: Unit tests for cost model schema parsing, validation rules, formulas, and payback periods.

package cost_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap/policy"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

func findAlgoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("failed to find algo root")
		}
		dir = parent
	}
}

// TestU_COST_01 verifies fail-closed validation on invalid cost models.
func TestU_COST_01(t *testing.T) {
	root := findAlgoRoot(t)
	validData, err := os.ReadFile(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("read valid cost: %v", err)
	}

	mutate := func(fn func(m map[string]any)) []byte {
		var m map[string]any
		if err := json.Unmarshal(validData, &m); err != nil {
			t.Fatal(err)
		}
		fn(m)
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	cases := []struct {
		name string
		data []byte
	}{
		{
			name: "missing_schema",
			data: mutate(func(m map[string]any) { m["schema"] = "invalid/v1" }),
		},
		{
			name: "missing_example",
			data: mutate(func(m map[string]any) { delete(m, "example") }),
		},
		{
			name: "unknown_key_min_storage_days",
			data: mutate(func(m map[string]any) { m["min_storage_days"] = 30 }),
		},
		{
			name: "missing_tier",
			data: mutate(func(m map[string]any) {
				tiers := m["tiers"].(map[string]any)
				delete(tiers, "GLACIER")
			}),
		},
		{
			name: "missing_transition_pair",
			data: mutate(func(m map[string]any) {
				tr := m["transitions"].([]any)
				m["transitions"] = tr[:len(tr)-1] // remove one pair
			}),
		},
		{
			name: "duplicate_transition_pair",
			data: mutate(func(m map[string]any) {
				tr := m["transitions"].([]any)
				m["transitions"] = append(tr, tr[0]) // duplicate first pair
			}),
		},
		{
			name: "negative_price",
			data: mutate(func(m map[string]any) {
				tiers := m["tiers"].(map[string]any)
				std := tiers["STANDARD"].(map[string]any)
				std["storage_per_gib_day"] = -1
			}),
		},
		{
			name: "float_price",
			data: []byte(strings.Replace(string(validData), `"storage_per_gib_day": 77`, `"storage_per_gib_day": 77.5`, 1)),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := cost.Parse(tc.data)
			if err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
		})
	}
}

// TestU_COST_02 verifies dayCost and moveCost with min_billable_bytes.
func TestU_COST_02(t *testing.T) {
	root := findAlgoRoot(t)
	m, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	// For COLD: min_billable_bytes = 131072 (128 KiB).
	// An object with size 64 KiB (65536 bytes) must be billed as 131072 bytes.
	size64KiB := int64(64 * 1024)
	expectedB := 131072.0 / cost.GiBBytes
	expectedStorageCOLD := expectedB * 42.0
	actualStorageCOLD := m.StorageCost(size64KiB, "COLD")
	if math.Abs(actualStorageCOLD-expectedStorageCOLD) > 1e-9 {
		t.Errorf("COLD storage cost for 64 KiB = %.9f; want %.9f", actualStorageCOLD, expectedStorageCOLD)
	}

	// For STANDARD: min_billable_bytes = 0.
	// 64 KiB billed as 65536 bytes.
	expectedStorageSTD := (65536.0 / cost.GiBBytes) * 77.0
	actualStorageSTD := m.StorageCost(size64KiB, "STANDARD")
	if math.Abs(actualStorageSTD-expectedStorageSTD) > 1e-9 {
		t.Errorf("STANDARD storage cost for 64 KiB = %.9f; want %.9f", actualStorageSTD, expectedStorageSTD)
	}

	// Move cost STANDARD -> COLD for 1 GiB:
	// fixed = 1000/1000 = 1.0 cu
	// I/O = 1.0 * (read_ssd 100 + write_hdd 1500) = 1600 cu
	// total = 1601 cu
	oneGiB := int64(1024 * 1024 * 1024)
	actualMove := m.MoveCost(oneGiB, "STANDARD", "COLD")
	if math.Abs(actualMove-1601.0) > 1e-9 {
		t.Errorf("moveCost 1 GiB STANDARD->COLD = %.9f; want 1601.0", actualMove)
	}
}

// TestU_COST_03 verifies the transition and payback table from §8.4.
func TestU_COST_03(t *testing.T) {
	root := findAlgoRoot(t)
	m, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	table := m.PaybackTable()

	// Map lookup: (sizeLabel, from, to) -> PaybackRow
	lookup := make(map[string]cost.PaybackRow)
	for _, row := range table {
		key := row.SizeLabel + ":" + row.FromTier + "->" + row.ToTier
		lookup[key] = row
	}

	// 1. 64 KiB STANDARD->COLD: negative savings and payback = +Inf
	r64 := lookup["64 KiB:STANDARD->COLD"]
	if r64.DailySaving >= 0 {
		t.Errorf("64 KiB STANDARD->COLD daily saving = %.6f; want negative", r64.DailySaving)
	}
	if !math.IsInf(r64.PaybackDays, 1) {
		t.Errorf("64 KiB STANDARD->COLD payback = %.6f; want +Inf", r64.PaybackDays)
	}

	// 2. 1 GiB STANDARD->COLD: moveCost = 1601 cu, saving = 35 cu/day, payback = 1601/35 ≈ 45.742857 day
	r1G := lookup["1 GiB:STANDARD->COLD"]
	if math.Abs(r1G.MoveCost-1601.0) > 1e-6 {
		t.Errorf("1 GiB STANDARD->COLD moveCost = %.6f; want 1601.0", r1G.MoveCost)
	}
	if math.Abs(r1G.DailySaving-35.0) > 1e-6 {
		t.Errorf("1 GiB STANDARD->COLD daily saving = %.6f; want 35.0", r1G.DailySaving)
	}
	expectedPayback := 1601.0 / 35.0
	if math.Abs(r1G.PaybackDays-expectedPayback) > 1e-6 {
		t.Errorf("1 GiB STANDARD->COLD payback = %.6f; want %.6f", r1G.PaybackDays, expectedPayback)
	}

	// 3. For each downward pair, payback does not increase as size increases in [1 MiB, 16 GiB]
	rangeSizes := []string{"1 MiB", "16 MiB", "128 MiB", "1 GiB", "16 GiB"}
	pairs := []string{"STANDARD->COLD", "STANDARD->GLACIER", "COLD->GLACIER"}
	for _, p := range pairs {
		var prevPayback float64 = math.Inf(1)
		for _, sz := range rangeSizes {
			row := lookup[sz+":"+p]
			if row.PaybackDays > prevPayback+1e-9 {
				t.Errorf("pair %s payback increased from %.6f to %.6f at size %s", p, prevPayback, row.PaybackDays, sz)
			}
			prevPayback = row.PaybackDays
		}
	}
}

// TestU_COST_04 verifies cost.aws-us-east-1.json and cost.note-example.json properties.
func TestU_COST_04(t *testing.T) {
	root := findAlgoRoot(t)

	// 1. aws-us-east-1.json validation
	awsModel, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load aws cost: %v", err)
	}

	// Copy pairs: per_1000 = get_per_1000[from] + put_per_1000[to]
	for _, tr := range awsModel.Transitions {
		if tr.Kind == "copy" {
			expectedPer1000 := awsModel.Tiers[tr.From].GetPer1000 + awsModel.Tiers[tr.To].PutPer1000
			if tr.Per1000 != expectedPer1000 {
				t.Errorf("copy pair %s->%s per_1000 = %d; want %d", tr.From, tr.To, tr.Per1000, expectedPer1000)
			}
		}
	}

	// Check read_per_gib and write_per_gib
	if awsModel.ReadPerGiB("STANDARD") != 100.0 || awsModel.ReadPerGiB("COLD") != 1000.0 || awsModel.ReadPerGiB("GLACIER") != 3000.0 {
		t.Errorf("read_per_gib mismatch: std=%.1f, cold=%.1f, glacier=%.1f",
			awsModel.ReadPerGiB("STANDARD"), awsModel.ReadPerGiB("COLD"), awsModel.ReadPerGiB("GLACIER"))
	}
	if awsModel.WritePerGiB("STANDARD") != 150.0 || awsModel.WritePerGiB("COLD") != 1500.0 || awsModel.WritePerGiB("GLACIER") != 4125.0 {
		t.Errorf("write_per_gib mismatch: std=%.1f, cold=%.1f, glacier=%.1f",
			awsModel.WritePerGiB("STANDARD"), awsModel.WritePerGiB("COLD"), awsModel.WritePerGiB("GLACIER"))
	}

	// 1 GiB moveCost checks
	oneGiB := int64(1024 * 1024 * 1024)
	expectedMoves := map[string]float64{
		"STANDARD->COLD":    1601.0,
		"STANDARD->GLACIER": 4227.0,
		"COLD->GLACIER":     5127.0,
		"GLACIER->STANDARD": 3151.5,
	}
	for pairStr, want := range expectedMoves {
		parts := strings.Split(pairStr, "->")
		got := awsModel.MoveCost(oneGiB, parts[0], parts[1])
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("moveCost 1 GiB %s = %.9f; want %.9f", pairStr, got, want)
		}
	}

	// 2. note-example.json validation
	noteModel, err := cost.Load(filepath.Join(root, "tests", "testdata", "cost.note-example.json"))
	if err != nil {
		t.Fatalf("load note cost: %v", err)
	}
	if len(noteModel.Tiers) != 2 {
		t.Errorf("note model tiers len = %d; want 2", len(noteModel.Tiers))
	}

	// 3. Float price check
	invalidData := []byte(`{"schema":"rgw-tiering-algo/cost/v1","example":true,"unit":"cu","media":{"m":{"io_per_gib":100}},"tiers":{"A":{"media":"m","ec_k":1,"ec_m":0,"storage_per_gib_day":77.5,"get_per_1000":0,"put_per_1000":0,"min_billable_bytes":0,"latency_ms":10}},"transitions":[]}`)
	if _, err := cost.Parse(invalidData); err == nil {
		t.Fatal("expected error on float price 77.5, got nil")
	}
}

// TestU_COST_05 verifies fail-closed validation on missing required fields, nulls, out-of-range prices, and trailing data.
// Spec: FIX_v1 §5.1, §11.2.
func TestU_COST_05(t *testing.T) {
	root := findAlgoRoot(t)
	validData, err := os.ReadFile(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("read valid cost: %v", err)
	}

	mutate := func(fn func(m map[string]any)) []byte {
		var m map[string]any
		if err := json.Unmarshal(validData, &m); err != nil {
			t.Fatal(err)
		}
		fn(m)
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	// 1. Remove each required root field
	rootRequired := []string{"schema", "example", "source", "unit", "media", "tiers", "transitions", "evaluation"}
	for _, field := range rootRequired {
		t.Run("missing_root_"+field, func(t *testing.T) {
			data := mutate(func(m map[string]any) { delete(m, field) })
			_, err := cost.Parse(data)
			if err == nil {
				t.Fatalf("expected error when root field %s is missing, got nil", field)
			}
			if !strings.Contains(err.Error(), field) {
				t.Errorf("error %q should mention field %q", err.Error(), field)
			}
		})
		t.Run("null_root_"+field, func(t *testing.T) {
			data := mutate(func(m map[string]any) { m[field] = nil })
			_, err := cost.Parse(data)
			if err == nil {
				t.Fatalf("expected error when root field %s is null, got nil", field)
			}
			if !strings.Contains(err.Error(), field) {
				t.Errorf("error %q should mention field %q", err.Error(), field)
			}
		})
	}

	// 2. Remove / null tier fields
	tierRequired := []string{"media", "ec_k", "ec_m", "storage_per_gib_day", "get_per_1000", "put_per_1000", "min_billable_bytes", "latency_ms"}
	for _, field := range tierRequired {
		t.Run("missing_tier_"+field, func(t *testing.T) {
			data := mutate(func(m map[string]any) {
				tiers := m["tiers"].(map[string]any)
				cold := tiers["COLD"].(map[string]any)
				delete(cold, field)
			})
			_, err := cost.Parse(data)
			if err == nil {
				t.Fatalf("expected error when tiers.COLD.%s is missing, got nil", field)
			}
			if !strings.Contains(err.Error(), field) {
				t.Errorf("error %q should mention field %q", err.Error(), field)
			}
		})
		t.Run("null_tier_"+field, func(t *testing.T) {
			data := mutate(func(m map[string]any) {
				tiers := m["tiers"].(map[string]any)
				cold := tiers["COLD"].(map[string]any)
				cold[field] = nil
			})
			_, err := cost.Parse(data)
			if err == nil {
				t.Fatalf("expected error when tiers.COLD.%s is null, got nil", field)
			}
			if !strings.Contains(err.Error(), field) {
				t.Errorf("error %q should mention field %q", err.Error(), field)
			}
		})
	}

	// 3. Price out of bounds > 9007199254740992
	t.Run("price_out_of_bounds", func(t *testing.T) {
		data := mutate(func(m map[string]any) {
			tiers := m["tiers"].(map[string]any)
			std := tiers["STANDARD"].(map[string]any)
			std["storage_per_gib_day"] = json.Number("9007199254740993")
		})
		_, err := cost.Parse(data)
		if err == nil {
			t.Fatal("expected error for price 9007199254740993, got nil")
		}
		if !strings.Contains(err.Error(), "storage_per_gib_day") {
			t.Errorf("error %q should mention storage_per_gib_day", err.Error())
		}
	})

	// 4. Trailing data
	t.Run("trailing_data", func(t *testing.T) {
		trailing := append(validData, []byte(` {}`)...)
		_, err := cost.Parse(trailing)
		if err == nil {
			t.Fatal("expected error on trailing data, got nil")
		}
		if !strings.Contains(err.Error(), "trailing data") {
			t.Errorf("error %q should mention 'trailing data'", err.Error())
		}
	})
}

// TestU_COST_06 verifies ValidateAgainstPolicy cross-checking tiers.
// Spec: FIX_v1 §5.1, §11.2.
func TestU_COST_06(t *testing.T) {
	root := findAlgoRoot(t)
	m, err := cost.Load(filepath.Join(root, "examples", "cost.aws-us-east-1.json"))
	if err != nil {
		t.Fatalf("load cost: %v", err)
	}

	polData, err := os.ReadFile(filepath.Join(root, "examples", "base_policy.json"))
	if err != nil {
		t.Fatalf("load policy: %v", err)
	}
	var pol policy.Policy
	if err := json.Unmarshal(polData, &pol); err != nil {
		t.Fatalf("unmarshal policy: %v", err)
	}

	// 1. Equal sets -> nil
	if err := cost.ValidateAgainstPolicy(m, pol); err != nil {
		t.Fatalf("expected nil on matching tiers, got: %v", err)
	}

	// 2. Cost missing a tier of policy
	mMissing := *m
	mMissing.Tiers = make(map[string]cost.Tier)
	for k, v := range m.Tiers {
		if k != "GLACIER" {
			mMissing.Tiers[k] = v
		}
	}
	if err := cost.ValidateAgainstPolicy(&mMissing, pol); err == nil {
		t.Fatal("expected error when cost is missing GLACIER, got nil")
	} else if !strings.Contains(err.Error(), "GLACIER") {
		t.Errorf("error %q should mention missing tier GLACIER", err.Error())
	}

	// 3. Cost having an extra tier not in policy
	mExtra := *m
	mExtra.Tiers = make(map[string]cost.Tier)
	for k, v := range m.Tiers {
		mExtra.Tiers[k] = v
	}
	mExtra.Tiers["ARCHIVE"] = mExtra.Tiers["COLD"]
	if err := cost.ValidateAgainstPolicy(&mExtra, pol); err == nil {
		t.Fatal("expected error when cost has extra tier ARCHIVE, got nil")
	} else if !strings.Contains(err.Error(), "ARCHIVE") {
		t.Errorf("error %q should mention extra tier ARCHIVE", err.Error())
	}
}
