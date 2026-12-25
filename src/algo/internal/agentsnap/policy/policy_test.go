// SPDX-License-Identifier: LGPL-2.1-or-later

package policy

import (
	"errors"
	"math"
	"testing"

	tp "github.com/strycks/rgw-tiering-transition/protocol"
)

func defaultTestPolicy() Policy {
	return Policy{
		EWMAAlpha: 0.5,
		Tiers: []Tier{
			{StorageClass: "STANDARD", AlsoMatches: []string{"HOT"}, MinScore: 1.0},
			{StorageClass: "COLD", AlsoMatches: []string{"WARM"}, MinScore: 0.25},
			{StorageClass: "GLACIER", AlsoMatches: nil, MinScore: 0.0},
		},
		MinObjectSizeBytes: 1024,
		DeferDays:          1,
		MaxEvalHorizonDays: 3650,
	}
}

// U-PO-01: 7 golden rows from §10.4
func TestU_PO_01(t *testing.T) {
	p := Policy{
		EWMAAlpha: 0.5,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 1.0},
			{StorageClass: "T2", MinScore: 0.25},
			{StorageClass: "T3", MinScore: 0.1},
			{StorageClass: "T4", MinScore: 0.0},
		},
		DeferDays:          1,
		MaxEvalHorizonDays: 3650,
	}
	today := int64(100)

	cases := []struct {
		score   float64
		tierIdx int
		want    int64
		desc    string
	}{
		{2.75, 0, 102, "S=2.75, theta=1.0"},
		{2.75, 2, 105, "S=2.75, theta=0.1"},
		{1.0, 1, 103, "S=1.0, theta=0.25 boundary"},
		{2.0, 0, 102, "S=2.0, theta=1.0 boundary"},
		{0.5, 1, 102, "S=0.5, theta=0.25"},
		{5.0, 3, -1, "S=5.0, theta=0 last tier"},
		{0.1, 1, 101, "S=0.1, theta=0.25 (S < theta)"},
	}

	for _, tc := range cases {
		got, err := p.NextEvalDay(tc.score, tc.tierIdx, today)
		if err != nil {
			t.Errorf("%s: unexpected error: %v", tc.desc, err)
		}
		if got != tc.want {
			t.Errorf("%s: NextEvalDay = %d; want %d", tc.desc, got, tc.want)
		}
	}
}

// U-PO-02: Policy validation
func TestU_PO_02(t *testing.T) {
	valid := defaultTestPolicy()
	if err := valid.Validate(); err != nil {
		t.Fatalf("defaultTestPolicy failed validation: %v", err)
	}

	// alpha 0
	p := valid
	p.EWMAAlpha = 0
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for alpha = 0")
	}

	// alpha 1
	p = valid
	p.EWMAAlpha = 1
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for alpha = 1")
	}

	// alpha NaN
	p = valid
	p.EWMAAlpha = math.NaN()
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for alpha = NaN")
	}

	// min_score not decreasing
	p = valid
	p.Tiers = []Tier{
		{StorageClass: "STANDARD", MinScore: 1.0},
		{StorageClass: "COLD", MinScore: 1.5}, // higher than previous
		{StorageClass: "GLACIER", MinScore: 0},
	}
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for non-decreasing min_score")
	}

	// last tier != 0
	p = valid
	p.Tiers = []Tier{
		{StorageClass: "STANDARD", MinScore: 1.0},
		{StorageClass: "COLD", MinScore: 0.5},
	}
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for last tier min_score != 0")
	}

	// class duplicate across also_matches
	p = valid
	p.Tiers = []Tier{
		{StorageClass: "STANDARD", AlsoMatches: []string{"COLD"}, MinScore: 1.0},
		{StorageClass: "COLD", MinScore: 0},
	}
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for duplicate class across also_matches")
	}

	// 9 tiers
	p = valid
	p.Tiers = make([]Tier, 9)
	for i := 0; i < 8; i++ {
		p.Tiers[i] = Tier{StorageClass: string(rune('A' + i)), MinScore: float64(10 - i)}
	}
	p.Tiers[8] = Tier{StorageClass: "Z", MinScore: 0}
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for 9 tiers (max 8)")
	}

	// defer_days 0
	p = valid
	p.DeferDays = 0
	if err := p.Validate(); err == nil {
		t.Errorf("expected error for defer_days = 0")
	}
}

// U-PO-03: TierOf
func TestU_PO_03(t *testing.T) {
	p := defaultTestPolicy()

	if p.TierOf("STANDARD") != 0 {
		t.Errorf("TierOf(STANDARD) = %d; want 0", p.TierOf("STANDARD"))
	}
	if p.TierOf("HOT") != 0 {
		t.Errorf("TierOf(HOT) = %d; want 0 (also_matches)", p.TierOf("HOT"))
	}
	if p.TierOf("COLD") != 1 {
		t.Errorf("TierOf(COLD) = %d; want 1", p.TierOf("COLD"))
	}
	if p.TierOf("WARM") != 1 {
		t.Errorf("TierOf(WARM) = %d; want 1", p.TierOf("WARM"))
	}
	if p.TierOf("GLACIER") != 2 {
		t.Errorf("TierOf(GLACIER) = %d; want 2", p.TierOf("GLACIER"))
	}
	if p.TierOf("UNKNOWN_CLASS") != -1 {
		t.Errorf("TierOf(UNKNOWN_CLASS) = %d; want -1", p.TierOf("UNKNOWN_CLASS"))
	}
	if p.TierOf("") != 0 {
		t.Errorf("TierOf(\"\") = %d; want 0 (canonical STANDARD)", p.TierOf(""))
	}
}

// U-PO-04: Decision matrix
func TestU_PO_04(t *testing.T) {
	p := defaultTestPolicy() // STANDARD (1.0), COLD (0.25), GLACIER (0)
	today := int64(100)

	// 1. cur == -1 (unknown storage class) -> Recalc, defer_days, unknown_storage_class
	respUnknown := tp.Response{
		StorageClass:  "WEIRD",
		SnapshotFlags: tp.SnapshotIDTagReal | tp.SnapshotIsCurrent,
		Size:          5000,
	}
	d, err := p.Decide(0.1, respUnknown, "my-key", today)
	if err != nil || d.Action != ActionRecalc || d.BlockedReason != "unknown_storage_class" || d.NextEvalDay != today+p.DeferDays {
		t.Errorf("case cur == -1: %+v, err: %v", d, err)
	}

	// 2. !need (already in desired tier: score 1.5, currently STANDARD -> want STANDARD)
	respStd := tp.Response{
		StorageClass:  "STANDARD",
		SnapshotFlags: tp.SnapshotIDTagReal | tp.SnapshotIsCurrent,
		Size:          5000,
	}
	d, err = p.Decide(1.5, respStd, "my-key", today)
	if err != nil || d.Action != ActionRecalc || d.BlockedReason != "" || d.NextEvalDay != 101 { // NextEvalDay(1.5, STANDARD)
		t.Errorf("case !need: %+v, err: %v", d, err)
	}

	// 3. need && too_small (score 0.5 -> want COLD, cur STANDARD, size < 1024)
	respSmall := tp.Response{
		StorageClass:  "STANDARD",
		SnapshotFlags: tp.SnapshotIDTagReal | tp.SnapshotIsCurrent,
		Size:          500, // < 1024
	}
	d, err = p.Decide(0.5, respSmall, "my-key", today)
	if err != nil || d.Action != ActionRecalc || d.BlockedReason != "too_small" || d.NextEvalDay != today+p.DeferDays {
		t.Errorf("case too_small: %+v, err: %v", d, err)
	}

	// 4. need && no_id_tag (has SnapshotIDTagReal flag missing)
	respNoTag := tp.Response{
		StorageClass:  "STANDARD",
		SnapshotFlags: tp.SnapshotIsCurrent, // no SnapshotIDTagReal
		Size:          5000,
	}
	d, err = p.Decide(0.5, respNoTag, "my-key", today)
	if err != nil || d.Action != ActionRecalc || d.BlockedReason != "no_id_tag" || d.NextEvalDay != today+p.DeferDays {
		t.Errorf("case no_id_tag: %+v, err: %v", d, err)
	}

	// 5. need && null_noncurrent (unversioned key without 0xFF, SnapshotIsCurrent missing)
	respNullNonCurrent := tp.Response{
		StorageClass:  "STANDARD",
		SnapshotFlags: tp.SnapshotIDTagReal, // missing SnapshotIsCurrent
		Size:          5000,
	}
	d, err = p.Decide(0.5, respNullNonCurrent, "unversioned-key", today)
	if err != nil || d.Action != ActionRecalc || d.BlockedReason != "null_noncurrent" || d.NextEvalDay != today+p.DeferDays {
		t.Errorf("case null_noncurrent: %+v, err: %v", d, err)
	}

	// 6. versioned noncurrent (key contains 0xFF, SnapshotIsCurrent missing) -> NOT blocked!
	d, err = p.Decide(0.5, respNullNonCurrent, "versioned\xffv123", today)
	if err != nil || d.Action != ActionTransition || d.Target != "COLD" {
		t.Errorf("case versioned noncurrent should NOT block: %+v, err: %v", d, err)
	}

	// 7. need && !block -> Transition to desired target class
	respOk := tp.Response{
		StorageClass:  "STANDARD",
		SnapshotFlags: tp.SnapshotIDTagReal | tp.SnapshotIsCurrent,
		Size:          5000,
	}
	d, err = p.Decide(0.5, respOk, "my-key", today)
	if err != nil || d.Action != ActionTransition || d.Target != "COLD" {
		t.Errorf("case transition OK: %+v, err: %v", d, err)
	}
}

// U-PO-05: NextEvalDay edge cases and binary search validation
func TestU_PO_05(t *testing.T) {
	// 7 golden rows from U-PO-01
	pGolden := Policy{
		EWMAAlpha: 0.5,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 1.0},
			{StorageClass: "T2", MinScore: 0.25},
			{StorageClass: "T3", MinScore: 0.1},
			{StorageClass: "T4", MinScore: 0.0},
		},
		DeferDays:          1,
		MaxEvalHorizonDays: 3650,
	}
	today := int64(100)
	goldenCases := []struct {
		score   float64
		tierIdx int
		want    int64
	}{
		{2.75, 0, 102},
		{2.75, 2, 105},
		{1.0, 1, 103},
		{2.0, 0, 102},
		{0.5, 1, 102},
		{5.0, 3, -1},
		{0.1, 1, 101},
	}
	for _, tc := range goldenCases {
		got, err := pGolden.NextEvalDay(tc.score, tc.tierIdx, today)
		if err != nil {
			t.Fatalf("golden unexpected error: %v", err)
		}
		if got != tc.want {
			t.Fatalf("golden NextEvalDay = %d; want %d", got, tc.want)
		}
	}

	// α=1e-20
	p1 := Policy{
		EWMAAlpha: 1e-20,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 1.0},
			{StorageClass: "T2", MinScore: 0.0},
		},
		MaxEvalHorizonDays: 3650,
	}
	// α=0.999999
	p2 := Policy{
		EWMAAlpha: 0.999999,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 1.0},
			{StorageClass: "T2", MinScore: 0.0},
		},
		MaxEvalHorizonDays: 3650,
	}
	// S=1e18, θ=1e-300, α=0.5
	p3 := Policy{
		EWMAAlpha: 0.5,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 1e-300},
			{StorageClass: "T2", MinScore: 0.0},
		},
		MaxEvalHorizonDays: 3650,
	}
	// S=1, θ=0.25, α=0.5, H=2 (boundary: pred(2) false → today+2)
	p4 := Policy{
		EWMAAlpha: 0.5,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 0.25},
			{StorageClass: "T2", MinScore: 0.0},
		},
		MaxEvalHorizonDays: 2,
	}
	// H=1
	p5 := Policy{
		EWMAAlpha: 0.5,
		Tiers: []Tier{
			{StorageClass: "T1", MinScore: 0.25},
			{StorageClass: "T2", MinScore: 0.0},
		},
		MaxEvalHorizonDays: 1,
	}

	testCases := []struct {
		p       Policy
		s       float64
		tierIdx int
		desc    string
	}{
		{p1, 2.0, 0, "alpha=1e-20"},
		{p2, 2.0, 0, "alpha=0.999999"},
		{p3, 1e18, 0, "S=1e18, theta=1e-300"},
		{p4, 1.0, 0, "S=1, theta=0.25, H=2 boundary"},
		{p5, 1.0, 0, "H=1"},
	}

	for _, tc := range testCases {
		res, err := tc.p.NextEvalDay(tc.s, tc.tierIdx, today)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.desc, err)
		}
		H := tc.p.MaxEvalHorizonDays
		theta := tc.p.Tiers[tc.tierIdx].MinScore
		q := 1.0 - tc.p.EWMAAlpha
		pred := func(k int64) bool {
			return tc.s*math.Pow(q, float64(k)) < theta
		}

		k := res - today
		if !pred(H) {
			if res != today+H {
				t.Fatalf("%s: expected today+H (%d), got %d", tc.desc, today+H, res)
			}
		} else {
			if !pred(k) || (k > 1 && pred(k-1)) {
				t.Fatalf("%s: invariant failed for k=%d: pred(k)=%v pred(k-1)=%v", tc.desc, k, pred(k), pred(k-1))
			}
		}
	}
}

// U-PO-06: AddDays and error cases
func TestU_PO_06(t *testing.T) {
	today := int64(math.MaxInt64 - 1)
	if _, err := AddDays(today, 1); err != nil {
		t.Fatalf("today+1 should fit: %v", err)
	}
	if _, err := AddDays(today, 2); !errors.Is(err, ErrOverflow) {
		t.Fatalf("today+2 should overflow: %v", err)
	}

	p := defaultTestPolicy()
	// NextEvalDay with today = MaxInt64 - 1
	if _, err := p.NextEvalDay(2.0, 0, today); !errors.Is(err, ErrOverflow) {
		t.Fatalf("NextEvalDay should overflow: %v", err)
	}

	// Decide with defer_days overflow
	pOverflow := p
	pOverflow.DeferDays = 2
	resp := tp.Response{StorageClass: "UNKNOWN"}
	if _, err := pOverflow.Decide(0.5, resp, "key", today); !errors.Is(err, ErrOverflow) {
		t.Fatalf("Decide cur==-1 should overflow: %v", err)
	}

	// S NaN, -1, +Inf -> ErrScoreInvalid
	invalidScores := []float64{math.NaN(), -1.0, math.Inf(1), math.Inf(-1)}
	for _, s := range invalidScores {
		if _, err := p.NextEvalDay(s, 0, 100); !errors.Is(err, ErrScoreInvalid) {
			t.Fatalf("score %v should return ErrScoreInvalid, got %v", s, err)
		}
	}
}
