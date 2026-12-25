// SPDX-License-Identifier: LGPL-2.1-or-later

// Purpose: Unit tests for the GC due day (U-GCD-01..03).
// Spec reference: docs/PLANS/gc/PLAN_v1.md section 8.3, section 15.3.
// Key Invariant: Golden InflightKey/FNV-1a vectors and spread bounds are asserted exactly.
// Boundary: Pure unit tests; no RADOS I/O.

package gc

import (
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"testing"

	"github.com/strycks/rgw-tiering-agent/internal/job"
)

// U-GCD-01 tests the two golden jobs from PLAN_v1 section 8.3.
func TestU_GCD_01(t *testing.T) {
	cases := []struct {
		j                    job.Job
		wantHex              string
		wantFnv              uint64
		wantDayAfter1Spread7 int64
		wantDayAfter1Spread1 int64
	}{
		{
			j: job.Job{
				Tenant:         "",
				BucketInstance: "b1",
				ShardVersion:   0,
				Shard:          5,
				Key:            "obj",
			},
			wantHex:              "0000000000000002623100000000000000000000000000000005000000036f626a",
			wantFnv:              0xdd03ca2a77b5da85,
			wantDayAfter1Spread7: 106,
			wantDayAfter1Spread1: 101,
		},
		{
			j: job.Job{
				Tenant:         "t1",
				BucketInstance: "c0f1.4151.1",
				ShardVersion:   0,
				Shard:          17,
				Key:            "photo.jpg\xffv2",
			},
			wantHex:              "0000000274310000000b633066312e343135312e31000000000000000000000000000000110000000c70686f746f2e6a7067ff7632",
			wantFnv:              0x99f702127144eaee,
			wantDayAfter1Spread7: 107,
			wantDayAfter1Spread1: 101,
		},
	}

	for idx, tc := range cases {
		t.Run(fmt.Sprintf("case_%d", idx+1), func(t *testing.T) {
			ik := []byte(tc.j.InflightKey())
			gotHex := hex.EncodeToString(ik)
			if gotHex != tc.wantHex {
				t.Fatalf("InflightKey hex mismatch: got %s want %s", gotHex, tc.wantHex)
			}

			h := fnv.New64a()
			h.Write(ik)
			gotFnv := h.Sum64()
			if gotFnv != tc.wantFnv {
				t.Fatalf("fnv64a mismatch: got 0x%x want 0x%x", gotFnv, tc.wantFnv)
			}

			d7, err := Day(100, tc.j.InflightKey(), 1, 7)
			if err != nil {
				t.Fatalf("Day(100, ik, 1, 7) error: %v", err)
			}
			if d7 != tc.wantDayAfter1Spread7 {
				t.Fatalf("Day(100, ik, 1, 7) = %d want %d", d7, tc.wantDayAfter1Spread7)
			}

			d1, err := Day(100, tc.j.InflightKey(), 1, 1)
			if err != nil {
				t.Fatalf("Day(100, ik, 1, 1) error: %v", err)
			}
			if d1 != tc.wantDayAfter1Spread1 {
				t.Fatalf("Day(100, ik, 1, 1) = %d want %d", d1, tc.wantDayAfter1Spread1)
			}
		})
	}
}

// U-GCD-02 tests 70000 keys distribution across [1003, 1009] per PLAN_v1 section 15.3.
func TestU_GCD_02(t *testing.T) {
	counts := make(map[int64]int)
	const totalKeys = 70000

	for i := 0; i < totalKeys; i++ {
		j := job.Job{
			Tenant:         "",
			BucketInstance: "b1",
			ShardVersion:   0,
			Shard:          0,
			Key:            fmt.Sprintf("k%d", i),
		}
		ik := j.InflightKey()
		d, err := Day(1000, ik, 3, 7)
		if err != nil {
			t.Fatalf("Day failed on k%d: %v", i, err)
		}
		if d < 1003 || d > 1009 {
			t.Fatalf("Day out of bounds [1003, 1009]: %d", d)
		}

		// Re-call for same key gives exact same value
		dRepeat, err := Day(1000, ik, 3, 7)
		if err != nil || dRepeat != d {
			t.Fatalf("Day repeat mismatch for k%d: got %d want %d", i, dRepeat, d)
		}

		counts[d]++
	}

	for day := int64(1003); day <= 1009; day++ {
		cnt := counts[day]
		if cnt < 8000 || cnt > 12000 {
			t.Errorf("day %d count = %d; want 8000..12000", day, cnt)
		}
	}
}

// U-GCD-03 tests today = math.MaxInt64 - 1, after 1, spread 7 -> error, no panic, no wrap per PLAN_v1 section 15.3.
func TestU_GCD_03(t *testing.T) {
	j := job.Job{
		Tenant:         "",
		BucketInstance: "b1",
		ShardVersion:   0,
		Shard:          0,
		Key:            "k0",
	}
	ik := j.InflightKey()

	res, err := Day(math.MaxInt64-1, ik, 1, 7)
	if err == nil {
		t.Fatalf("expected error on overflow, got result %d", res)
	}
	if res < 0 {
		t.Fatalf("expected no negative wrap, got %d", res)
	}
}
