// SPDX-License-Identifier: LGPL-2.1-or-later

package state

import (
	"encoding/hex"
	"errors"
	"math"
	"testing"
)

// U-ST-01: Golden vectors S1, S2, S3 round-trip and exact hex match.
func TestU_ST_01(t *testing.T) {
	s1Hex := "010000000000000000000007400400000000000000000000000050f000000000000050f5000000000000002a"
	s2Hex := "0102000000000000000000083fe800000000000000000000000050f0ffffffffffffffff000000000000002a000001a0c4506c0004434f4c441030313233343536373839616263646566"
	s3Hex := "010100000000000000000009000000000000000000000000000050f100000000000050f20000000000000032"

	// S1
	s1Bytes, _ := hex.DecodeString(s1Hex)
	s1, err := Decode(s1Bytes)
	if err != nil {
		t.Fatalf("Decode S1: %v", err)
	}
	if s1.Generation != 7 || s1.Score != 2.5 || s1.LastEvalDay != 20720 || s1.NextEvalDay != 20725 || s1.LastCnt != 42 || s1.Deleted || s1.Pending != nil {
		t.Fatalf("S1 decoded mismatch: %+v", s1)
	}
	enc1, err := Encode(s1)
	if err != nil {
		t.Fatalf("Encode S1: %v", err)
	}
	if hex.EncodeToString(enc1) != s1Hex {
		t.Fatalf("Encode S1 hex mismatch: got %s, want %s", hex.EncodeToString(enc1), s1Hex)
	}

	// S2
	s2Bytes, _ := hex.DecodeString(s2Hex)
	s2, err := Decode(s2Bytes)
	if err != nil {
		t.Fatalf("Decode S2: %v", err)
	}
	if s2.Generation != 8 || s2.Score != 0.75 || s2.LastEvalDay != 20720 || s2.NextEvalDay != -1 || s2.LastCnt != 42 || s2.Deleted || s2.Pending == nil {
		t.Fatalf("S2 decoded mismatch: %+v", s2)
	}
	if s2.Pending.LeaseUntilUnixMs != 1790000000000 || s2.Pending.Target != "COLD" || s2.Pending.JobID != "0123456789abcdef" {
		t.Fatalf("S2 pending mismatch: %+v", s2.Pending)
	}
	enc2, err := Encode(s2)
	if err != nil {
		t.Fatalf("Encode S2: %v", err)
	}
	if hex.EncodeToString(enc2) != s2Hex {
		t.Fatalf("Encode S2 hex mismatch: got %s, want %s", hex.EncodeToString(enc2), s2Hex)
	}

	// S3
	s3Bytes, _ := hex.DecodeString(s3Hex)
	s3, err := Decode(s3Bytes)
	if err != nil {
		t.Fatalf("Decode S3: %v", err)
	}
	if s3.Generation != 9 || s3.Score != 0 || s3.LastEvalDay != 20721 || s3.NextEvalDay != 20722 || s3.LastCnt != 50 || !s3.Deleted || s3.Pending != nil {
		t.Fatalf("S3 decoded mismatch: %+v", s3)
	}
	enc3, err := Encode(s3)
	if err != nil {
		t.Fatalf("Encode S3: %v", err)
	}
	if hex.EncodeToString(enc3) != s3Hex {
		t.Fatalf("Encode S3 hex mismatch: got %s, want %s", hex.EncodeToString(enc3), s3Hex)
	}
}

// U-ST-02: Decode error cases
func TestU_ST_02(t *testing.T) {
	s1Hex := "010000000000000000000007400400000000000000000000000050f000000000000050f5000000000000002a"
	base, _ := hex.DecodeString(s1Hex)

	assertCorrupt := func(name string, b []byte) {
		t.Helper()
		_, err := Decode(b)
		if !errors.Is(err, ErrStateCorrupt) {
			t.Errorf("case %s: expected ErrStateCorrupt, got %v", name, err)
		}
	}

	// 1. version 2
	bVer2 := append([]byte(nil), base...)
	bVer2[0] = 2
	assertCorrupt("version 2", bVer2)

	// 2. flags bit2
	bBit2 := append([]byte(nil), base...)
	bBit2[1] = 0x04
	assertCorrupt("flags bit2", bBit2)

	// 3. DELETED + PENDING
	bBoth := append([]byte(nil), base...)
	bBoth[1] = FlagDeleted | FlagPending
	assertCorrupt("deleted+pending", bBoth)

	// 4. reserved != 0
	bRes := append([]byte(nil), base...)
	bRes[2] = 1
	assertCorrupt("reserved != 0", bRes)

	// 5. len 43
	assertCorrupt("len 43", base[:43])

	// 6. len 45 without PENDING
	b45 := append(append([]byte(nil), base...), 0x00)
	assertCorrupt("len 45 without pending", b45)

	// 7. score NaN
	bNaN := append([]byte(nil), base...)
	binaryBigEndianPutUint64(bNaN[12:20], math.Float64bits(math.NaN()))
	assertCorrupt("score NaN", bNaN)

	// score +Inf
	bInf := append([]byte(nil), base...)
	binaryBigEndianPutUint64(bInf[12:20], math.Float64bits(math.Inf(1)))
	assertCorrupt("score +Inf", bInf)

	// score -1
	bNegScore := append([]byte(nil), base...)
	binaryBigEndianPutUint64(bNegScore[12:20], math.Float64bits(-1.0))
	assertCorrupt("score -1", bNegScore)

	// 8. last_cnt negative
	bNegCnt := append([]byte(nil), base...)
	negCnt := int64(-5)
	binaryBigEndianPutUint64(bNegCnt[36:44], uint64(negCnt))
	assertCorrupt("last_cnt negative", bNegCnt)

	// 9. next_eval_day <= last_eval_day (not -1)
	bBadNext := append([]byte(nil), base...)
	binaryBigEndianPutUint64(bBadNext[28:36], uint64(int64(20720))) // equal to last_eval_day 20720
	assertCorrupt("next_eval_day <= last_eval_day", bBadNext)

	// 10. S2 mutations
	s2Hex := "0102000000000000000000083fe800000000000000000000000050f0ffffffffffffffff000000000000002a000001a0c4506c0004434f4c441030313233343536373839616263646566"
	s2Bytes, _ := hex.DecodeString(s2Hex)

	// PENDING target_len 0
	bTargetLen0 := append([]byte(nil), s2Bytes...)
	bTargetLen0[52] = 0
	assertCorrupt("PENDING target_len 0", bTargetLen0)

	// job_id_len 15
	bJobLen15 := append([]byte(nil), s2Bytes...)
	bJobLen15[53+4] = 15 // job_id_len offset
	assertCorrupt("job_id_len 15", bJobLen15)

	// job_id has 'G'
	bJobG := append([]byte(nil), s2Bytes...)
	bJobG[len(bJobG)-1] = 'G'
	assertCorrupt("job_id has G", bJobG)

	// PENDING with next != -1
	bPendNext := append([]byte(nil), s2Bytes...)
	binaryBigEndianPutUint64(bPendNext[28:36], 20725)
	assertCorrupt("PENDING with next != -1", bPendNext)

	// DELETED with score 1
	s3Hex := "010100000000000000000009000000000000000000000000000050f100000000000050f20000000000000032"
	s3Bytes, _ := hex.DecodeString(s3Hex)
	bDelScore1 := append([]byte(nil), s3Bytes...)
	binaryBigEndianPutUint64(bDelScore1[12:20], math.Float64bits(1.0))
	assertCorrupt("DELETED with score 1", bDelScore1)
}

func binaryBigEndianPutUint64(b []byte, v uint64) {
	b[0] = byte(v >> 56)
	b[1] = byte(v >> 48)
	b[2] = byte(v >> 40)
	b[3] = byte(v >> 32)
	b[4] = byte(v >> 24)
	b[5] = byte(v >> 16)
	b[6] = byte(v >> 8)
	b[7] = byte(v)
}

// U-ST-03: Encode score -0.0 -> bytes of +0.0
func TestU_ST_03(t *testing.T) {
	s := State{
		Generation:  1,
		Score:       math.Copysign(0.0, -1.0),
		LastEvalDay: 100,
		NextEvalDay: -1,
		LastCnt:     0,
	}
	b, err := Encode(s)
	if err != nil {
		t.Fatalf("Encode negative zero: %v", err)
	}
	scoreBits := uint64(b[12])<<56 | uint64(b[13])<<48 | uint64(b[14])<<40 | uint64(b[15])<<32 |
		uint64(b[16])<<24 | uint64(b[17])<<16 | uint64(b[18])<<8 | uint64(b[19])
	if scoreBits != 0 {
		t.Fatalf("scoreBits = 0x%x; want 0 (+0.0)", scoreBits)
	}
}

// U-ST-04: Encode/Decode new S3; Decode old S3; Encode tombstone NextEvalDay=-1; tombstone NextEvalDay == LastEvalDay
func TestU_ST_04(t *testing.T) {
	// 1. New S3 round-trip matches hex section 8.1
	s3Hex := "010100000000000000000009000000000000000000000000000050f100000000000050f20000000000000032"
	s3Bytes, _ := hex.DecodeString(s3Hex)
	s3, err := Decode(s3Bytes)
	if err != nil {
		t.Fatalf("Decode new S3 failed: %v", err)
	}
	if s3.Generation != 9 || s3.Score != 0 || s3.LastEvalDay != 20721 || s3.NextEvalDay != 20722 || s3.LastCnt != 50 || !s3.Deleted {
		t.Fatalf("unexpected decoded S3: %+v", s3)
	}
	enc, err := Encode(s3)
	if err != nil {
		t.Fatalf("Encode new S3 failed: %v", err)
	}
	if hex.EncodeToString(enc) != s3Hex {
		t.Fatalf("Encode new S3 hex mismatch: got %s want %s", hex.EncodeToString(enc), s3Hex)
	}

	// 2. Decode old S3 -> ErrStateCorrupt
	s3OldHex := "010100000000000000000009000000000000000000000000000050f1ffffffffffffffff0000000000000032"
	s3OldBytes, _ := hex.DecodeString(s3OldHex)
	_, err = Decode(s3OldBytes)
	if !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("expected ErrStateCorrupt on old S3 decode, got %v", err)
	}

	// 3. Encode tombstone NextEvalDay=-1 -> ErrStateCorrupt
	sBadNext := State{
		Generation:  9,
		Score:       0,
		LastEvalDay: 20721,
		NextEvalDay: -1,
		LastCnt:     50,
		Deleted:     true,
	}
	_, err = Encode(sBadNext)
	if !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("expected ErrStateCorrupt on tombstone with NextEvalDay=-1, got %v", err)
	}

	// 4. Tombstone NextEvalDay == LastEvalDay -> ErrStateCorrupt
	sEqNext := State{
		Generation:  9,
		Score:       0,
		LastEvalDay: 20721,
		NextEvalDay: 20721,
		LastCnt:     50,
		Deleted:     true,
	}
	_, err = Encode(sEqNext)
	if !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("expected ErrStateCorrupt on tombstone with NextEvalDay==LastEvalDay, got %v", err)
	}
}
