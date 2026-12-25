// SPDX-License-Identifier: LGPL-2.1-or-later

package protocol

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// TestGoldenVectors verifies exact golden test vectors from Section 7.2 of AGENTS_PLAN v3
func TestGoldenVectors(t *testing.T) {
	const W = 4
	const M = 65536

	// Vector 1: T="", B="bucket-instance", K="report" (hex 7265706f7274)
	k1, err := BuildStorageKey("report", 'u', "")
	if err != nil {
		t.Fatalf("BuildStorageKey 1: %v", err)
	}
	if hex.EncodeToString([]byte(k1)) != "7265706f7274" {
		t.Errorf("k1 hex = %s; want 7265706f7274", hex.EncodeToString([]byte(k1)))
	}
	wInput1 := WorkerInput("", "bucket-instance", k1)
	wHash1 := DJB32(wInput1)
	if wHash1 != 1241032349 {
		t.Errorf("wHash1 = %d; want 1241032349", wHash1)
	}
	objHash1 := DJB32([]byte(k1))
	if objHash1 != 422451489 {
		t.Errorf("objHash1 = %d; want 422451489", objHash1)
	}
	wID1 := WorkerID(wHash1, W)
	if wID1 != 1 {
		t.Errorf("wID1 = %d; want 1", wID1)
	}
	shard1 := ObjectShardID(objHash1, M)
	if shard1 != 6433 {
		t.Errorf("shard1 = %d; want 6433", shard1)
	}

	// Vector 2: T="", B="bucket-instance", K="report\xff123" (hex 7265706f7274ff313233)
	k2, err := BuildStorageKey("report", 'v', "123")
	if err != nil {
		t.Fatalf("BuildStorageKey 2: %v", err)
	}
	if hex.EncodeToString([]byte(k2)) != "7265706f7274ff313233" {
		t.Errorf("k2 hex = %s; want 7265706f7274ff313233", hex.EncodeToString([]byte(k2)))
	}
	wInput2 := WorkerInput("", "bucket-instance", k2)
	wHash2 := DJB32(wInput2)
	if wHash2 != 1300322514 {
		t.Errorf("wHash2 = %d; want 1300322514", wHash2)
	}
	objHash2 := DJB32([]byte(k2))
	if objHash2 != 3346296150 {
		t.Errorf("objHash2 = %d; want 3346296150", objHash2)
	}
	wID2 := WorkerID(wHash2, W)
	if wID2 != 2 {
		t.Errorf("wID2 = %d; want 2", wID2)
	}
	shard2 := ObjectShardID(objHash2, M)
	if shard2 != 27990 {
		t.Errorf("shard2 = %d; want 27990", shard2)
	}

	// Verify OID formatting for Vector 2 with V=0, I=12, D=20717
	ctrlOID := ControlOID("", "bucket-instance")
	if ctrlOID != ".bucket-instance" {
		t.Errorf("ctrlOID = %s; want .bucket-instance", ctrlOID)
	}
	stOID := StateOID("", "bucket-instance", 0, 27990)
	if stOID != ".bucket-instance.0.27990" {
		t.Errorf("stOID = %s; want .bucket-instance.0.27990", stOID)
	}
	cntOID := CounterOID("", "bucket-instance", 0, 12, 27990)
	if cntOID != ".bucket-instance.0.12.27990" {
		t.Errorf("cntOID = %s; want .bucket-instance.0.12.27990", cntOID)
	}
	schOID, err := ScheduleOID(20717, "", "bucket-instance", 0, 27990)
	if err != nil {
		t.Fatalf("ScheduleOID: %v", err)
	}
	if schOID != "20717..bucket-instance.0.27990" {
		t.Errorf("schOID = %s; want 20717..bucket-instance.0.27990", schOID)
	}

	// Vector 3: T="tenant1", B="zone.123.4", object_name="tai-lieu", version ID="V1"
	// K hex: 74c3a0692d6c69e1bb8775ff5631
	k3, err := BuildStorageKey("tài-liệu", 'v', "V1")
	if err != nil {
		t.Fatalf("BuildStorageKey 3: %v", err)
	}
	if hex.EncodeToString([]byte(k3)) != "74c3a0692d6c69e1bb8775ff5631" {
		t.Errorf("k3 hex = %s; want 74c3a0692d6c69e1bb8775ff5631", hex.EncodeToString([]byte(k3)))
	}
	wInput3 := WorkerInput("tenant1", "zone.123.4", k3)
	wHash3 := DJB32(wInput3)
	if wHash3 != 4251496254 {
		t.Errorf("wHash3 = %d; want 4251496254", wHash3)
	}
	objHash3 := DJB32([]byte(k3))
	if objHash3 != 3444832101 {
		t.Errorf("objHash3 = %d; want 3444832101", objHash3)
	}
	wID3 := WorkerID(wHash3, W)
	if wID3 != 2 {
		t.Errorf("wID3 = %d; want 2", wID3)
	}
	shard3 := ObjectShardID(objHash3, M)
	if shard3 != 63333 {
		t.Errorf("shard3 = %d; want 63333", shard3)
	}

	// Vector 4: Minimal wire golden packet
	// T="", B="b", bucket_name="n", object_name="o", raw Instance="null"
	// normalized kind=u, normalized instance=""
	// payload length = 24
	// payload hex = 000000000000000162000000016e000000016f7500000000
	// packet hex  = 524757410100000000000018000000000000000162000000016e000000016f7500000000
	pkt4, err := FormatWirePacket("", "b", "n", "o", 'u', "")
	if err != nil {
		t.Fatalf("FormatWirePacket 4: %v", err)
	}
	expectedPacketHex4 := "524757410100000000000018000000000000000162000000016e000000016f7500000000"
	if hex.EncodeToString(pkt4) != expectedPacketHex4 {
		t.Errorf("pkt4 hex = %s; want %s", hex.EncodeToString(pkt4), expectedPacketHex4)
	}
	raw4, err := DecodeWirePacket(pkt4, 4096)
	if err != nil {
		t.Fatalf("DecodeWirePacket 4: %v", err)
	}
	if raw4.Tenant != "" || raw4.BucketInstance != "b" || raw4.BucketName != "n" ||
		raw4.ObjectName != "o" || raw4.Kind != 'u' || raw4.Instance != "" {
		t.Errorf("raw4 parsed mismatch: %+v", raw4)
	}
	k4, err := BuildStorageKey(raw4.ObjectName, raw4.Kind, raw4.Instance)
	if err != nil {
		t.Fatalf("BuildStorageKey 4: %v", err)
	}
	if hex.EncodeToString([]byte(k4)) != "6f" {
		t.Errorf("k4 hex = %s; want 6f", hex.EncodeToString([]byte(k4)))
	}
}

// TestStorageKeyCodec verifies valid and invalid storage key K parsing and creation
func TestStorageKeyCodec(t *testing.T) {
	// Null/unversioned
	k, err := BuildStorageKey("report", 'u', "")
	if err != nil {
		t.Fatalf("BuildStorageKey: %v", err)
	}
	name, inst, isVer, err := ParseStorageKey(k)
	if err != nil {
		t.Fatalf("ParseStorageKey: %v", err)
	}
	if name != "report" || inst != "" || isVer {
		t.Errorf("unexpected parse result: %s, %s, %v", name, inst, isVer)
	}

	// Versioned
	kVer, err := BuildStorageKey("report", 'v', "v1.2")
	if err != nil {
		t.Fatalf("BuildStorageKey versioned: %v", err)
	}
	nameV, instV, isVerV, err := ParseStorageKey(kVer)
	if err != nil {
		t.Fatalf("ParseStorageKey versioned: %v", err)
	}
	if nameV != "report" || instV != "v1.2" || !isVerV {
		t.Errorf("unexpected parse result versioned: %s, %s, %v", nameV, instV, isVerV)
	}

	// Reject: multiple FF
	_, _, _, err = ParseStorageKey("report\xff123\xffextra")
	if err != ErrInvalidStorageKey {
		t.Errorf("expected ErrInvalidStorageKey for multi-FF, got %v", err)
	}

	// Reject: raw FF in object name when building key
	_, err = BuildStorageKey("rep\xffort", 'u', "")
	if err != ErrRawFFNotAllowed {
		t.Errorf("expected ErrRawFFNotAllowed, got %v", err)
	}

	// Reject: raw FF in version id when building key
	_, err = BuildStorageKey("report", 'v', "12\xff3")
	if err != ErrRawFFNotAllowed {
		t.Errorf("expected ErrRawFFNotAllowed, got %v", err)
	}

	// Reject: invalid UTF-8 object name
	_, err = BuildStorageKey("bad\x80utf8", 'u', "")
	if err != ErrInvalidUTF8 {
		t.Errorf("expected ErrInvalidUTF8, got %v", err)
	}

	// Reject: embedded NUL
	_, err = BuildStorageKey("rep\x00ort", 'u', "")
	if err != ErrEmbeddedNUL {
		t.Errorf("expected ErrEmbeddedNUL, got %v", err)
	}

	// Reject: kind 'v' with "null"
	_, err = BuildStorageKey("report", 'v', "null")
	if err != ErrInvalidInstance {
		t.Errorf("expected ErrInvalidInstance, got %v", err)
	}
}

// TestWirePacketValidation verifies malformed wire datagram rejection
func TestWirePacketValidation(t *testing.T) {
	// Truncated header
	short := []byte("RGWA\x02\x00")
	if _, err := DecodeWirePacket(short, 4096); err != ErrPacketTooShort {
		t.Errorf("expected ErrPacketTooShort, got %v", err)
	}

	// Bad magic
	badMagic := []byte("BADM\x02\x00\x00\x00\x00\x00\x00\x01\x61")
	if _, err := DecodeWirePacket(badMagic, 4096); err != ErrBadMagic {
		t.Errorf("expected ErrBadMagic, got %v", err)
	}

	// Bad version: v0, v2, v3 are rejected! (Wire version 1 is required)
	badVer2 := []byte("RGWA\x02\x00\x00\x00\x00\x00\x00\x01\x61")
	if _, err := DecodeWirePacket(badVer2, 4096); err != ErrBadVersion {
		t.Errorf("expected ErrBadVersion for v2, got %v", err)
	}

	badVer0 := []byte("RGWA\x00\x00\x00\x00\x00\x00\x00\x01\x61")
	if _, err := DecodeWirePacket(badVer0, 4096); err != ErrBadVersion {
		t.Errorf("expected ErrBadVersion for v0, got %v", err)
	}

	// Non-zero flags
	badFlags := []byte("RGWA\x01\x01\x00\x00\x00\x00\x00\x01\x61")
	if _, err := DecodeWirePacket(badFlags, 4096); err != ErrBadFlags {
		t.Errorf("expected ErrBadFlags, got %v", err)
	}

	// Non-zero reserved
	badReserved := []byte("RGWA\x01\x00\x01\x00\x00\x00\x00\x01\x61")
	if _, err := DecodeWirePacket(badReserved, 4096); err != ErrBadReserved {
		t.Errorf("expected ErrBadReserved, got %v", err)
	}

	// Length mismatch
	mismatch := []byte("RGWA\x01\x00\x00\x00\x00\x00\x00\x05\x61\x62")
	if _, err := DecodeWirePacket(mismatch, 4096); err != ErrLengthMismatch {
		t.Errorf("expected ErrLengthMismatch, got %v", err)
	}
}

// TestDayIndex verifies UTC day index calculation and sanity checks
func TestU_DAY_01(t *testing.T) {
	// ds = 86400
	d0, err := DayIndex(0, 86400)
	if err != nil || d0 != 0 {
		t.Errorf("DayIndex(0, 86400) = %d, err = %v; want 0", d0, err)
	}

	d20717, err := DayIndex(1789948800, 86400)
	if err != nil || d20717 != 20717 {
		t.Errorf("DayIndex(1789948800, 86400) = %d, err = %v; want 20717", d20717, err)
	}

	// ds = 60 (U-DAY-01)
	d1, err := DayIndex(119, 60)
	if err != nil || d1 != 1 {
		t.Errorf("DayIndex(119, 60) = %d, err = %v; want 1", d1, err)
	}

	d2, err := DayIndex(120, 60)
	if err != nil || d2 != 2 {
		t.Errorf("DayIndex(120, 60) = %d, err = %v; want 2", d2, err)
	}

	// Negative clock must fail
	if _, err := DayIndex(-1, 60); err == nil {
		t.Errorf("expected error for unixSeconds < 0")
	}

	// Invalid ds
	if _, err := DayIndex(100, 0); err == nil {
		t.Errorf("expected error for ds = 0")
	}
	if _, err := DayIndex(100, 86401); err == nil {
		t.Errorf("expected error for ds = 86401")
	}

	// EffectiveNamespace (U-DAY-01)
	eff := EffectiveNamespace("tiering-v1", 60)
	if eff != "tiering-v1-d60" {
		t.Errorf("EffectiveNamespace = %q; want tiering-v1-d60", eff)
	}
}

func TestParseDaySeconds(t *testing.T) {
	valid := []struct {
		in  string
		exp int64
	}{
		{"1", 1},
		{"60", 60},
		{"86400", 86400},
	}
	for _, tc := range valid {
		got, err := ParseDaySeconds(tc.in)
		if err != nil || got != tc.exp {
			t.Errorf("ParseDaySeconds(%q) = (%d, %v); want (%d, nil)", tc.in, got, err, tc.exp)
		}
	}

	invalid := []string{"", "0", "86401", "-1", "+60", "060", "abc"}
	for _, in := range invalid {
		if _, err := ParseDaySeconds(in); err == nil {
			t.Errorf("ParseDaySeconds(%q) expected error, got nil", in)
		}
	}
}

// TestNoCollision verifies absence of collision across varied key representations
func TestNoCollision(t *testing.T) {
	// report vs report.123 vs report_123 vs report\xff123 vs report\xff456
	k1, _ := BuildStorageKey("report", 'u', "")
	k2, _ := BuildStorageKey("report.123", 'u', "")
	k3, _ := BuildStorageKey("reportÿ123", 'u', "")
	k4, _ := BuildStorageKey("report", 'v', "123")
	k5, _ := BuildStorageKey("report", 'v', "456")

	keys := []string{k1, k2, k3, k4, k5}
	seen := make(map[string]bool)
	for _, k := range keys {
		if seen[k] {
			t.Errorf("Collision detected for key: %s (hex: %s)", k, hex.EncodeToString([]byte(k)))
		}
		seen[k] = true
	}

	// Ensure UTF-8 0xC3 0xBF encodes distinct from literal 0xFF
	if !strings.Contains(hex.EncodeToString([]byte(k3)), "c3bf") {
		t.Errorf("expected c3bf in k3 hex, got %s", hex.EncodeToString([]byte(k3)))
	}
}

func TestU_PCTL_01(t *testing.T) {
	baseFields := func(status string) map[string][]byte {
		return map[string][]byte{
			"bucket_name":       []byte("test-bucket"),
			"shard_version":    []byte("0"),
			"num_shards":       []byte("64"),
			"reshard_status":   []byte(status),
			"target_num_shards": []byte("64"),
		}
	}

	// (a) ACTIVE without deleted_day -> ok, DeletedDay=-1
	fieldsA := baseFields(ControlStatusActive)
	ctrlA, err := ParseBucketControl(fieldsA)
	if err != nil {
		t.Fatalf("(a) ParseBucketControl failed: %v", err)
	}
	if ctrlA.DeletedDay != -1 {
		t.Errorf("(a) got DeletedDay=%d, want -1", ctrlA.DeletedDay)
	}

	// (b) DELETED deleted_day="20000" -> ok, DeletedDay=20000
	fieldsB := baseFields(ControlStatusDeleted)
	fieldsB[ControlKeyDeletedDay] = []byte("20000")
	ctrlB, err := ParseBucketControl(fieldsB)
	if err != nil {
		t.Fatalf("(b) ParseBucketControl failed: %v", err)
	}
	if ctrlB.DeletedDay != 20000 {
		t.Errorf("(b) got DeletedDay=%d, want 20000", ctrlB.DeletedDay)
	}

	// (c) DELETED missing deleted_day -> ErrControlCorrupt
	fieldsC := baseFields(ControlStatusDeleted)
	_, errC := ParseBucketControl(fieldsC)
	if !errors.Is(errC, ErrControlCorrupt) {
		t.Errorf("(c) expected ErrControlCorrupt, got %v", errC)
	}

	// (d) DELETED deleted_day in {"-1", "01", "x"} -> ErrControlCorrupt
	for _, badVal := range []string{"-1", "01", "x"} {
		fieldsD := baseFields(ControlStatusDeleted)
		fieldsD[ControlKeyDeletedDay] = []byte(badVal)
		_, errD := ParseBucketControl(fieldsD)
		if !errors.Is(errD, ErrControlCorrupt) {
			t.Errorf("(d) for val %q: expected ErrControlCorrupt, got %v", badVal, errD)
		}
	}

	// (e) PURGED "5" -> ok 5
	fieldsE := baseFields(ControlStatusPurged)
	fieldsE[ControlKeyDeletedDay] = []byte("5")
	ctrlE, err := ParseBucketControl(fieldsE)
	if err != nil {
		t.Fatalf("(e) ParseBucketControl failed: %v", err)
	}
	if ctrlE.DeletedDay != 5 {
		t.Errorf("(e) got DeletedDay=%d, want 5", ctrlE.DeletedDay)
	}

	// (f) ACTIVE with deleted_day="3" -> ErrControlCorrupt
	fieldsF := baseFields(ControlStatusActive)
	fieldsF[ControlKeyDeletedDay] = []byte("3")
	_, errF := ParseBucketControl(fieldsF)
	if !errors.Is(errF, ErrControlCorrupt) {
		t.Errorf("(f) expected ErrControlCorrupt, got %v", errF)
	}
}
