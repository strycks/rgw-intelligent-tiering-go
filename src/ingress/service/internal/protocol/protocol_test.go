package protocol

import (
	"encoding/hex"
	"testing"
)

func TestGoldenVectors(t *testing.T) {
	// Vector 1: Unversioned Object without Tenant
	id1 := CanonicalIdentity{
		Tenant:    "",
		Bucket:    "my-bucket",
		ObjectKey: "photos/cat.jpg",
		Kind:      'u',
		Instance:  "",
	}

	c1, err := EncodeCanonicalIdentity(id1)
	if err != nil {
		t.Fatalf("EncodeCanonicalIdentity 1: %v", err)
	}
	if len(c1) != 40 {
		t.Errorf("c1 len = %d; want 40", len(c1))
	}
	expectedHex1 := "00000000000000096d792d6275636b65740000000e70686f746f732f6361742e6a70677500000000"
	if hex.EncodeToString(c1) != expectedHex1 {
		t.Errorf("c1 hex = %s; want %s", hex.EncodeToString(c1), expectedHex1)
	}

	h1 := DJB32(c1)
	if h1 != 983394357 {
		t.Errorf("h1 = %d; want 983394357", h1)
	}
	if WorkerID(h1, 4) != 1 {
		t.Errorf("WorkerID(h1, 4) = %d; want 1", WorkerID(h1, 4))
	}
	if OmapShardID(h1, 1000000) != 394357 {
		t.Errorf("OmapShardID(h1, 1000000) = %d; want 394357", OmapShardID(h1, 1000000))
	}
	b64_1 := EncodeOMAPKey(c1)
	if b64_1 != "AAAAAAAAAAlteS1idWNrZXQAAAAOcGhvdG9zL2NhdC5qcGd1AAAAAA" {
		t.Errorf("b64_1 = %s; want AAAAAAAAAAlteS1idWNrZXQAAAAOcGhvdG9zL2NhdC5qcGd1AAAAAA", b64_1)
	}

	pkt1, err := FormatPacket(c1)
	if err != nil {
		t.Fatalf("FormatPacket 1: %v", err)
	}
	if len(pkt1) != 52 {
		t.Errorf("pkt1 len = %d; want 52", len(pkt1))
	}

	ev1, parsedId1, err := DecodePacket(pkt1, 4096)
	if err != nil {
		t.Fatalf("DecodePacket 1: %v", err)
	}
	if ev1.Canonical != string(c1) {
		t.Errorf("ev1.Canonical mismatch")
	}
	if ev1.Hash != h1 {
		t.Errorf("ev1.Hash = %d; want %d", ev1.Hash, h1)
	}
	if parsedId1.Bucket != "my-bucket" || parsedId1.ObjectKey != "photos/cat.jpg" || parsedId1.Kind != 'u' {
		t.Errorf("parsedId1 mismatch: %+v", parsedId1)
	}

	// Vector 2: Versioned Object with Tenant
	id2 := CanonicalIdentity{
		Tenant:    "tenant1",
		Bucket:    "data-bucket",
		ObjectKey: "docs/report.pdf",
		Kind:      'v',
		Instance:  "3/L.abcdef1234",
	}
	c2, err := EncodeCanonicalIdentity(id2)
	if err != nil {
		t.Fatalf("EncodeCanonicalIdentity 2: %v", err)
	}
	if len(c2) != 64 {
		t.Errorf("c2 len = %d; want 64", len(c2))
	}
	h2 := DJB32(c2)
	if h2 != 2389143425 {
		t.Errorf("h2 = %d; want 2389143425", h2)
	}
	b64_2 := EncodeOMAPKey(c2)
	if b64_2 != "AAAAB3RlbmFudDEAAAALZGF0YS1idWNrZXQAAAAPZG9jcy9yZXBvcnQucGRmdgAAAA4zL0wuYWJjZGVmMTIzNA" {
		t.Errorf("b64_2 mismatch: %s", b64_2)
	}

	// Vector 3: UTF-8 Vietnamese
	id3 := CanonicalIdentity{
		Tenant:    "",
		Bucket:    "bán-hàng",
		ObjectKey: "tài-liệu/đồ-thị.png",
		Kind:      'u',
		Instance:  "",
	}
	c3, err := EncodeCanonicalIdentity(id3)
	if err != nil {
		t.Fatalf("EncodeCanonicalIdentity 3: %v", err)
	}
	if len(c3) != 54 {
		t.Errorf("c3 len = %d; want 54", len(c3))
	}
	h3 := DJB32(c3)
	if h3 != 3211576208 {
		t.Errorf("h3 = %d; want 3211576208", h3)
	}
	b64_3 := EncodeOMAPKey(c3)
	if b64_3 != "AAAAAAAAAApiw6FuLWjDoG5nAAAAG3TDoGktbGnhu4d1L8SR4buTLXRo4buLLnBuZ3UAAAAA" {
		t.Errorf("b64_3 mismatch: %s", b64_3)
	}
}

func TestDecodePacketErrors(t *testing.T) {
	// Truncated header
	short := []byte("RGWA\x01\x00")
	if _, _, err := DecodePacket(short, 4096); err != ErrPacketTooShort {
		t.Errorf("expected ErrPacketTooShort, got %v", err)
	}

	// Bad magic
	badMagic := []byte("BADM\x01\x00\x00\x00\x00\x00\x00\x01\x61")
	if _, _, err := DecodePacket(badMagic, 4096); err != ErrBadMagic {
		t.Errorf("expected ErrBadMagic, got %v", err)
	}

	// Bad version
	badVer := []byte("RGWA\x02\x00\x00\x00\x00\x00\x00\x01\x61")
	if _, _, err := DecodePacket(badVer, 4096); err != ErrBadVersion {
		t.Errorf("expected ErrBadVersion, got %v", err)
	}

	// Non-zero flags
	badFlags := []byte("RGWA\x01\x01\x00\x00\x00\x00\x00\x01\x61")
	if _, _, err := DecodePacket(badFlags, 4096); err != ErrBadFlags {
		t.Errorf("expected ErrBadFlags, got %v", err)
	}

	// Non-zero reserved
	badReserved := []byte("RGWA\x01\x00\x01\x00\x00\x00\x00\x01\x61")
	if _, _, err := DecodePacket(badReserved, 4096); err != ErrBadReserved {
		t.Errorf("expected ErrBadReserved, got %v", err)
	}

	// Length mismatch
	mismatch := []byte("RGWA\x01\x00\x00\x00\x00\x00\x00\x05\x61\x62")
	if _, _, err := DecodePacket(mismatch, 4096); err != ErrLengthMismatch {
		t.Errorf("expected ErrLengthMismatch, got %v", err)
	}
}

func TestOIDFormatting(t *testing.T) {
	cntOID := CounterOID(12, 394357)
	if cntOID != "ingress_12.cnt.shard.394357" {
		t.Errorf("CounterOID = %s; want ingress_12.cnt.shard.394357", cntOID)
	}

	schOID := ScheduleOID("2026-09-21", 394357)
	if schOID != "day.2026-09-21.shard.394357" {
		t.Errorf("ScheduleOID = %s; want day.2026-09-21.shard.394357", schOID)
	}
}
