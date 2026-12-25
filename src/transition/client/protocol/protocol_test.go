// SPDX-License-Identifier: LGPL-2.1-or-later

// Tests for Go protocol codecs matching daemon/protocol.h and protocol.md.
package protocol

import (
	"bytes"
	"encoding/hex"
	"testing"
)

// Golden vectors copied verbatim from protocol.md Section 5.
const (
	goldenV1Hex = "524757540102000000000038000000056a6f622d310000000000000003622e3100000002626b000000097265706f7274ff563100000004434f4c440118d486e0e701ca4a"
	goldenV2Hex = "524757540101000000000046000000056a6f622d320000000774656e616e74310000000a7a6f6e652e3132332e3400000004646f63730000000b74c3a0692d6c69e1bb877500000000000000000000000000"
	goldenV3Hex = "52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000"
	goldenV4Hex = "52475754018100000000004e04030000ffffff8318d486e40ae47f620000000000000000000000000000100000000000000004b0000000085354414e44415244000000056a6f622d310000000d6d74696d65206368616e676564"
)

func TestGoldenV1(t *testing.T) {
	expectedBytes, err := hex.DecodeString(goldenV1Hex)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}

	expectedMtime := uint64(1789203252479380042)
	k, err := StorageKey("report", "V1")
	if err != nil {
		t.Fatalf("StorageKey: %v", err)
	}

	req := Request{
		JobID:              "job-1",
		Tenant:             "",
		BucketInstanceID:   "b.1",
		BucketName:         "bk",
		Key:                k,
		TargetStorageClass: "COLD",
		ExpectedMtimeNs:    &expectedMtime,
	}

	encoded, err := EncodeRequest(OpTransition, req)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	if !bytes.Equal(encoded, expectedBytes) {
		t.Errorf("V1 encode mismatch:\nGot:  %s\nWant: %s", hex.EncodeToString(encoded), goldenV1Hex)
	}
}

func TestGoldenV2(t *testing.T) {
	expectedBytes, err := hex.DecodeString(goldenV2Hex)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}

	k, err := StorageKey("tài-liệu", "")
	if err != nil {
		t.Fatalf("StorageKey: %v", err)
	}

	req := Request{
		JobID:              "job-2",
		Tenant:             "tenant1",
		BucketInstanceID:   "zone.123.4",
		BucketName:         "docs",
		Key:                k,
		TargetStorageClass: "",
		ExpectedMtimeNs:    nil,
	}

	encoded, err := EncodeRequest(OpDiscover, req)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	if !bytes.Equal(encoded, expectedBytes) {
		t.Errorf("V2 encode mismatch:\nGot:  %s\nWant: %s", hex.EncodeToString(encoded), goldenV2Hex)
	}
}

func TestGoldenV3(t *testing.T) {
	frame, err := hex.DecodeString(goldenV3Hex)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}

	resp, err := DecodeResponse(frame)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}

	if resp.Outcome != OutcomeCompleted {
		t.Errorf("outcome = %v, want COMPLETED", resp.Outcome)
	}
	if resp.SnapshotFlags != 0x07 {
		t.Errorf("snapshot_flags = %d, want 7", resp.SnapshotFlags)
	}
	if resp.ErrorCode != 0 {
		t.Errorf("error_code = %d, want 0", resp.ErrorCode)
	}
	if resp.MtimeNs != 1789203252479380042 {
		t.Errorf("mtime_ns = %d", resp.MtimeNs)
	}
	if resp.Size != 1048576 {
		t.Errorf("size = %d", resp.Size)
	}
	if resp.DurationUs != 2500000 {
		t.Errorf("duration_us = %d", resp.DurationUs)
	}
	if resp.StorageClass != "COLD" {
		t.Errorf("storage_class = %s, want COLD", resp.StorageClass)
	}
	if resp.JobID != "job-1" {
		t.Errorf("job_id = %s, want job-1", resp.JobID)
	}
}

func TestGoldenV4(t *testing.T) {
	frame, err := hex.DecodeString(goldenV4Hex)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}

	resp, err := DecodeResponse(frame)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}

	if resp.Outcome != OutcomeStale {
		t.Errorf("outcome = %v, want STALE", resp.Outcome)
	}
	if resp.SnapshotFlags != 0x03 {
		t.Errorf("snapshot_flags = %d, want 3", resp.SnapshotFlags)
	}
	if resp.ErrorCode != -125 {
		t.Errorf("error_code = %d, want -125", resp.ErrorCode)
	}
	if resp.MtimeNs != 1789203265966341986 {
		t.Errorf("mtime_ns = %d", resp.MtimeNs)
	}
	if resp.Size != 4096 {
		t.Errorf("size = %d", resp.Size)
	}
	if resp.DurationUs != 1200 {
		t.Errorf("duration_us = %d", resp.DurationUs)
	}
	if resp.StorageClass != "STANDARD" {
		t.Errorf("storage_class = %s, want STANDARD", resp.StorageClass)
	}
	if resp.JobID != "job-1" {
		t.Errorf("job_id = %s, want job-1", resp.JobID)
	}
	if resp.Message != "mtime changed" {
		t.Errorf("message = %s, want 'mtime changed'", resp.Message)
	}
}

func TestStorageKey(t *testing.T) {
	// Unversioned
	k1, err := StorageKey("report", "")
	if err != nil || string(k1) != "report" {
		t.Errorf("unversioned StorageKey error: %v, got %s", err, string(k1))
	}

	// Null version normalized
	k2, err := StorageKey("report", "null")
	if err != nil || string(k2) != "report" {
		t.Errorf("null StorageKey error: %v, got %s", err, string(k2))
	}

	// Versioned
	k3, err := StorageKey("report", "v1")
	if err != nil || !bytes.Equal(k3, []byte("report\xffv1")) {
		t.Errorf("versioned StorageKey error: %v, got %s", err, string(k3))
	}

	// Vietnamese UTF-8
	k4, err := StorageKey("tài-liệu", "v2")
	if err != nil || !bytes.Equal(k4, []byte("tài-liệu\xffv2")) {
		t.Errorf("UTF-8 StorageKey error: %v", err)
	}

	// Negatives
	if _, err := StorageKey("", "v1"); err == nil {
		t.Error("expected error on empty objectName")
	}
	if _, err := StorageKey("report\xffbad", "v1"); err == nil {
		t.Error("expected error on objectName containing 0xFF")
	}
	if _, err := StorageKey("report", "v\xff1"); err == nil {
		t.Error("expected error on versionID containing 0xFF")
	}
	if _, err := StorageKey("rep\x00ort", "v1"); err == nil {
		t.Error("expected error on objectName containing NUL")
	}
	if _, err := StorageKey("\xc3\x28", "v1"); err == nil {
		t.Error("expected error on invalid UTF-8 objectName")
	}
}

func TestRequestNegatives(t *testing.T) {
	validKey, _ := StorageKey("obj", "")
	baseReq := Request{
		JobID:              "job-1",
		Tenant:             "t1",
		BucketInstanceID:   "b.1",
		BucketName:         "bk",
		Key:                validKey,
		TargetStorageClass: "COLD",
	}

	// Empty job_id
	r := baseReq
	r.JobID = ""
	if _, err := EncodeRequest(OpTransition, r); err == nil {
		t.Error("expected error on empty job_id")
	}

	// Job ID with spaces
	r = baseReq
	r.JobID = "job 1"
	if _, err := EncodeRequest(OpTransition, r); err == nil {
		t.Error("expected error on job_id with spaces")
	}

	// Empty bucket_instance_id
	r = baseReq
	r.BucketInstanceID = ""
	if _, err := EncodeRequest(OpTransition, r); err == nil {
		t.Error("expected error on empty bucket_instance_id")
	}

	// Tenant containing NUL
	r = baseReq
	r.Tenant = "t\x00enant"
	if _, err := EncodeRequest(OpTransition, r); err == nil {
		t.Error("expected error on tenant with NUL")
	}

	// Bucket name containing 0xFF
	r = baseReq
	r.BucketName = "b\xffk"
	if _, err := EncodeRequest(OpTransition, r); err == nil {
		t.Error("expected error on bucket_name with 0xFF")
	}

	// Discover with non-empty target_storage_class
	r = baseReq
	r.TargetStorageClass = "COLD"
	if _, err := EncodeRequest(OpDiscover, r); err == nil {
		t.Error("expected error on Discover with target storage class")
	}

	// Discover with expected_mtime
	r = baseReq
	r.TargetStorageClass = ""
	mtime := uint64(12345)
	r.ExpectedMtimeNs = &mtime
	if _, err := EncodeRequest(OpDiscover, r); err == nil {
		t.Error("expected error on Discover with expected mtime")
	}

	// Transition with empty target_storage_class
	r = baseReq
	r.TargetStorageClass = ""
	if _, err := EncodeRequest(OpTransition, r); err == nil {
		t.Error("expected error on Transition with empty target storage class")
	}
}

func TestResponseNegatives(t *testing.T) {
	frame, err := hex.DecodeString(goldenV3Hex)
	if err != nil {
		t.Fatal(err)
	}

	// Outcome 0 invalid
	badOutcome := append([]byte(nil), frame...)
	badOutcome[12] = 0
	if _, err := DecodeResponse(badOutcome); err == nil {
		t.Error("expected error on outcome 0")
	}

	// Outcome 14 invalid
	badOutcome[12] = 14
	if _, err := DecodeResponse(badOutcome); err == nil {
		t.Error("expected error on outcome 14")
	}

	// Reserved snapshot flags set
	badFlags := append([]byte(nil), frame...)
	badFlags[13] = 0x08
	if _, err := DecodeResponse(badFlags); err == nil {
		t.Error("expected error on reserved snapshot flags")
	}

	// Frame truncated
	if _, err := DecodeResponse(frame[:len(frame)-5]); err == nil {
		t.Error("expected error on truncated frame")
	}

	// Trailing bytes
	withTrailing := append(append([]byte(nil), frame...), 0xEE)
	if _, err := DecodeResponse(withTrailing); err == nil {
		t.Error("expected error on trailing bytes")
	}
}

func TestU_TPB_01(t *testing.T) {
	if ErrorCodeNoSuchBucket != -2002 {
		t.Fatalf("expected ErrorCodeNoSuchBucket == -2002, got %d", ErrorCodeNoSuchBucket)
	}

	tests := []struct {
		name      string
		outcome   Outcome
		errorCode int32
		want      bool
	}{
		{"(NOT_FOUND, -2002)", OutcomeNotFound, -2002, true},
		{"(NOT_FOUND, -2)", OutcomeNotFound, -2, false},
		{"(DISCOVERED, -2002)", OutcomeDiscovered, -2002, false},
		{"(UNKNOWN, -2002)", OutcomeUnknown, -2002, false},
	}

	for _, tc := range tests {
		resp := Response{
			Outcome:   tc.outcome,
			ErrorCode: tc.errorCode,
		}
		if got := resp.IsBucketNotFound(); got != tc.want {
			t.Errorf("IsBucketNotFound for %s = %v; want %v", tc.name, got, tc.want)
		}
	}
}
