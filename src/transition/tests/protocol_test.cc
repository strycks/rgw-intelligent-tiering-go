// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for protocol encoding, decoding, golden vectors, bounds, and K splitting.
// Inputs/Outputs: Runs test cases and returns 0 if all pass or non-zero on failure.
// Ownership: Test program.
// What it does NOT do: Does not test network communication or Ceph storage.

#include "daemon/protocol.h"
#include "tests/test_main.h"

#include <algorithm>
#include <iomanip>
#include <sstream>
#include <vector>

namespace rgw::tier::transition {

namespace {

std::vector<uint8_t> hex_to_bytes(std::string_view hex) {
  std::vector<uint8_t> bytes;
  bytes.reserve(hex.size() / 2);
  for (size_t i = 0; i < hex.size(); i += 2) {
    const std::string byte_str(hex.substr(i, 2));
    const auto val = static_cast<uint8_t>(std::stoul(byte_str, nullptr, 16));
    bytes.push_back(val);
  }
  return bytes;
}

std::string bytes_to_hex(const std::vector<uint8_t>& bytes) {
  std::ostringstream oss;
  for (const uint8_t b : bytes) {
    oss << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(b);
  }
  return oss.str();
}

}  // namespace

void test_golden_v1() {
  // Vector V1: TRANSITION request
  // Refer to protocol.md Section 5.1
  const std::string expected_hex =
      "524757540102000000000038000000056a6f622d310000000000000003622e3100000002626b000000097265706f7274ff563100000004434f4c440118d486e0e701ca4a";
  const std::vector<uint8_t> expected_bytes = hex_to_bytes(expected_hex);

  Request req;
  req.job_id = "job-1";
  req.tenant = "";
  req.bucket_instance_id = "b.1";
  req.bucket_name = "bk";
  req.storage_key_K = std::string("report\xffV1", 9);
  req.target_storage_class = "COLD";
  req.request_flags = kReqFlagHasExpectedMtime;
  req.expected_mtime_ns = 1789203252479380042ULL;

  // Encode check
  const std::vector<uint8_t> encoded = encode_request(Op::Transition, req);
  ASSERT_EQ(bytes_to_hex(encoded), expected_hex);
  ASSERT_EQ(encoded.size(), expected_bytes.size());

  // Decode check
  Op decoded_op;
  Request decoded_req;
  std::string err_msg;
  const DecodeError dec_err = decode_request(
      expected_bytes.data(), expected_bytes.size(), &decoded_op, &decoded_req, &err_msg);
  ASSERT_EQ(static_cast<int>(dec_err), static_cast<int>(DecodeError::Ok));
  ASSERT_EQ(static_cast<int>(decoded_op), static_cast<int>(Op::Transition));
  ASSERT_EQ(decoded_req.job_id, "job-1");
  ASSERT_EQ(decoded_req.tenant, "");
  ASSERT_EQ(decoded_req.bucket_instance_id, "b.1");
  ASSERT_EQ(decoded_req.bucket_name, "bk");
  ASSERT_EQ(decoded_req.storage_key_K, std::string("report\xffV1", 9));
  ASSERT_EQ(decoded_req.target_storage_class, "COLD");
  ASSERT_EQ(decoded_req.request_flags, kReqFlagHasExpectedMtime);
  ASSERT_EQ(decoded_req.expected_mtime_ns, 1789203252479380042ULL);
}

void test_golden_v2() {
  // Vector V2: DISCOVER request
  // Refer to protocol.md Section 5.2
  const std::string expected_hex =
      "524757540101000000000046000000056a6f622d320000000774656e616e74310000000a7a6f6e652e3132332e3400000004646f63730000000b74c3a0692d6c69e1bb877500000000000000000000000000";
  const std::vector<uint8_t> expected_bytes = hex_to_bytes(expected_hex);

  Request req;
  req.job_id = "job-2";
  req.tenant = "tenant1";
  req.bucket_instance_id = "zone.123.4";
  req.bucket_name = "docs";
  req.storage_key_K = "tài-liệu";
  req.target_storage_class = "";
  req.request_flags = 0;
  req.expected_mtime_ns = 0;

  // Encode check
  const std::vector<uint8_t> encoded = encode_request(Op::Discover, req);
  ASSERT_EQ(bytes_to_hex(encoded), expected_hex);
  ASSERT_EQ(encoded.size(), expected_bytes.size());

  // Decode check
  Op decoded_op;
  Request decoded_req;
  std::string err_msg;
  const DecodeError dec_err = decode_request(
      expected_bytes.data(), expected_bytes.size(), &decoded_op, &decoded_req, &err_msg);
  ASSERT_EQ(static_cast<int>(dec_err), static_cast<int>(DecodeError::Ok));
  ASSERT_EQ(static_cast<int>(decoded_op), static_cast<int>(Op::Discover));
  ASSERT_EQ(decoded_req.job_id, "job-2");
  ASSERT_EQ(decoded_req.tenant, "tenant1");
  ASSERT_EQ(decoded_req.bucket_instance_id, "zone.123.4");
  ASSERT_EQ(decoded_req.bucket_name, "docs");
  ASSERT_EQ(decoded_req.storage_key_K, "tài-liệu");
  ASSERT_EQ(decoded_req.target_storage_class, "");
  ASSERT_EQ(decoded_req.request_flags, 0);
  ASSERT_EQ(decoded_req.expected_mtime_ns, 0ULL);
}

void test_golden_v3() {
  // Vector V3: Response COMPLETED
  // Refer to protocol.md Section 5.3
  const std::string expected_hex =
      "52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000";
  const std::vector<uint8_t> expected_bytes = hex_to_bytes(expected_hex);

  Response resp;
  resp.outcome = Outcome::Completed;
  resp.snapshot_flags = kSnapshotPresent | kSnapshotIdTagReal | kSnapshotIsCurrent;
  resp.reserved = 0;
  resp.error_code = 0;
  resp.mtime_ns = 1789203252479380042ULL;
  resp.olh_epoch = 0;
  resp.size = 1048576ULL;
  resp.duration_us = 2500000ULL;
  resp.storage_class = "COLD";
  resp.job_id = "job-1";
  resp.message = "";

  // Encode check
  const std::vector<uint8_t> encoded = encode_response(resp);
  ASSERT_EQ(bytes_to_hex(encoded), expected_hex);
  ASSERT_EQ(encoded.size(), expected_bytes.size());

  // Decode check
  Response decoded_resp;
  std::string err_msg;
  const DecodeError dec_err = decode_response(
      expected_bytes.data(), expected_bytes.size(), &decoded_resp, &err_msg);
  ASSERT_EQ(static_cast<int>(dec_err), static_cast<int>(DecodeError::Ok));
  ASSERT_EQ(static_cast<int>(decoded_resp.outcome), static_cast<int>(Outcome::Completed));
  ASSERT_EQ(decoded_resp.snapshot_flags, 0x07);
  ASSERT_EQ(decoded_resp.error_code, 0);
  ASSERT_EQ(decoded_resp.mtime_ns, 1789203252479380042ULL);
  ASSERT_EQ(decoded_resp.olh_epoch, 0ULL);
  ASSERT_EQ(decoded_resp.size, 1048576ULL);
  ASSERT_EQ(decoded_resp.duration_us, 2500000ULL);
  ASSERT_EQ(decoded_resp.storage_class, "COLD");
  ASSERT_EQ(decoded_resp.job_id, "job-1");
  ASSERT_EQ(decoded_resp.message, "");
}

void test_golden_v4() {
  // Vector V4: Response STALE
  // Refer to protocol.md Section 5.4
  const std::string expected_hex =
      "52475754018100000000004e04030000ffffff8318d486e40ae47f620000000000000000000000000000100000000000000004b0000000085354414e44415244000000056a6f622d310000000d6d74696d65206368616e676564";
  const std::vector<uint8_t> expected_bytes = hex_to_bytes(expected_hex);

  Response resp;
  resp.outcome = Outcome::Stale;
  resp.snapshot_flags = kSnapshotPresent | kSnapshotIdTagReal;
  resp.reserved = 0;
  resp.error_code = -125;
  resp.mtime_ns = 1789203265966341986ULL;
  resp.olh_epoch = 0;
  resp.size = 4096ULL;
  resp.duration_us = 1200ULL;
  resp.storage_class = "STANDARD";
  resp.job_id = "job-1";
  resp.message = "mtime changed";

  // Encode check
  const std::vector<uint8_t> encoded = encode_response(resp);
  ASSERT_EQ(bytes_to_hex(encoded), expected_hex);
  ASSERT_EQ(encoded.size(), expected_bytes.size());

  // Decode check
  Response decoded_resp;
  std::string err_msg;
  const DecodeError dec_err = decode_response(
      expected_bytes.data(), expected_bytes.size(), &decoded_resp, &err_msg);
  ASSERT_EQ(static_cast<int>(dec_err), static_cast<int>(DecodeError::Ok));
  ASSERT_EQ(static_cast<int>(decoded_resp.outcome), static_cast<int>(Outcome::Stale));
  ASSERT_EQ(decoded_resp.snapshot_flags, 0x03);
  ASSERT_EQ(decoded_resp.error_code, -125);
  ASSERT_EQ(decoded_resp.mtime_ns, 1789203265966341986ULL);
  ASSERT_EQ(decoded_resp.olh_epoch, 0ULL);
  ASSERT_EQ(decoded_resp.size, 4096ULL);
  ASSERT_EQ(decoded_resp.duration_us, 1200ULL);
  ASSERT_EQ(decoded_resp.storage_class, "STANDARD");
  ASSERT_EQ(decoded_resp.job_id, "job-1");
  ASSERT_EQ(decoded_resp.message, "mtime changed");
}

void test_utf8_validation() {
  ASSERT_TRUE(is_valid_utf8("hello"));
  ASSERT_TRUE(is_valid_utf8("tài-liệu"));
  // 4-byte emoji U+1F600: f0 9f 98 80
  const std::string emoji("\xf0\x9f\x98\x80", 4);
  ASSERT_TRUE(is_valid_utf8(emoji));

  // Overlong 2-byte: c0 af
  ASSERT_FALSE(is_valid_utf8("\xc0\xaf"));
  // Overlong 3-byte: e0 80 af
  ASSERT_FALSE(is_valid_utf8("\xe0\x80\xaf"));
  // Surrogate: ed a0 80 (U+D800)
  ASSERT_FALSE(is_valid_utf8("\xed\xa0\x80"));
  // Out of range: f4 90 80 80 (> U+10FFFF)
  ASSERT_FALSE(is_valid_utf8("\xf4\x90\x80\x80"));
  // Leading byte 0xF5
  ASSERT_FALSE(is_valid_utf8("\xf5\x80\x80\x80"));
  // Truncated multi-byte
  ASSERT_FALSE(is_valid_utf8("\xc3"));
}

void test_split_storage_key() {
  SplitKey out;

  // Unversioned
  ASSERT_EQ(static_cast<int>(split_storage_key("report", &out)),
            static_cast<int>(KeyParseError::Ok));
  ASSERT_EQ(out.object_name, "report");
  ASSERT_EQ(out.instance, "");

  // Versioned
  ASSERT_EQ(static_cast<int>(split_storage_key(std::string("report\xffv1", 9), &out)),
            static_cast<int>(KeyParseError::Ok));
  ASSERT_EQ(out.object_name, "report");
  ASSERT_EQ(out.instance, "v1");

  // UTF-8 object name with version
  ASSERT_EQ(static_cast<int>(split_storage_key(std::string("tài-liệu\xffv2", 14), &out)),
            static_cast<int>(KeyParseError::Ok));
  ASSERT_EQ(out.object_name, "tài-liệu");
  ASSERT_EQ(out.instance, "v2");

  // Negative: empty key
  ASSERT_EQ(static_cast<int>(split_storage_key("", &out)),
            static_cast<int>(KeyParseError::EmptyKey));

  // Negative: empty prefix before 0xFF
  ASSERT_EQ(static_cast<int>(split_storage_key("\xffv1", &out)),
            static_cast<int>(KeyParseError::EmptyObjectName));

  // Negative: empty suffix after 0xFF
  ASSERT_EQ(static_cast<int>(split_storage_key("a\xff", &out)),
            static_cast<int>(KeyParseError::EmptyVersionId));

  // Negative: "null" suffix forbidden
  ASSERT_EQ(static_cast<int>(split_storage_key("a\xffnull", &out)),
            static_cast<int>(KeyParseError::NullVersionIdForbidden));

  // Negative: multiple 0xFF
  ASSERT_EQ(static_cast<int>(split_storage_key("a\xff" "b\xff" "c", &out)),
            static_cast<int>(KeyParseError::MultipleDelimiters));

  // Negative: invalid UTF-8 object name (0xC3 0x28)
  ASSERT_EQ(static_cast<int>(split_storage_key("\xc3\x28", &out)),
            static_cast<int>(KeyParseError::InvalidUtf8));

  // Negative: NUL byte in unversioned key
  ASSERT_EQ(static_cast<int>(split_storage_key(std::string("a\0b", 3), &out)),
            static_cast<int>(KeyParseError::ContainsNul));

  // Negative: NUL byte in version suffix
  ASSERT_EQ(static_cast<int>(split_storage_key(std::string("a\xffv\0x", 5), &out)),
            static_cast<int>(KeyParseError::ContainsNul));
}

void test_canonical_inflight_key() {
  const std::string k1 = canonical_inflight_key("a.b", "c", "key");
  const std::string k2 = canonical_inflight_key("a", "b.c", "key");
  // Due to length-prefixing, distinct (tenant, bucket_id) pairs must not collide
  ASSERT_NE(k1, k2);
}

void test_header_and_request_negatives() {
  // Base valid V1 bytes
  const std::string v1_hex =
      "524757540102000000000038000000056a6f622d310000000000000003622e3100000002626b000000097265706f7274ff563100000004434f4c440118d486e0e701ca4a";
  const std::vector<uint8_t> base = hex_to_bytes(v1_hex);

  Op op;
  Request req;
  std::string err;

  // Invalid magic (RGWA instead of RGWT)
  auto bad_magic = base;
  bad_magic[3] = 'A';
  ASSERT_EQ(static_cast<int>(decode_request(bad_magic.data(), bad_magic.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::InvalidMagic));

  // Invalid wire version (0x02 instead of 0x01)
  auto bad_ver = base;
  bad_ver[4] = 0x02;
  ASSERT_EQ(static_cast<int>(decode_request(bad_ver.data(), bad_ver.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::InvalidVersion));

  // Reserved non-zero
  auto bad_res = base;
  bad_res[6] = 0x01;
  ASSERT_EQ(static_cast<int>(decode_request(bad_res.data(), bad_res.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::ReservedNonZero));

  // Invalid msg_type 0x03
  auto bad_msg = base;
  bad_msg[5] = 0x03;
  ASSERT_EQ(static_cast<int>(decode_request(bad_msg.data(), bad_msg.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::InvalidMsgType));

  // Request using 0x81 (response type)
  auto bad_req_msg = base;
  bad_req_msg[5] = 0x81;
  ASSERT_EQ(static_cast<int>(decode_request(bad_req_msg.data(), bad_req_msg.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::InvalidMsgType));

  // Payload len > 8192
  auto big_payload = base;
  big_payload[10] = 0x20;
  big_payload[11] = 0x01;  // 8193
  ASSERT_EQ(static_cast<int>(decode_request(big_payload.data(), big_payload.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::PayloadTooLarge));

  // Frame truncated (fewer bytes than header payload_len)
  ASSERT_EQ(static_cast<int>(decode_request(base.data(), base.size() - 5, &op, &req, &err)),
            static_cast<int>(DecodeError::Truncated));

  // Frame with trailing bytes
  auto trailing = base;
  trailing.push_back(0xAA);
  ASSERT_EQ(static_cast<int>(decode_request(trailing.data(), trailing.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::TrailingBytes));

  // LP length exceeds remaining bytes
  auto bad_lp = base;
  bad_lp[12] = 0x00;
  bad_lp[13] = 0x00;
  bad_lp[14] = 0x01;
  bad_lp[15] = 0x00;  // 256 bytes for job_id, but payload has only 56 bytes
  ASSERT_EQ(static_cast<int>(decode_request(bad_lp.data(), bad_lp.size(), &op, &req, &err)),
            static_cast<int>(DecodeError::InvalidField));
}

void test_request_semantic_negatives() {
  Request base_req;
  base_req.job_id = "job-1";
  base_req.tenant = "tenant1";
  base_req.bucket_instance_id = "b.1";
  base_req.bucket_name = "bk";
  base_req.storage_key_K = "obj1";
  base_req.target_storage_class = "COLD";
  base_req.request_flags = 0;
  base_req.expected_mtime_ns = 0;

  // Empty job_id
  auto r = base_req;
  r.job_id = "";
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Job ID with spaces
  r = base_req;
  r.job_id = "job 1";
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Job ID with DEL 0x7F
  r = base_req;
  r.job_id = std::string("job\x7f", 4);
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Job ID > 128 bytes
  r = base_req;
  r.job_id = std::string(129, 'x');
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Empty bucket_instance_id
  r = base_req;
  r.bucket_instance_id = "";
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Tenant with NUL
  r = base_req;
  r.tenant = std::string("ten\0ant", 7);
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Bucket name with 0xFF
  r = base_req;
  r.bucket_name = std::string("buck\xff" "et", 7);
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Discover with non-empty target_storage_class
  r = base_req;
  r.target_storage_class = "COLD";
  ASSERT_THROW(encode_request(Op::Discover, r), std::invalid_argument);

  // Discover with expected_mtime flag set
  r = base_req;
  r.target_storage_class = "";
  r.request_flags = kReqFlagHasExpectedMtime;
  r.expected_mtime_ns = 12345;
  ASSERT_THROW(encode_request(Op::Discover, r), std::invalid_argument);

  // Transition with empty target_storage_class
  r = base_req;
  r.target_storage_class = "";
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Request flags bit 1 set
  r = base_req;
  r.request_flags = 0x02;
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);

  // Expected mtime flag unset but expected_mtime_ns != 0
  r = base_req;
  r.request_flags = 0x00;
  r.expected_mtime_ns = 9999;
  ASSERT_THROW(encode_request(Op::Transition, r), std::invalid_argument);
}

void test_response_negatives() {
  Response base_resp;
  base_resp.outcome = Outcome::Completed;
  base_resp.snapshot_flags = kSnapshotPresent;
  base_resp.reserved = 0;
  base_resp.error_code = 0;
  base_resp.mtime_ns = 1000;
  base_resp.olh_epoch = 1;
  base_resp.size = 100;
  base_resp.duration_us = 50;
  base_resp.storage_class = "COLD";
  base_resp.job_id = "job-1";
  base_resp.message = "ok";

  // Outcome 0 invalid
  auto resp = base_resp;
  resp.outcome = static_cast<Outcome>(0);
  ASSERT_THROW(encode_response(resp), std::invalid_argument);

  // Outcome 14 invalid
  resp = base_resp;
  resp.outcome = static_cast<Outcome>(14);
  ASSERT_THROW(encode_response(resp), std::invalid_argument);

  // Snapshot flags bit 3 set
  resp = base_resp;
  resp.snapshot_flags = 0x08;
  ASSERT_THROW(encode_response(resp), std::invalid_argument);

  // SNAPSHOT_PRESENT unset but mtime != 0
  resp = base_resp;
  resp.snapshot_flags = 0x00;
  resp.mtime_ns = 1000;
  resp.olh_epoch = 0;
  resp.size = 0;
  resp.storage_class = "";
  ASSERT_THROW(encode_response(resp), std::invalid_argument);

  // Decode check for invalid outcome
  const std::string v3_hex =
      "52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000";
  auto bad_outcome_bytes = hex_to_bytes(v3_hex);
  bad_outcome_bytes[12] = 0;  // outcome = 0
  Response d_resp;
  std::string err;
  ASSERT_EQ(static_cast<int>(decode_response(bad_outcome_bytes.data(), bad_outcome_bytes.size(), &d_resp, &err)),
            static_cast<int>(DecodeError::InvalidField));

  bad_outcome_bytes[12] = 14;  // outcome = 14
  ASSERT_EQ(static_cast<int>(decode_response(bad_outcome_bytes.data(), bad_outcome_bytes.size(), &d_resp, &err)),
            static_cast<int>(DecodeError::InvalidField));
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting protocol_test...\n";
  rgw::tier::transition::test_golden_v1();
  rgw::tier::transition::test_golden_v2();
  rgw::tier::transition::test_golden_v3();
  rgw::tier::transition::test_golden_v4();
  rgw::tier::transition::test_utf8_validation();
  rgw::tier::transition::test_split_storage_key();
  rgw::tier::transition::test_canonical_inflight_key();
  rgw::tier::transition::test_header_and_request_negatives();
  rgw::tier::transition::test_request_semantic_negatives();
  rgw::tier::transition::test_response_negatives();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All protocol tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
