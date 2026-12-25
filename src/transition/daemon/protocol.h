// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Header and payload codecs, limits, storage key splitting, and wire enums.
// Inputs/Outputs: Encodes/decodes wire protocol v1 frames to/from byte buffers.
// Ownership: Pure utility module; no global state, no memory ownership outside return values.
// What it does NOT do: Does not perform I/O, does not interact with Ceph SAL, does not manage sockets.

#ifndef RGW_TIER_TRANSITION_DAEMON_PROTOCOL_H_
#define RGW_TIER_TRANSITION_DAEMON_PROTOCOL_H_

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace rgw::tier::transition {

// Wire protocol constants
inline constexpr uint8_t kMagic[4] = {'R', 'G', 'W', 'T'};
inline constexpr uint8_t kVersion = 0x01;

inline constexpr uint8_t kMsgTypeDiscover = 0x01;
inline constexpr uint8_t kMsgTypeTransition = 0x02;
inline constexpr uint8_t kMsgTypeResponse = 0x81;

inline constexpr size_t kHeaderLen = 12;
inline constexpr size_t kMaxRequestPayload = 8192;
inline constexpr size_t kMaxResponsePayload = 4096;

// Request flags
inline constexpr uint8_t kReqFlagHasExpectedMtime = 0x01;

// Snapshot flags
inline constexpr uint8_t kSnapshotPresent = 0x01;
inline constexpr uint8_t kSnapshotIdTagReal = 0x02;
inline constexpr uint8_t kSnapshotIsCurrent = 0x04;

enum class Op : uint8_t {
  Discover = 0x01,
  Transition = 0x02,
};

enum class Outcome : uint8_t {
  Discovered = 1,
  Completed = 2,
  AlreadyInTarget = 3,
  Stale = 4,
  NotFound = 5,
  Busy = 6,
  Overloaded = 7,
  Retryable = 8,
  Unknown = 9,
  InvalidRequest = 10,
  Unsupported = 11,
  InternalError = 12,
  ShuttingDown = 13,
};

const char* outcome_to_string(Outcome o) noexcept;
bool is_valid_outcome(uint8_t raw) noexcept;

struct Header {
  uint8_t magic[4];
  uint8_t version;
  uint8_t msg_type;
  uint16_t reserved;
  uint32_t payload_len;
};

struct Request {
  std::string job_id;
  std::string tenant;
  std::string bucket_instance_id;
  std::string bucket_name;
  std::string storage_key_K;
  std::string target_storage_class;
  uint8_t request_flags{0};
  uint64_t expected_mtime_ns{0};
};

struct Response {
  Outcome outcome{Outcome::InternalError};
  uint8_t snapshot_flags{0};
  uint16_t reserved{0};
  int32_t error_code{0};
  uint64_t mtime_ns{0};
  uint64_t olh_epoch{0};
  uint64_t size{0};
  uint64_t duration_us{0};
  std::string storage_class;
  std::string job_id;
  std::string message;
};

enum class KeyParseError {
  Ok,
  EmptyKey,
  MultipleDelimiters,
  EmptyObjectName,
  EmptyVersionId,
  NullVersionIdForbidden,
  InvalidUtf8,
  ContainsNul,
};

const char* key_parse_error_to_string(KeyParseError err) noexcept;

struct SplitKey {
  std::string object_name;
  std::string instance;
};

// Validates whether bytes represent valid UTF-8 according to RFC 3629.
// Rejects overlong encodings, surrogates (U+D800..U+DFFF), and codepoints > U+10FFFF.
bool is_valid_utf8(std::string_view s) noexcept;

// Splits storage key K into object_name and instance according to Section 5.1.
// - Count 0xFF == 0: object_name = K, instance = ""
// - Count 0xFF == 1: object_name = prefix before 0xFF, version_id = suffix after 0xFF
//   (Rejects if version_id == "null", or if prefix/suffix is empty)
// - Count 0xFF > 1: Rejected as invalid
KeyParseError split_storage_key(std::string_view key, SplitKey* out);

// Encodes canonical length-prefixed in-flight key (tenant, bucket_instance_id, K).
std::string canonical_inflight_key(std::string_view tenant,
                                   std::string_view bucket_instance_id,
                                   std::string_view key);

enum class DecodeError {
  Ok,
  Truncated,
  InvalidMagic,
  InvalidVersion,
  InvalidMsgType,
  ReservedNonZero,
  PayloadTooLarge,
  InvalidField,
  TrailingBytes,
};

const char* decode_error_to_string(DecodeError err) noexcept;

// Encodes a 12-byte header into out.
void encode_header(uint8_t msg_type, uint32_t payload_len, uint8_t* out);

// Decodes a 12-byte header.
DecodeError decode_header(const uint8_t* data, size_t len, Header* out_hdr);

// Encodes a request frame (12-byte header + payload).
std::vector<uint8_t> encode_request(Op op, const Request& req);

// Decodes a request frame.
DecodeError decode_request(const uint8_t* data, size_t len, Op* out_op,
                           Request* out_req, std::string* err_msg);

// Encodes a response frame (12-byte header + payload).
std::vector<uint8_t> encode_response(const Response& resp);

// Decodes a response frame.
DecodeError decode_response(const uint8_t* data, size_t len, Response* out_resp,
                            std::string* err_msg);

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_PROTOCOL_H_
