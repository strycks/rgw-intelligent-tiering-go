// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Serialization, deserialization, and validation of wire protocol v1.
// Inputs/Outputs: Byte vectors for outgoing frames, typed structs for incoming frames.
// Ownership: Pure utility implementation; no static mutable state.
// What it does NOT do: Does not send/receive over network, does not validate Ceph cluster state.

#include "protocol.h"

#include <cstring>
#include <stdexcept>

namespace rgw::tier::transition {

namespace {

uint16_t read_u16_be(const uint8_t* p) noexcept {
  return static_cast<uint16_t>((static_cast<uint16_t>(p[0]) << 8) |
                               static_cast<uint16_t>(p[1]));
}

uint32_t read_u32_be(const uint8_t* p) noexcept {
  return (static_cast<uint32_t>(p[0]) << 24) |
         (static_cast<uint32_t>(p[1]) << 16) |
         (static_cast<uint32_t>(p[2]) << 8) |
         static_cast<uint32_t>(p[3]);
}

uint64_t read_u64_be(const uint8_t* p) noexcept {
  return (static_cast<uint64_t>(p[0]) << 56) |
         (static_cast<uint64_t>(p[1]) << 48) |
         (static_cast<uint64_t>(p[2]) << 40) |
         (static_cast<uint64_t>(p[3]) << 32) |
         (static_cast<uint64_t>(p[4]) << 24) |
         (static_cast<uint64_t>(p[5]) << 16) |
         (static_cast<uint64_t>(p[6]) << 8) |
         static_cast<uint64_t>(p[7]);
}

void write_u16_be(uint16_t val, uint8_t* p) noexcept {
  p[0] = static_cast<uint8_t>((val >> 8) & 0xFF);
  p[1] = static_cast<uint8_t>(val & 0xFF);
}

void write_u32_be(uint32_t val, uint8_t* p) noexcept {
  p[0] = static_cast<uint8_t>((val >> 24) & 0xFF);
  p[1] = static_cast<uint8_t>((val >> 16) & 0xFF);
  p[2] = static_cast<uint8_t>((val >> 8) & 0xFF);
  p[3] = static_cast<uint8_t>(val & 0xFF);
}

void write_u64_be(uint64_t val, uint8_t* p) noexcept {
  p[0] = static_cast<uint8_t>((val >> 56) & 0xFF);
  p[1] = static_cast<uint8_t>((val >> 48) & 0xFF);
  p[2] = static_cast<uint8_t>((val >> 40) & 0xFF);
  p[3] = static_cast<uint8_t>((val >> 32) & 0xFF);
  p[4] = static_cast<uint8_t>((val >> 24) & 0xFF);
  p[5] = static_cast<uint8_t>((val >> 16) & 0xFF);
  p[6] = static_cast<uint8_t>((val >> 8) & 0xFF);
  p[7] = static_cast<uint8_t>(val & 0xFF);
}

void append_lp(std::vector<uint8_t>& buf, std::string_view s) {
  const auto len = static_cast<uint32_t>(s.size());
  const size_t prev = buf.size();
  buf.resize(prev + 4 + s.size());
  write_u32_be(len, buf.data() + prev);
  if (!s.empty()) {
    std::memcpy(buf.data() + prev + 4, s.data(), s.size());
  }
}

bool read_lp(const uint8_t* payload, size_t payload_len, size_t& offset,
             std::string& out, std::string* err_msg) {
  if (offset + 4 > payload_len) {
    if (err_msg) *err_msg = "insufficient bytes for length prefix";
    return false;
  }
  const uint32_t len = read_u32_be(payload + offset);
  offset += 4;
  if (offset + len > payload_len) {
    if (err_msg) *err_msg = "length prefix exceeds remaining payload slice";
    return false;
  }
  out.assign(reinterpret_cast<const char*>(payload + offset), len);
  offset += len;
  return true;
}

bool is_printable_ascii_no_space(std::string_view s) noexcept {
  for (const char c : s) {
    const auto uc = static_cast<unsigned char>(c);
    if (uc < 0x21 || uc > 0x7E) {
      return false;
    }
  }
  return true;
}

bool is_printable_ascii_with_space(std::string_view s) noexcept {
  for (const char c : s) {
    const auto uc = static_cast<unsigned char>(c);
    if (uc < 0x20 || uc > 0x7E) {
      return false;
    }
  }
  return true;
}

bool contains_nul_or_ff(std::string_view s) noexcept {
  for (const char c : s) {
    const auto uc = static_cast<unsigned char>(c);
    if (uc == 0x00 || uc == 0xFF) {
      return true;
    }
  }
  return false;
}

}  // namespace

const char* outcome_to_string(Outcome o) noexcept {
  switch (o) {
    case Outcome::Discovered:
      return "DISCOVERED";
    case Outcome::Completed:
      return "COMPLETED";
    case Outcome::AlreadyInTarget:
      return "ALREADY_IN_TARGET";
    case Outcome::Stale:
      return "STALE";
    case Outcome::NotFound:
      return "NOT_FOUND";
    case Outcome::Busy:
      return "BUSY";
    case Outcome::Overloaded:
      return "OVERLOADED";
    case Outcome::Retryable:
      return "RETRYABLE";
    case Outcome::Unknown:
      return "UNKNOWN";
    case Outcome::InvalidRequest:
      return "INVALID_REQUEST";
    case Outcome::Unsupported:
      return "UNSUPPORTED";
    case Outcome::InternalError:
      return "INTERNAL_ERROR";
    case Outcome::ShuttingDown:
      return "SHUTTING_DOWN";
  }
  return "INVALID_OUTCOME";
}

bool is_valid_outcome(uint8_t raw) noexcept {
  return raw >= 1 && raw <= 13;
}

const char* key_parse_error_to_string(KeyParseError err) noexcept {
  switch (err) {
    case KeyParseError::Ok:
      return "ok";
    case KeyParseError::EmptyKey:
      return "empty storage key";
    case KeyParseError::MultipleDelimiters:
      return "multiple 0xFF delimiters in storage key";
    case KeyParseError::EmptyObjectName:
      return "empty object name before 0xFF delimiter";
    case KeyParseError::EmptyVersionId:
      return "empty version ID after 0xFF delimiter";
    case KeyParseError::NullVersionIdForbidden:
      return "version ID cannot be 'null' when delimited with 0xFF";
    case KeyParseError::InvalidUtf8:
      return "object name is not valid UTF-8";
    case KeyParseError::ContainsNul:
      return "key contains embedded NUL byte";
  }
  return "unknown key parse error";
}

const char* decode_error_to_string(DecodeError err) noexcept {
  switch (err) {
    case DecodeError::Ok:
      return "ok";
    case DecodeError::Truncated:
      return "truncated frame";
    case DecodeError::InvalidMagic:
      return "invalid magic (expected RGWT)";
    case DecodeError::InvalidVersion:
      return "invalid wire version";
    case DecodeError::InvalidMsgType:
      return "invalid message type";
    case DecodeError::ReservedNonZero:
      return "reserved field is non-zero";
    case DecodeError::PayloadTooLarge:
      return "payload exceeds maximum permitted size";
    case DecodeError::InvalidField:
      return "field constraint violation";
    case DecodeError::TrailingBytes:
      return "trailing bytes after expected payload boundary";
  }
  return "unknown decode error";
}

// RFC 3629 UTF-8 validator without external dependencies.
// Rejects:
// - Overlong encodings (0xC0, 0xC1, etc.)
// - Surrogates (U+D800..U+DFFF, e.g. 0xED 0xA0..0xBF)
// - Out of range codepoints (> U+10FFFF, e.g. 0xF4 0x90..0xBF, 0xF5..0xFF)
bool is_valid_utf8(std::string_view s) noexcept {
  const auto* bytes = reinterpret_cast<const uint8_t*>(s.data());
  const size_t len = s.size();
  size_t i = 0;

  while (i < len) {
    const uint8_t b1 = bytes[i++];
    if (b1 <= 0x7F) {
      // 1-byte ASCII (0x00..0x7F)
      continue;
    }
    if (b1 >= 0xC2 && b1 <= 0xDF) {
      // 2-byte sequence
      if (i >= len) return false;
      const uint8_t b2 = bytes[i++];
      if ((b2 & 0xC0) != 0x80) return false;
    } else if (b1 == 0xE0) {
      // 3-byte sequence with overlong check
      if (i + 1 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      if (b2 < 0xA0 || b2 > 0xBF || (b3 & 0xC0) != 0x80) return false;
    } else if (b1 >= 0xE1 && b1 <= 0xEC) {
      // 3-byte regular sequence
      if (i + 1 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      if ((b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) return false;
    } else if (b1 == 0xED) {
      // 3-byte surrogate rejection (U+D800..U+DFFF)
      if (i + 1 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      if (b2 < 0x80 || b2 > 0x9F || (b3 & 0xC0) != 0x80) return false;
    } else if (b1 >= 0xEE && b1 <= 0xEF) {
      // 3-byte regular sequence
      if (i + 1 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      if ((b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) return false;
    } else if (b1 == 0xF0) {
      // 4-byte sequence with overlong check
      if (i + 2 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      const uint8_t b4 = bytes[i++];
      if (b2 < 0x90 || b2 > 0xBF || (b3 & 0xC0) != 0x80 || (b4 & 0xC0) != 0x80) return false;
    } else if (b1 >= 0xF1 && b1 <= 0xF3) {
      // 4-byte regular sequence
      if (i + 2 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      const uint8_t b4 = bytes[i++];
      if ((b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80 || (b4 & 0xC0) != 0x80) return false;
    } else if (b1 == 0xF4) {
      // 4-byte upper boundary check (max U+10FFFF)
      if (i + 2 >= len) return false;
      const uint8_t b2 = bytes[i++];
      const uint8_t b3 = bytes[i++];
      const uint8_t b4 = bytes[i++];
      if (b2 < 0x80 || b2 > 0x8F || (b3 & 0xC0) != 0x80 || (b4 & 0xC0) != 0x80) return false;
    } else {
      // Invalid leading byte (0xC0, 0xC1, 0xF5..0xFF)
      return false;
    }
  }
  return true;
}

// Splits storage key K into object_name and version instance.
//
// Invariant comment:
// 1. Raw 0xFF never appears anywhere in valid UTF-8 sequences (RFC 3629),
//    so splitting on 0xFF is strictly injective and avoids collisions between
//    unversioned keys and versioned keys.
// 2. The literal version ID "null" is strictly forbidden after 0xFF because Ingress
//    normalizes null-version and unversioned objects into storage key K without delimiter.
KeyParseError split_storage_key(std::string_view key, SplitKey* out) {
  if (key.empty()) {
    return KeyParseError::EmptyKey;
  }

  size_t count_ff = 0;
  size_t ff_pos = 0;
  for (size_t i = 0; i < key.size(); ++i) {
    if (static_cast<uint8_t>(key[i]) == 0xFF) {
      count_ff++;
      ff_pos = i;
    }
  }

  if (count_ff == 0) {
    if (key.find('\0') != std::string_view::npos) {
      return KeyParseError::ContainsNul;
    }
    if (!is_valid_utf8(key)) {
      return KeyParseError::InvalidUtf8;
    }
    if (out) {
      out->object_name.assign(key);
      out->instance.clear();
    }
    return KeyParseError::Ok;
  }

  if (count_ff == 1) {
    const std::string_view prefix = key.substr(0, ff_pos);
    const std::string_view suffix = key.substr(ff_pos + 1);

    if (prefix.empty()) {
      return KeyParseError::EmptyObjectName;
    }
    if (suffix.empty()) {
      return KeyParseError::EmptyVersionId;
    }
    if (suffix == "null") {
      return KeyParseError::NullVersionIdForbidden;
    }
    if (prefix.find('\0') != std::string_view::npos ||
        suffix.find('\0') != std::string_view::npos) {
      return KeyParseError::ContainsNul;
    }
    if (!is_valid_utf8(prefix)) {
      return KeyParseError::InvalidUtf8;
    }

    if (out) {
      out->object_name.assign(prefix);
      out->instance.assign(suffix);
    }
    return KeyParseError::Ok;
  }

  return KeyParseError::MultipleDelimiters;
}

std::string canonical_inflight_key(std::string_view tenant,
                                   std::string_view bucket_instance_id,
                                   std::string_view key) {
  std::string result;
  result.reserve(12 + tenant.size() + bucket_instance_id.size() + key.size());

  auto append_field = [&result](std::string_view field) {
    uint8_t len_bytes[4];
    write_u32_be(static_cast<uint32_t>(field.size()), len_bytes);
    result.append(reinterpret_cast<const char*>(len_bytes), 4);
    result.append(field);
  };

  append_field(tenant);
  append_field(bucket_instance_id);
  append_field(key);
  return result;
}

void encode_header(uint8_t msg_type, uint32_t payload_len, uint8_t* out) {
  std::memcpy(out, kMagic, 4);
  out[4] = kVersion;
  out[5] = msg_type;
  out[6] = 0x00;
  out[7] = 0x00;
  write_u32_be(payload_len, out + 8);
}

DecodeError decode_header(const uint8_t* data, size_t len, Header* out_hdr) {
  if (len < kHeaderLen) {
    return DecodeError::Truncated;
  }
  if (std::memcmp(data, kMagic, 4) != 0) {
    return DecodeError::InvalidMagic;
  }
  if (data[4] != kVersion) {
    return DecodeError::InvalidVersion;
  }
  const uint8_t msg_type = data[5];
  if (msg_type != kMsgTypeDiscover &&
      msg_type != kMsgTypeTransition &&
      msg_type != kMsgTypeResponse) {
    return DecodeError::InvalidMsgType;
  }
  const uint16_t reserved = read_u16_be(data + 6);
  if (reserved != 0) {
    return DecodeError::ReservedNonZero;
  }
  if (out_hdr) {
    std::memcpy(out_hdr->magic, data, 4);
    out_hdr->version = data[4];
    out_hdr->msg_type = msg_type;
    out_hdr->reserved = reserved;
    out_hdr->payload_len = read_u32_be(data + 8);
  }
  return DecodeError::Ok;
}

std::vector<uint8_t> encode_request(Op op, const Request& req) {
  // Validate constraints prior to encoding
  if (req.job_id.empty() || req.job_id.size() > 128 ||
      !is_printable_ascii_no_space(req.job_id)) {
    throw std::invalid_argument("invalid job_id");
  }
  if (req.tenant.size() > 256 || contains_nul_or_ff(req.tenant)) {
    throw std::invalid_argument("invalid tenant");
  }
  if (req.bucket_instance_id.empty() || req.bucket_instance_id.size() > 256 ||
      contains_nul_or_ff(req.bucket_instance_id)) {
    throw std::invalid_argument("invalid bucket_instance_id");
  }
  if (req.bucket_name.empty() || req.bucket_name.size() > 255 ||
      contains_nul_or_ff(req.bucket_name)) {
    throw std::invalid_argument("invalid bucket_name");
  }
  if (req.storage_key_K.empty() || req.storage_key_K.size() > 4096 ||
      split_storage_key(req.storage_key_K, nullptr) != KeyParseError::Ok) {
    throw std::invalid_argument("invalid storage_key_K");
  }

  if (op == Op::Discover) {
    if (!req.target_storage_class.empty()) {
      throw std::invalid_argument("discover request must have empty target_storage_class");
    }
    if ((req.request_flags & kReqFlagHasExpectedMtime) != 0 ||
        req.expected_mtime_ns != 0) {
      throw std::invalid_argument("discover request must not set expected_mtime_ns or flag");
    }
  } else if (op == Op::Transition) {
    if (req.target_storage_class.empty() ||
        req.target_storage_class.size() > 128 ||
        !is_printable_ascii_no_space(req.target_storage_class)) {
      throw std::invalid_argument("transition request has invalid target_storage_class");
    }
  } else {
    throw std::invalid_argument("unknown request op");
  }

  if ((req.request_flags & ~kReqFlagHasExpectedMtime) != 0) {
    throw std::invalid_argument("unknown request flags set");
  }
  if ((req.request_flags & kReqFlagHasExpectedMtime) == 0 &&
      req.expected_mtime_ns != 0) {
    throw std::invalid_argument("expected_mtime_ns must be zero when flag is unset");
  }

  std::vector<uint8_t> payload;
  payload.reserve(256);
  append_lp(payload, req.job_id);
  append_lp(payload, req.tenant);
  append_lp(payload, req.bucket_instance_id);
  append_lp(payload, req.bucket_name);
  append_lp(payload, req.storage_key_K);
  append_lp(payload, req.target_storage_class);
  payload.push_back(req.request_flags);

  const size_t prev_sz = payload.size();
  payload.resize(prev_sz + 8);
  write_u64_be(req.expected_mtime_ns, payload.data() + prev_sz);

  if (payload.size() > kMaxRequestPayload) {
    throw std::invalid_argument("request payload exceeds maximum limit");
  }

  std::vector<uint8_t> frame(kHeaderLen + payload.size());
  encode_header(static_cast<uint8_t>(op), static_cast<uint32_t>(payload.size()),
                frame.data());
  std::memcpy(frame.data() + kHeaderLen, payload.data(), payload.size());
  return frame;
}

DecodeError decode_request(const uint8_t* data, size_t len, Op* out_op,
                           Request* out_req, std::string* err_msg) {
  Header hdr;
  const DecodeError hdr_err = decode_header(data, len, &hdr);
  if (hdr_err != DecodeError::Ok) {
    if (err_msg) *err_msg = decode_error_to_string(hdr_err);
    return hdr_err;
  }

  if (hdr.msg_type != kMsgTypeDiscover && hdr.msg_type != kMsgTypeTransition) {
    if (err_msg) *err_msg = "invalid request message type";
    return DecodeError::InvalidMsgType;
  }
  if (hdr.payload_len > kMaxRequestPayload) {
    if (err_msg) *err_msg = "payload length exceeds kMaxRequestPayload";
    return DecodeError::PayloadTooLarge;
  }
  if (len < kHeaderLen + hdr.payload_len) {
    if (err_msg) *err_msg = "frame truncated; less than header payload_len";
    return DecodeError::Truncated;
  }
  if (len > kHeaderLen + hdr.payload_len) {
    if (err_msg) *err_msg = "trailing bytes after request payload";
    return DecodeError::TrailingBytes;
  }

  const uint8_t* payload = data + kHeaderLen;
  const size_t payload_len = hdr.payload_len;
  size_t offset = 0;

  Request req;
  if (!read_lp(payload, payload_len, offset, req.job_id, err_msg) ||
      !read_lp(payload, payload_len, offset, req.tenant, err_msg) ||
      !read_lp(payload, payload_len, offset, req.bucket_instance_id, err_msg) ||
      !read_lp(payload, payload_len, offset, req.bucket_name, err_msg) ||
      !read_lp(payload, payload_len, offset, req.storage_key_K, err_msg) ||
      !read_lp(payload, payload_len, offset, req.target_storage_class, err_msg)) {
    return DecodeError::InvalidField;
  }

  if (offset + 1 + 8 > payload_len) {
    if (err_msg) *err_msg = "insufficient bytes for flags and expected_mtime_ns";
    return DecodeError::Truncated;
  }

  req.request_flags = payload[offset++];
  req.expected_mtime_ns = read_u64_be(payload + offset);
  offset += 8;

  if (offset != payload_len) {
    if (err_msg) *err_msg = "unexpected trailing bytes inside payload";
    return DecodeError::TrailingBytes;
  }

  // Validate fields
  if (req.job_id.empty() || req.job_id.size() > 128 ||
      !is_printable_ascii_no_space(req.job_id)) {
    if (err_msg) *err_msg = "invalid job_id";
    return DecodeError::InvalidField;
  }
  if (req.tenant.size() > 256 || contains_nul_or_ff(req.tenant)) {
    if (err_msg) *err_msg = "invalid tenant";
    return DecodeError::InvalidField;
  }
  if (req.bucket_instance_id.empty() || req.bucket_instance_id.size() > 256 ||
      contains_nul_or_ff(req.bucket_instance_id)) {
    if (err_msg) *err_msg = "invalid bucket_instance_id";
    return DecodeError::InvalidField;
  }
  if (req.bucket_name.empty() || req.bucket_name.size() > 255 ||
      contains_nul_or_ff(req.bucket_name)) {
    if (err_msg) *err_msg = "invalid bucket_name";
    return DecodeError::InvalidField;
  }
  const KeyParseError kerr = split_storage_key(req.storage_key_K, nullptr);
  if (req.storage_key_K.empty() || req.storage_key_K.size() > 4096 ||
      kerr != KeyParseError::Ok) {
    if (err_msg) *err_msg = key_parse_error_to_string(kerr);
    return DecodeError::InvalidField;
  }

  const auto op = static_cast<Op>(hdr.msg_type);
  if (op == Op::Discover) {
    if (!req.target_storage_class.empty()) {
      if (err_msg) *err_msg = "discover request target_storage_class must be empty";
      return DecodeError::InvalidField;
    }
    if ((req.request_flags & kReqFlagHasExpectedMtime) != 0 ||
        req.expected_mtime_ns != 0) {
      if (err_msg) *err_msg = "discover request must not set expected_mtime_ns";
      return DecodeError::InvalidField;
    }
  } else {
    if (req.target_storage_class.empty() ||
        req.target_storage_class.size() > 128 ||
        !is_printable_ascii_no_space(req.target_storage_class)) {
      if (err_msg) *err_msg = "transition request has invalid target_storage_class";
      return DecodeError::InvalidField;
    }
  }

  if ((req.request_flags & ~kReqFlagHasExpectedMtime) != 0) {
    if (err_msg) *err_msg = "reserved request flags set";
    return DecodeError::InvalidField;
  }
  if ((req.request_flags & kReqFlagHasExpectedMtime) == 0 &&
      req.expected_mtime_ns != 0) {
    if (err_msg) *err_msg = "expected_mtime_ns must be 0 when flag is unset";
    return DecodeError::InvalidField;
  }

  if (out_op) *out_op = op;
  if (out_req) *out_req = std::move(req);
  return DecodeError::Ok;
}

std::vector<uint8_t> encode_response(const Response& resp) {
  const auto raw_outcome = static_cast<uint8_t>(resp.outcome);
  if (!is_valid_outcome(raw_outcome)) {
    throw std::invalid_argument("invalid response outcome");
  }
  if ((resp.snapshot_flags & ~0x07) != 0) {
    throw std::invalid_argument("reserved snapshot flags set");
  }
  if ((resp.snapshot_flags & kSnapshotPresent) == 0) {
    if (resp.mtime_ns != 0 || resp.olh_epoch != 0 || resp.size != 0 ||
        !resp.storage_class.empty()) {
      throw std::invalid_argument("snapshot fields must be zero/empty when SNAPSHOT_PRESENT is unset");
    }
  }
  if (!resp.job_id.empty() &&
      (resp.job_id.size() > 128 || !is_printable_ascii_no_space(resp.job_id))) {
    throw std::invalid_argument("invalid response job_id");
  }
  if (resp.message.size() > 512 || !is_printable_ascii_with_space(resp.message)) {
    throw std::invalid_argument("invalid response message");
  }

  std::vector<uint8_t> payload;
  payload.resize(40);
  payload[0] = raw_outcome;
  payload[1] = resp.snapshot_flags;
  write_u16_be(0, payload.data() + 2);
  write_u32_be(static_cast<uint32_t>(resp.error_code), payload.data() + 4);
  write_u64_be(resp.mtime_ns, payload.data() + 8);
  write_u64_be(resp.olh_epoch, payload.data() + 16);
  write_u64_be(resp.size, payload.data() + 24);
  write_u64_be(resp.duration_us, payload.data() + 32);

  append_lp(payload, resp.storage_class);
  append_lp(payload, resp.job_id);
  append_lp(payload, resp.message);

  if (payload.size() > kMaxResponsePayload) {
    throw std::invalid_argument("response payload exceeds kMaxResponsePayload");
  }

  std::vector<uint8_t> frame(kHeaderLen + payload.size());
  encode_header(kMsgTypeResponse, static_cast<uint32_t>(payload.size()),
                frame.data());
  std::memcpy(frame.data() + kHeaderLen, payload.data(), payload.size());
  return frame;
}

DecodeError decode_response(const uint8_t* data, size_t len, Response* out_resp,
                            std::string* err_msg) {
  Header hdr;
  const DecodeError hdr_err = decode_header(data, len, &hdr);
  if (hdr_err != DecodeError::Ok) {
    if (err_msg) *err_msg = decode_error_to_string(hdr_err);
    return hdr_err;
  }

  if (hdr.msg_type != kMsgTypeResponse) {
    if (err_msg) *err_msg = "invalid response message type";
    return DecodeError::InvalidMsgType;
  }
  if (hdr.payload_len > kMaxResponsePayload) {
    if (err_msg) *err_msg = "response payload exceeds kMaxResponsePayload";
    return DecodeError::PayloadTooLarge;
  }
  if (len < kHeaderLen + hdr.payload_len) {
    if (err_msg) *err_msg = "frame truncated; less than header payload_len";
    return DecodeError::Truncated;
  }
  if (len > kHeaderLen + hdr.payload_len) {
    if (err_msg) *err_msg = "trailing bytes after response payload";
    return DecodeError::TrailingBytes;
  }

  const uint8_t* payload = data + kHeaderLen;
  const size_t payload_len = hdr.payload_len;

  if (payload_len < 40) {
    if (err_msg) *err_msg = "response payload shorter than fixed 40 bytes";
    return DecodeError::Truncated;
  }

  const uint8_t raw_outcome = payload[0];
  if (!is_valid_outcome(raw_outcome)) {
    if (err_msg) *err_msg = "invalid response outcome";
    return DecodeError::InvalidField;
  }

  Response resp;
  resp.outcome = static_cast<Outcome>(raw_outcome);
  resp.snapshot_flags = payload[1];
  resp.reserved = read_u16_be(payload + 2);
  if (resp.reserved != 0) {
    if (err_msg) *err_msg = "reserved field is non-zero";
    return DecodeError::ReservedNonZero;
  }

  resp.error_code = static_cast<int32_t>(read_u32_be(payload + 4));
  resp.mtime_ns = read_u64_be(payload + 8);
  resp.olh_epoch = read_u64_be(payload + 16);
  resp.size = read_u64_be(payload + 24);
  resp.duration_us = read_u64_be(payload + 32);

  size_t offset = 40;
  if (!read_lp(payload, payload_len, offset, resp.storage_class, err_msg) ||
      !read_lp(payload, payload_len, offset, resp.job_id, err_msg) ||
      !read_lp(payload, payload_len, offset, resp.message, err_msg)) {
    return DecodeError::InvalidField;
  }

  if (offset != payload_len) {
    if (err_msg) *err_msg = "unexpected trailing bytes inside response payload";
    return DecodeError::TrailingBytes;
  }

  if ((resp.snapshot_flags & ~0x07) != 0) {
    if (err_msg) *err_msg = "reserved snapshot flags set";
    return DecodeError::InvalidField;
  }
  if ((resp.snapshot_flags & kSnapshotPresent) == 0) {
    if (resp.mtime_ns != 0 || resp.olh_epoch != 0 || resp.size != 0 ||
        !resp.storage_class.empty()) {
      if (err_msg) *err_msg = "snapshot fields must be 0 when SNAPSHOT_PRESENT is unset";
      return DecodeError::InvalidField;
    }
  }
  if (!resp.job_id.empty() &&
      (resp.job_id.size() > 128 || !is_printable_ascii_no_space(resp.job_id))) {
    if (err_msg) *err_msg = "invalid response job_id";
    return DecodeError::InvalidField;
  }
  if (resp.message.size() > 512 || !is_printable_ascii_with_space(resp.message)) {
    if (err_msg) *err_msg = "invalid response message";
    return DecodeError::InvalidField;
  }

  if (out_resp) *out_resp = std::move(resp);
  return DecodeError::Ok;
}

}  // namespace rgw::tier::transition
