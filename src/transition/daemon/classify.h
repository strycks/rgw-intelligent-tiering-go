// Responsibility: Errno mapping and post-check decision table classification.
// Inputs/Outputs: Transition return code + pre/post snapshots -> final Outcome and error code.
// Ownership: Pure decision logic; no state or network operations.
// What it does NOT do: Does not execute post-checks, does not call Ceph SAL.

#ifndef RGW_TIER_TRANSITION_DAEMON_CLASSIFY_H_
#define RGW_TIER_TRANSITION_DAEMON_CLASSIFY_H_

#include <cstdint>
#include <string>
#include <string_view>

#include "protocol.h"

namespace rgw::tier::transition {

// Mirror of RGW error constants from rgw_common.h in Ceph Reef v18.2.5.
// Verified via static_assert in sal_backend.cc where rgw_common.h is included.
inline constexpr int kErrNoSuchBucket = 2002;
inline constexpr int kErrBusyResharding = 2300;

// Canonicalizes storage class name: empty string represents "STANDARD".
std::string canonical_storage_class(std::string_view sc);

// Maps errno (negative integer or positive RGW error code) to wire Outcome.
Outcome map_errno(int err_code) noexcept;

// Checks whether an errno represents a transient, retryable condition.
bool is_retryable(int err_code) noexcept;

struct DiscoveredSnapshot {
  uint64_t mtime_ns{0};
  uint64_t olh_epoch{0};
  uint64_t size{0};
  std::string storage_class;
  bool id_tag_real{false};
  bool is_current{false};
};

enum class PostHeadStatus : uint8_t {
  Read,                 // head was read (fields head_* are valid)
  MissingEntryPresent,  // head ENOENT, re-list still finds the exact data entry
  NullNoncurrent,       // null identity became non-current; head intentionally not read
};

struct PostCheckResult {
  bool found{false};  // true only when the exact index entry exists and the index fields below are filled
  int read_error{0};
  PostHeadStatus head_status{PostHeadStatus::Read};
  uint64_t index_mtime_ns{0};  // renamed from mtime_ns: source is the bucket index entry
  uint64_t head_mtime_ns{0};   // NEW: RGWObjState::mtime of the head read in post-check (0 unless head_status == Read)
  uint64_t olh_epoch{0};
  uint64_t size{0};
  std::string index_class;
  std::string head_class;
  bool id_tag_real{false};
  bool is_current{false};
};

struct ClassificationResult {
  Outcome outcome{Outcome::InternalError};
  int32_t error_code{0};
  std::string_view row;  // NEW: "1".."10" or "4b"; static literal
};

// Pure decision table implementing Section 9.3 of AGENTS_PLAN.
// Must be evaluated strictly in row order; first matching row determines the outcome.
ClassificationResult classify_transition(int r,
                                         const DiscoveredSnapshot& discovered,
                                         const PostCheckResult& post,
                                         std::string_view target_storage_class);

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_CLASSIFY_H_
