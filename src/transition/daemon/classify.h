// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Errno mapping and native transition classification without post-check.
// Inputs/Outputs: Transition return code + id_tag_real flag -> final Outcome, error code, and decision.
// Ownership: Pure decision logic; no state or network operations.
// What it does NOT do: Does not execute post-checks, does not call Ceph SAL.
// Spec: docs/PLANS/transition-nopostcheck/PLAN_v1.md §4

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

// Classification of the native transition return code (PLAN_v1 §4). No post-check.
enum class NativeDecision : uint8_t { Ok, OkUnfenced, Canceled, Enoent, Retryable, Error };

struct NativeClassification {
  Outcome outcome{Outcome::InternalError};
  int32_t error_code{0};
  NativeDecision decision{NativeDecision::Error};
};

NativeClassification classify_native_result(int r, bool id_tag_real) noexcept;

std::string_view native_decision_to_string(NativeDecision d) noexcept;

// -ENOENT from an index listing I/O error (shard object missing) becomes -EAGAIN (TNP4); other values unchanged.
int normalize_index_read_error(int r) noexcept;

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_CLASSIFY_H_
