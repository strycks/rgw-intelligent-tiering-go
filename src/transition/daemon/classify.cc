// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Implementation of errno mapping and native transition classification.
// Inputs/Outputs: Evaluates transition return code strictly in order.
// Ownership: Pure decision logic.
// What it does NOT do: Does not alter object state, does not perform I/O.
// Spec: docs/PLANS/transition-nopostcheck/PLAN_v1.md §4, docs/PLANS/transition-nopostcheck/FIX_v2.md §3.1

#include "classify.h"

#include <cerrno>

namespace rgw::tier::transition {

std::string canonical_storage_class(std::string_view sc) {
  if (sc.empty()) {
    return "STANDARD";
  }
  return std::string(sc);
}

Outcome map_errno(int err_code) noexcept {
  // Normalize positive error codes to negative if necessary
  int code = err_code > 0 ? -err_code : err_code;

  if (code == -ENOENT || code == -kErrNoSuchBucket) {
    return Outcome::NotFound;
  }
  if (code == -EAGAIN || code == -EBUSY || code == -ETIMEDOUT ||
      code == -EINTR || code == -ENOTCONN || code == -ECONNREFUSED ||
      code == -ESHUTDOWN || code == -kErrBusyResharding) {
    return Outcome::Retryable;
  }
  if (code == -EINVAL) {
    // Request parameters were already validated by the daemon;
    // an unexpected EINVAL from Ceph indicates internal misconfiguration.
    return Outcome::InternalError;
  }
  if (code == -ENOTSUP || code == -EOPNOTSUPP) {
    return Outcome::Unsupported;
  }
  if (code == -EACCES || code == -EPERM) {
    return Outcome::InternalError;
  }
  return Outcome::InternalError;
}

bool is_retryable(int err_code) noexcept {
  return map_errno(err_code) == Outcome::Retryable;
}

// Invariant: TNP1: COMPLETED after native call only when r == 0 AND pre-check observed real ID tag;
// r == 0 is valid proof of publication only because Ceph is patched with 0001 (guard TNP2).
NativeClassification classify_native_result(int r, bool id_tag_real) noexcept {
  // 1: r == 0 && id_tag_real -> COMPLETED, 0, rc_ok
  if (r == 0 && id_tag_real) {
    return {Outcome::Completed, 0, NativeDecision::Ok};
  }

  // 2: r == 0 && !id_tag_real -> UNKNOWN, 0, rc_ok_unfenced
  if (r == 0 && !id_tag_real) {
    return {Outcome::Unknown, 0, NativeDecision::OkUnfenced};
  }

  // 3: r == -ECANCELED -> STALE, -125, rc_canceled
  if (r == -ECANCELED) {
    return {Outcome::Stale, -ECANCELED, NativeDecision::Canceled};
  }

  // 4: r == -ENOENT -> UNKNOWN, -2, rc_enoent
  if (r == -ENOENT) {
    return {Outcome::Unknown, -ENOENT, NativeDecision::Enoent};
  }

  // 5: r < 0 && is_retryable(r) -> RETRYABLE, r, rc_retryable.
  // is_retryable() normalizes positive codes, so the sign check keeps r > 0 out of this row (row 7).
  if (r < 0 && is_retryable(r)) {
    return {Outcome::Retryable, r, NativeDecision::Retryable};
  }

  // 6: r == -ENOTSUP || r == -EOPNOTSUPP -> UNSUPPORTED, r, rc_error
  if (r == -ENOTSUP || r == -EOPNOTSUPP) {
    return {Outcome::Unsupported, r, NativeDecision::Error};
  }

  // 7: remaining (including r > 0) -> INTERNAL_ERROR, r, rc_error
  return {Outcome::InternalError, r, NativeDecision::Error};
}

std::string_view native_decision_to_string(NativeDecision d) noexcept {
  switch (d) {
    case NativeDecision::Ok:
      return "rc_ok";
    case NativeDecision::OkUnfenced:
      return "rc_ok_unfenced";
    case NativeDecision::Canceled:
      return "rc_canceled";
    case NativeDecision::Enoent:
      return "rc_enoent";
    case NativeDecision::Retryable:
      return "rc_retryable";
    case NativeDecision::Error:
      return "rc_error";
  }
  return "rc_error";
}

int normalize_index_read_error(int r) noexcept {
  if (r == -ENOENT) {
    return -EAGAIN;
  }
  return r;
}

}  // namespace rgw::tier::transition
