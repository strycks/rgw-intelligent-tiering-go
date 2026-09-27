// Responsibility: Implementation of errno mapping and post-check decision table classification.
// Inputs/Outputs: Evaluates transition return code and snapshots strictly in order.
// Ownership: Pure decision logic.
// What it does NOT do: Does not alter object state, does not perform I/O.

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

// Evaluates Section 9.3 decision table strictly in row order.
//
// Invariant comments:
// - Row 1: -ECANCELED arrives only from checks prior to final publication
//   (mtime equality check or head read ID tag comparison). Late final compound
//   writes return 0 under Reef v18.2.5, so they do not hit Row 1.
// - Row 4: index_mtime_ns mismatch indicates that the object was modified concurrently.
//   Either the final publication was fenced (leaving the new generation untouched),
//   or the old generation committed and was then overwritten. Both cases are STALE.
// - Row 4b: Index and head are read via two separate I/O operations. Head mtime differing
//   from discovered may be due to: (a) concurrent PUT between the two reads; (b) asynchronous
//   index completion lagging behind head; (c) head resolved to a different version.
//   None of these prove the observed generation reached the target at the time the head
//   was read. UNKNOWN is selected instead of STALE so the caller revalidates: if the object
//   was truly overwritten, the subsequent attempt encounters STALE at pre-check. If (c),
//   repeating UNKNOWN surfaces the issue rather than silently resetting state.
//   Post-check does NOT fence a PUT that occurs after the head read.
// - Row 5: COMPLETED now requires that both index and head match the discovered generation
//   and both reside in the target storage class. Even if r < 0 (network/timeout error after
//   the OSD applied the compound final publication), post-check confirms publication.
// - Row 7: r == 0 without post-check confirmation represents the ambiguous
//   SUCCESS_OR_LATE_STALE state from Reef; r == 0 alone NEVER produces COMPLETED.
ClassificationResult classify_transition(int r,
                                         const DiscoveredSnapshot& discovered,
                                         const PostCheckResult& post,
                                         std::string_view target_storage_class) {
  const std::string canonical_target = canonical_storage_class(target_storage_class);

  // Row 1: r == -ECANCELED -> STALE (-125)
  if (r == -ECANCELED) {
    return {Outcome::Stale, -ECANCELED, "1"};
  }

  // Row 2: post.read_error != 0 -> UNKNOWN
  if (post.read_error != 0) {
    return {Outcome::Unknown, post.read_error, "2"};
  }

  // Row 3: !post.found -> NOT_FOUND
  if (!post.found) {
    return {Outcome::NotFound, r < 0 ? r : -ENOENT, "3"};
  }

  // Row 3b: post.head_status == MissingEntryPresent -> UNKNOWN
  // Invariant comment: A head miss while the bucket index still contains the exact data entry
  // does not prove the identity was deleted (a delete marker on current version causes follow-OLH
  // to return -ENOENT, or async index completion may lag). Return UNKNOWN so the caller revalidates;
  // subsequent attempts will return NOT_FOUND if index confirms removal, or UNSUPPORTED if null
  // became non-current.
  if (post.head_status == PostHeadStatus::MissingEntryPresent) {
    return {Outcome::Unknown, r < 0 ? r : -ENOENT, "3b"};
  }

  // Row 3c: post.head_status == NullNoncurrent -> UNKNOWN
  // Invariant comment: Null identity became non-current during transition; its own head cannot be read
  // under Reef without following OLH, so COMPLETED cannot be verified. We must NOT return NOT_FOUND
  // because the null version is still alive.
  //
  // Invariant comment: Rows 3b and 3c precede Row 4 because missing head evidence must prevent
  // treating matching index mtimes as confirmation.
  if (post.head_status == PostHeadStatus::NullNoncurrent) {
    return {Outcome::Unknown, r, "3c"};
  }

  // Row 4: post.index_mtime_ns != discovered.mtime_ns -> STALE (-125)
  if (post.index_mtime_ns != discovered.mtime_ns) {
    return {Outcome::Stale, -ECANCELED, "4"};
  }

  // Row 4b: post.head_mtime_ns != discovered.mtime_ns -> UNKNOWN
  if (post.head_mtime_ns != discovered.mtime_ns) {
    return {Outcome::Unknown, r, "4b"};
  }

  // Canonicalize post classes
  const std::string post_index_class = canonical_storage_class(post.index_class);
  const std::string post_head_class = canonical_storage_class(post.head_class);

  // Row 5: index_class == target && head_class == target -> COMPLETED
  if (post_index_class == canonical_target && post_head_class == canonical_target) {
    return {Outcome::Completed, r, "5"};
  }

  // Row 6: index_class != head_class -> UNKNOWN
  if (post_index_class != post_head_class) {
    return {Outcome::Unknown, r, "6"};
  }

  // Row 7: r == 0 but post-check not in target -> UNKNOWN (ambiguous late stale)
  if (r == 0) {
    return {Outcome::Unknown, 0, "7"};
  }

  // Row 8: native transition returned -ENOENT, yet the post-check (rows 3..3c) proved the exact
  // entry and its head still exist with the discovered generation, and the object is not at the
  // target. ENOENT here is not evidence that the identity is gone (D2): it can come from a data
  // RADOS object that disappeared while the logical object survived (see FIX_v3 §7). Return
  // UNKNOWN so the caller revalidates; NOT_FOUND after a native call only comes from row 3.
  if (r == -ENOENT) {
    return {Outcome::Unknown, -ENOENT, "8"};
  }

  // Row 9: is_retryable(r) -> RETRYABLE
  if (is_retryable(r)) {
    return {Outcome::Retryable, r, "9"};
  }

  // Row 10: remaining -> INTERNAL_ERROR
  return {Outcome::InternalError, r, "10"};
}

}  // namespace rgw::tier::transition
