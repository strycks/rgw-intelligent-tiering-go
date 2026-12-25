// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for classify decision table, errno mapping, and return code classification.
// Inputs/Outputs: Runs test cases and returns 0 if all pass.
// Ownership: Test program.
// What it does NOT do: Does not make Ceph calls.
// Spec: docs/PLANS/transition-nopostcheck/PLAN_v1.md §4, §12.1, docs/PLANS/transition-nopostcheck/FIX_v2.md §3.1

#include "daemon/classify.h"
#include "tests/test_main.h"

#include <cerrno>
#include <iostream>

namespace rgw::tier::transition {

void test_errno_mapping() {
  ASSERT_EQ(static_cast<int>(map_errno(-ENOENT)), static_cast<int>(Outcome::NotFound));
  ASSERT_EQ(static_cast<int>(map_errno(-kErrNoSuchBucket)), static_cast<int>(Outcome::NotFound));
  ASSERT_EQ(static_cast<int>(map_errno(-EAGAIN)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-EBUSY)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-ETIMEDOUT)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-EINTR)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-ENOTCONN)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-ECONNREFUSED)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-ESHUTDOWN)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-kErrBusyResharding)), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(static_cast<int>(map_errno(-EINVAL)), static_cast<int>(Outcome::InternalError));
  ASSERT_EQ(static_cast<int>(map_errno(-ENOTSUP)), static_cast<int>(Outcome::Unsupported));
  ASSERT_EQ(static_cast<int>(map_errno(-EOPNOTSUPP)), static_cast<int>(Outcome::Unsupported));
  ASSERT_EQ(static_cast<int>(map_errno(-EACCES)), static_cast<int>(Outcome::InternalError));
  ASSERT_EQ(static_cast<int>(map_errno(-EPERM)), static_cast<int>(Outcome::InternalError));
  ASSERT_EQ(static_cast<int>(map_errno(-EIO)), static_cast<int>(Outcome::InternalError));
}

void test_U_NP_01() {
  std::cout << "U-NP-01: classify_native_result(0, true) -> COMPLETED, 0, Ok\n";
  auto res = classify_native_result(0, true);
  ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Completed));
  ASSERT_EQ(res.error_code, 0);
  ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Ok));
  ASSERT_EQ(native_decision_to_string(NativeDecision::Ok), "rc_ok");
}

void test_U_NP_02() {
  std::cout << "U-NP-02: classify_native_result(0, false) -> UNKNOWN, 0, OkUnfenced\n";
  auto res = classify_native_result(0, false);
  ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res.error_code, 0);
  ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::OkUnfenced));
  ASSERT_EQ(native_decision_to_string(NativeDecision::OkUnfenced), "rc_ok_unfenced");
}

void test_U_NP_03() {
  std::cout << "U-NP-03: -ECANCELED with id_tag_real true and false -> STALE, -125, Canceled\n";
  for (bool tag : {true, false}) {
    auto res = classify_native_result(-ECANCELED, tag);
    ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Stale));
    ASSERT_EQ(res.error_code, -125);
    ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Canceled));
    ASSERT_EQ(native_decision_to_string(res.decision), "rc_canceled");
  }
}

void test_U_NP_04() {
  std::cout << "U-NP-04: -ENOENT -> UNKNOWN, -2, Enoent; never NOT_FOUND\n";
  for (bool tag : {true, false}) {
    auto res = classify_native_result(-ENOENT, tag);
    ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Unknown));
    ASSERT_EQ(res.error_code, -2);
    ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Enoent));
    ASSERT_EQ(native_decision_to_string(res.decision), "rc_enoent");
    ASSERT_FALSE(res.outcome == Outcome::NotFound);
  }
}

void test_U_NP_05() {
  std::cout << "U-NP-05: retryable error codes -> RETRYABLE, r, Retryable\n";
  const int retryables[] = {-EAGAIN, -EBUSY, -ETIMEDOUT, -EINTR, -ENOTCONN, -ECONNREFUSED, -ESHUTDOWN, -2300};
  for (int r : retryables) {
    for (bool tag : {true, false}) {
      auto res = classify_native_result(r, tag);
      ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Retryable));
      ASSERT_EQ(res.error_code, r);
      ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Retryable));
      ASSERT_EQ(native_decision_to_string(res.decision), "rc_retryable");
    }
  }
}

void test_U_NP_06() {
  std::cout << "U-NP-06: unsupported and internal error codes -> UNSUPPORTED / INTERNAL_ERROR, r, rc_error\n";
  for (int r : {-ENOTSUP, -EOPNOTSUPP}) {
    for (bool tag : {true, false}) {
      auto res = classify_native_result(r, tag);
      ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Unsupported));
      ASSERT_EQ(res.error_code, r);
      ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Error));
      ASSERT_EQ(native_decision_to_string(res.decision), "rc_error");
    }
  }
  for (int r : {-EINVAL, -EACCES, -EIO, -2002, 5}) {
    for (bool tag : {true, false}) {
      auto res = classify_native_result(r, tag);
      ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::InternalError));
      ASSERT_EQ(res.error_code, r);
      ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Error));
      ASSERT_EQ(native_decision_to_string(res.decision), "rc_error");
    }
  }
}

void test_U_NP_07() {
  std::cout << "U-NP-07: normalize_index_read_error and never NOT_FOUND in classify_native_result\n";
  ASSERT_EQ(normalize_index_read_error(-ENOENT), -EAGAIN);
  ASSERT_EQ(normalize_index_read_error(0), 0);
  ASSERT_EQ(normalize_index_read_error(-EIO), -EIO);
  ASSERT_EQ(normalize_index_read_error(-EAGAIN), -EAGAIN);
  ASSERT_EQ(normalize_index_read_error(-2002), -2002);

  for (int r = -200; r <= 200; ++r) {
    for (bool tag : {true, false}) {
      auto res = classify_native_result(r, tag);
      ASSERT_FALSE(res.outcome == Outcome::NotFound);
    }
  }
  for (int r : {-2002, -2300}) {
    for (bool tag : {true, false}) {
      auto res = classify_native_result(r, tag);
      ASSERT_FALSE(res.outcome == Outcome::NotFound);
    }
  }
}

void test_U_NP_10() {
  std::cout << "U-NP-10: positive native codes are never retryable -> INTERNAL_ERROR, r, rc_error\n";
  const int retryables[] = {EINTR, EAGAIN, EBUSY, ENOTCONN, ESHUTDOWN, ETIMEDOUT, ECONNREFUSED, kErrBusyResharding};
  for (int r : retryables) {
    for (bool tag : {true, false}) {
      auto res = classify_native_result(r, tag);
      ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::InternalError));
      ASSERT_EQ(res.error_code, r);
      ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Error));
      ASSERT_EQ(native_decision_to_string(res.decision), "rc_error");
    }
    for (bool tag : {true, false}) {
      auto res = classify_native_result(-r, tag);
      ASSERT_EQ(static_cast<int>(res.outcome), static_cast<int>(Outcome::Retryable));
      ASSERT_EQ(res.error_code, -r);
      ASSERT_EQ(static_cast<int>(res.decision), static_cast<int>(NativeDecision::Retryable));
      ASSERT_EQ(native_decision_to_string(res.decision), "rc_retryable");
    }
  }
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting classify_test...\n";
  rgw::tier::transition::test_errno_mapping();
  rgw::tier::transition::test_U_NP_01();
  rgw::tier::transition::test_U_NP_02();
  rgw::tier::transition::test_U_NP_03();
  rgw::tier::transition::test_U_NP_04();
  rgw::tier::transition::test_U_NP_05();
  rgw::tier::transition::test_U_NP_06();
  rgw::tier::transition::test_U_NP_07();
  rgw::tier::transition::test_U_NP_10();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All classify tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
