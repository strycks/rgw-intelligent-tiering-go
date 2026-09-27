// Responsibility: Unit tests for classify decision table and errno mapping.
// Inputs/Outputs: Runs test cases and returns 0 if all pass.
// Ownership: Test program.
// What it does NOT do: Does not make Ceph calls.

#include "daemon/classify.h"
#include "tests/test_main.h"

#include <cerrno>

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

void test_classify_rows() {
  DiscoveredSnapshot disc;
  disc.mtime_ns = 1000;
  disc.olh_epoch = 1;
  disc.size = 1024;
  disc.storage_class = "STANDARD";
  disc.id_tag_real = true;
  disc.is_current = true;

  PostCheckResult post_ok;
  post_ok.found = true;
  post_ok.read_error = 0;
  post_ok.index_mtime_ns = 1000;
  post_ok.head_mtime_ns = 1000;
  post_ok.olh_epoch = 1;
  post_ok.size = 1024;
  post_ok.index_class = "COLD";
  post_ok.head_class = "COLD";
  post_ok.id_tag_real = true;
  post_ok.is_current = true;

  // Row 1: r == -ECANCELED -> STALE, -125 (even if post-check appears at target)
  auto res1 = classify_transition(-ECANCELED, disc, post_ok, "COLD");
  ASSERT_EQ(static_cast<int>(res1.outcome), static_cast<int>(Outcome::Stale));
  ASSERT_EQ(res1.error_code, -ECANCELED);
  ASSERT_EQ(std::string(res1.row), "1");

  // Row 2: post.read_error != 0 -> UNKNOWN
  PostCheckResult post_err = post_ok;
  post_err.read_error = -EIO;
  auto res2 = classify_transition(0, disc, post_err, "COLD");
  ASSERT_EQ(static_cast<int>(res2.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res2.error_code, -EIO);
  ASSERT_EQ(std::string(res2.row), "2");

  // Row 3: !post.found -> NOT_FOUND
  PostCheckResult post_notfound = post_ok;
  post_notfound.found = false;
  auto res3 = classify_transition(0, disc, post_notfound, "COLD");
  ASSERT_EQ(static_cast<int>(res3.outcome), static_cast<int>(Outcome::NotFound));
  ASSERT_EQ(res3.error_code, -ENOENT);
  ASSERT_EQ(std::string(res3.row), "3");

  // Row 4: index mtime mismatch -> STALE
  PostCheckResult post_mtime_diff = post_ok;
  post_mtime_diff.index_mtime_ns = 2000;
  auto res4 = classify_transition(0, disc, post_mtime_diff, "COLD");
  ASSERT_EQ(static_cast<int>(res4.outcome), static_cast<int>(Outcome::Stale));
  ASSERT_EQ(res4.error_code, -ECANCELED);
  ASSERT_EQ(std::string(res4.row), "4");

  // Row 5: index and head match target -> COMPLETED (with r == 0)
  auto res5a = classify_transition(0, disc, post_ok, "COLD");
  ASSERT_EQ(static_cast<int>(res5a.outcome), static_cast<int>(Outcome::Completed));
  ASSERT_EQ(res5a.error_code, 0);
  ASSERT_EQ(std::string(res5a.row), "5");

  // Row 5 with r < 0 (e.g. -ETIMEDOUT after final write committed) -> COMPLETED
  auto res5b = classify_transition(-ETIMEDOUT, disc, post_ok, "COLD");
  ASSERT_EQ(static_cast<int>(res5b.outcome), static_cast<int>(Outcome::Completed));
  ASSERT_EQ(res5b.error_code, -ETIMEDOUT);
  ASSERT_EQ(std::string(res5b.row), "5");

  // Row 6: index_class != head_class -> UNKNOWN
  PostCheckResult post_split = post_ok;
  post_split.index_class = "COLD";
  post_split.head_class = "STANDARD";
  auto res6 = classify_transition(0, disc, post_split, "COLD");
  ASSERT_EQ(static_cast<int>(res6.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res6.error_code, 0);
  ASSERT_EQ(std::string(res6.row), "6");

  // Row 7: r == 0 but not in target -> UNKNOWN
  PostCheckResult post_not_target = post_ok;
  post_not_target.index_class = "STANDARD";
  post_not_target.head_class = "STANDARD";
  auto res7 = classify_transition(0, disc, post_not_target, "COLD");
  ASSERT_EQ(static_cast<int>(res7.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res7.error_code, 0);
  ASSERT_EQ(std::string(res7.row), "7");

  // Row 8: r == -ENOENT -> UNKNOWN (-ENOENT)
  auto res8 = classify_transition(-ENOENT, disc, post_not_target, "COLD");
  ASSERT_EQ(static_cast<int>(res8.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res8.error_code, -ENOENT);
  ASSERT_EQ(std::string(res8.row), "8");

  // Row 9: is_retryable -> RETRYABLE
  auto res9 = classify_transition(-EBUSY, disc, post_not_target, "COLD");
  ASSERT_EQ(static_cast<int>(res9.outcome), static_cast<int>(Outcome::Retryable));
  ASSERT_EQ(res9.error_code, -EBUSY);
  ASSERT_EQ(std::string(res9.row), "9");

  // Row 10: remaining -> INTERNAL_ERROR
  auto res10 = classify_transition(-EIO, disc, post_not_target, "COLD");
  ASSERT_EQ(static_cast<int>(res10.outcome), static_cast<int>(Outcome::InternalError));
  ASSERT_EQ(res10.error_code, -EIO);
  ASSERT_EQ(std::string(res10.row), "10");
}

void test_classify_fix01_row4b() {
  DiscoveredSnapshot disc;
  disc.mtime_ns = 1000;
  disc.olh_epoch = 1;
  disc.size = 1024;
  disc.storage_class = "STANDARD";
  disc.id_tag_real = true;
  disc.is_current = true;

  PostCheckResult post;
  post.found = true;
  post.read_error = 0;
  post.index_mtime_ns = 1000;  // Matches discovered
  post.head_mtime_ns = 2000;   // G2: differs from discovered
  post.olh_epoch = 1;
  post.size = 1024;
  post.index_class = "COLD";
  post.head_class = "COLD";
  post.id_tag_real = true;
  post.is_current = true;

  // 4b-core (case FIX-01): r=0; index mtime=G1=discovered; head mtime=G2; index=head=target -> UNKNOWN, row 4b, error 0
  auto r_core = classify_transition(0, disc, post, "COLD");
  ASSERT_EQ(static_cast<int>(r_core.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_core.error_code, 0);
  ASSERT_EQ(std::string(r_core.row), "4b");

  // 4b with r<0: r=-ETIMEDOUT -> UNKNOWN, row 4b, error -110
  auto r_timeout = classify_transition(-ETIMEDOUT, disc, post, "COLD");
  ASSERT_EQ(static_cast<int>(r_timeout.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_timeout.error_code, -ETIMEDOUT);
  ASSERT_EQ(std::string(r_timeout.row), "4b");

  // 4b head has a different class: index=target, head=STANDARD, head mtime G2 -> UNKNOWN, row 4b (prior to row 6)
  PostCheckResult post_diff_class = post;
  post_diff_class.head_class = "STANDARD";
  auto r_diff_class = classify_transition(0, disc, post_diff_class, "COLD");
  ASSERT_EQ(static_cast<int>(r_diff_class.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_diff_class.error_code, 0);
  ASSERT_EQ(std::string(r_diff_class.row), "4b");

  // Priority 1 > 4b: r=-ECANCELED, head mtime G2 -> STALE, row 1
  auto r_p1 = classify_transition(-ECANCELED, disc, post, "COLD");
  ASSERT_EQ(static_cast<int>(r_p1.outcome), static_cast<int>(Outcome::Stale));
  ASSERT_EQ(r_p1.error_code, -ECANCELED);
  ASSERT_EQ(std::string(r_p1.row), "1");

  // Priority 2 > 4b: read_error=-EIO, head mtime G2 -> UNKNOWN, row 2, error -5
  PostCheckResult post_p2 = post;
  post_p2.read_error = -EIO;
  auto r_p2 = classify_transition(0, disc, post_p2, "COLD");
  ASSERT_EQ(static_cast<int>(r_p2.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_p2.error_code, -EIO);
  ASSERT_EQ(std::string(r_p2.row), "2");

  // Priority 3 > 4b: found=false -> NOT_FOUND, row 3
  PostCheckResult post_p3 = post;
  post_p3.found = false;
  auto r_p3 = classify_transition(0, disc, post_p3, "COLD");
  ASSERT_EQ(static_cast<int>(r_p3.outcome), static_cast<int>(Outcome::NotFound));
  ASSERT_EQ(r_p3.error_code, -ENOENT);
  ASSERT_EQ(std::string(r_p3.row), "3");

  // Priority 4 > 4b: index mtime G2, head mtime G3 -> STALE, row 4
  PostCheckResult post_p4 = post;
  post_p4.index_mtime_ns = 2000;
  post_p4.head_mtime_ns = 3000;
  auto r_p4 = classify_transition(0, disc, post_p4, "COLD");
  ASSERT_EQ(static_cast<int>(r_p4.outcome), static_cast<int>(Outcome::Stale));
  ASSERT_EQ(r_p4.error_code, -ECANCELED);
  ASSERT_EQ(std::string(r_p4.row), "4");

  // Large mtime (> 2^53): G1 = 1789203252479380042, head = G1 + 1 -> row 4b
  disc.mtime_ns = 1789203252479380042ULL;
  post.index_mtime_ns = 1789203252479380042ULL;
  post.head_mtime_ns = 1789203252479380043ULL;
  auto r_large = classify_transition(0, disc, post, "COLD");
  ASSERT_EQ(static_cast<int>(r_large.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_large.error_code, 0);
  ASSERT_EQ(std::string(r_large.row), "4b");
}

void test_classify_fix02_rows_3b_3c() {
  DiscoveredSnapshot disc;
  disc.mtime_ns = 1000;
  disc.olh_epoch = 1;
  disc.size = 1024;
  disc.storage_class = "STANDARD";
  disc.id_tag_real = true;
  disc.is_current = true;

  PostCheckResult post_3b;
  post_3b.found = true;
  post_3b.read_error = 0;
  post_3b.head_status = PostHeadStatus::MissingEntryPresent;
  post_3b.index_mtime_ns = 1000;
  post_3b.head_mtime_ns = 0;
  post_3b.olh_epoch = 1;
  post_3b.size = 1024;
  post_3b.index_class = "COLD";
  post_3b.head_class = "";
  post_3b.id_tag_real = false;
  post_3b.is_current = true;

  // 3b core: r=0; found; head_status=MissingEntryPresent; index mtime = discovered -> UNKNOWN, row 3b, error -2
  auto r_3b_core = classify_transition(0, disc, post_3b, "COLD");
  ASSERT_EQ(static_cast<int>(r_3b_core.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_3b_core.error_code, -ENOENT);
  ASSERT_EQ(std::string(r_3b_core.row), "3b");

  // 3b with r<0: r=-ETIMEDOUT -> UNKNOWN, row 3b, error -110
  auto r_3b_timeout = classify_transition(-ETIMEDOUT, disc, post_3b, "COLD");
  ASSERT_EQ(static_cast<int>(r_3b_timeout.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_3b_timeout.error_code, -ETIMEDOUT);
  ASSERT_EQ(std::string(r_3b_timeout.row), "3b");

  // 3c core: r=0; found; head_status=NullNoncurrent; index class=target -> UNKNOWN, row 3c, error 0
  PostCheckResult post_3c = post_3b;
  post_3c.head_status = PostHeadStatus::NullNoncurrent;
  auto r_3c_core = classify_transition(0, disc, post_3c, "COLD");
  ASSERT_EQ(static_cast<int>(r_3c_core.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_3c_core.error_code, 0);
  ASSERT_EQ(std::string(r_3c_core.row), "3c");

  // Priority 1 > 3b: r=-ECANCELED, MissingEntryPresent -> STALE, row 1
  auto r_p1 = classify_transition(-ECANCELED, disc, post_3b, "COLD");
  ASSERT_EQ(static_cast<int>(r_p1.outcome), static_cast<int>(Outcome::Stale));
  ASSERT_EQ(r_p1.error_code, -ECANCELED);
  ASSERT_EQ(std::string(r_p1.row), "1");

  // Priority 2 > 3b: read_error=-EIO -> UNKNOWN, row 2
  PostCheckResult post_p2 = post_3b;
  post_p2.read_error = -EIO;
  auto r_p2 = classify_transition(0, disc, post_p2, "COLD");
  ASSERT_EQ(static_cast<int>(r_p2.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_p2.error_code, -EIO);
  ASSERT_EQ(std::string(r_p2.row), "2");

  // Priority 3 > 3b: found=false -> NOT_FOUND, row 3
  PostCheckResult post_p3 = post_3b;
  post_p3.found = false;
  auto r_p3 = classify_transition(0, disc, post_p3, "COLD");
  ASSERT_EQ(static_cast<int>(r_p3.outcome), static_cast<int>(Outcome::NotFound));
  ASSERT_EQ(r_p3.error_code, -ENOENT);
  ASSERT_EQ(std::string(r_p3.row), "3");

  // 3b > 4: MissingEntryPresent and index mtime != discovered -> row 3b (not 4)
  PostCheckResult post_3b_mtime = post_3b;
  post_3b_mtime.index_mtime_ns = 2000;
  auto r_3b_mtime = classify_transition(0, disc, post_3b_mtime, "COLD");
  ASSERT_EQ(static_cast<int>(r_3b_mtime.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_3b_mtime.error_code, -ENOENT);
  ASSERT_EQ(std::string(r_3b_mtime.row), "3b");

  // 3c > 4: NullNoncurrent and index mtime != discovered -> row 3c
  PostCheckResult post_3c_mtime = post_3c;
  post_3c_mtime.index_mtime_ns = 2000;
  auto r_3c_mtime = classify_transition(0, disc, post_3c_mtime, "COLD");
  ASSERT_EQ(static_cast<int>(r_3c_mtime.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(r_3c_mtime.error_code, 0);
  ASSERT_EQ(std::string(r_3c_mtime.row), "3c");
}

void test_classify_fix03_row8() {
  DiscoveredSnapshot disc;
  disc.mtime_ns = 5000;
  disc.olh_epoch = 1;
  disc.size = 2048;
  disc.storage_class = "STANDARD";
  disc.id_tag_real = true;
  disc.is_current = true;

  // 1. Row 8 entry/head still present: r=-ENOENT; found=true; Read; mtimes = discovered; index=head=STANDARD; target COLD -> UNKNOWN, -2, row 8
  PostCheckResult post_alive;
  post_alive.found = true;
  post_alive.read_error = 0;
  post_alive.head_status = PostHeadStatus::Read;
  post_alive.index_mtime_ns = disc.mtime_ns;
  post_alive.head_mtime_ns = disc.mtime_ns;
  post_alive.olh_epoch = disc.olh_epoch;
  post_alive.size = disc.size;
  post_alive.index_class = "STANDARD";
  post_alive.head_class = "STANDARD";
  post_alive.id_tag_real = true;
  post_alive.is_current = true;

  auto res_row8 = classify_transition(-ENOENT, disc, post_alive, "COLD");
  ASSERT_EQ(static_cast<int>(res_row8.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res_row8.error_code, -ENOENT);
  ASSERT_EQ(std::string(res_row8.row), "8");

  // 2. Row 3 entry gone: r=-ENOENT; found=false -> NOT_FOUND, -2, row 3
  PostCheckResult post_gone = post_alive;
  post_gone.found = false;
  auto res_row3 = classify_transition(-ENOENT, disc, post_gone, "COLD");
  ASSERT_EQ(static_cast<int>(res_row3.outcome), static_cast<int>(Outcome::NotFound));
  ASSERT_EQ(res_row3.error_code, -ENOENT);
  ASSERT_EQ(std::string(res_row3.row), "3");

  // 3. Row 5 takes priority: r=-ENOENT; index=head=target; mtimes match -> COMPLETED, -2, row 5
  PostCheckResult post_target = post_alive;
  post_target.index_class = "COLD";
  post_target.head_class = "COLD";
  auto res_row5 = classify_transition(-ENOENT, disc, post_target, "COLD");
  ASSERT_EQ(static_cast<int>(res_row5.outcome), static_cast<int>(Outcome::Completed));
  ASSERT_EQ(res_row5.error_code, -ENOENT);
  ASSERT_EQ(std::string(res_row5.row), "5");

  // 4. Row 3b with ENOENT: r=-ENOENT; MissingEntryPresent -> UNKNOWN, -2, row 3b
  PostCheckResult post_3b = post_alive;
  post_3b.head_status = PostHeadStatus::MissingEntryPresent;
  auto res_row3b = classify_transition(-ENOENT, disc, post_3b, "COLD");
  ASSERT_EQ(static_cast<int>(res_row3b.outcome), static_cast<int>(Outcome::Unknown));
  ASSERT_EQ(res_row3b.error_code, -ENOENT);
  ASSERT_EQ(std::string(res_row3b.row), "3b");

  // 5. No NOT_FOUND outside row 3:
  // Loop over all small combinations (found true/false × head_status × r ∈ {0,-ENOENT,-EIO,-ECANCELED,-ETIMEDOUT} × class match/mismatch)
  // NOT_FOUND only if found=false and read_error==0 and r != -ECANCELED
  const bool found_opts[] = {true, false};
  const PostHeadStatus head_statuses[] = {
      PostHeadStatus::Read,
      PostHeadStatus::MissingEntryPresent,
      PostHeadStatus::NullNoncurrent};
  const int r_opts[] = {0, -ENOENT, -EIO, -ECANCELED, -ETIMEDOUT};
  const std::string classes[] = {"STANDARD", "COLD"};

  for (bool f : found_opts) {
    for (auto hs : head_statuses) {
      for (int ret : r_opts) {
        for (const auto& ic : classes) {
          for (const auto& hc : classes) {
            PostCheckResult p;
            p.found = f;
            p.read_error = 0;
            p.head_status = hs;
            p.index_mtime_ns = disc.mtime_ns;
            p.head_mtime_ns = disc.mtime_ns;
            p.index_class = ic;
            p.head_class = hc;

            auto cr = classify_transition(ret, disc, p, "COLD");
            if (cr.outcome == Outcome::NotFound) {
              ASSERT_FALSE(f);
              ASSERT_EQ(p.read_error, 0);
              ASSERT_TRUE(ret != -ECANCELED);
              ASSERT_EQ(std::string(cr.row), "3");
            }
          }
        }
      }
    }
  }
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting classify_test...\n";
  rgw::tier::transition::test_errno_mapping();
  rgw::tier::transition::test_classify_rows();
  rgw::tier::transition::test_classify_fix01_row4b();
  rgw::tier::transition::test_classify_fix02_rows_3b_3c();
  rgw::tier::transition::test_classify_fix03_row8();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All classify tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
