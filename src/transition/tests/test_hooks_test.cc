// Responsibility: Unit tests for test hooks pause/release logic.
// Inputs/Outputs: Runs test cases and returns 0 on success.
// Ownership: Test program.
// What it does NOT do: Does not run production daemon.

#include "daemon/test_hooks.h"
#include "tests/test_main.h"

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <string>
#include <thread>

namespace rgw::tier::transition {

void test_test_hooks_flow() {
  char temp_template[] = "/tmp/test_hooks_dir_XXXXXX";
  char* temp_dir = mkdtemp(temp_template);
  ASSERT_TRUE(temp_dir != nullptr);
  std::string dir(temp_dir);

  setenv("RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR", dir.c_str(), 1);
  test_hooks::init_from_env();
  ASSERT_TRUE(test_hooks::enabled());

  // 1. No arm file: postcheck_after_index_read returns immediately (< 100 ms)
  auto start = std::chrono::steady_clock::now();
  test_hooks::postcheck_after_index_read();
  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(elapsed < std::chrono::milliseconds(100));

  // 2. Armed: thread pauses until release
  std::string arm = dir + "/postcheck.arm";
  std::string reached = dir + "/postcheck.reached";
  std::string release = dir + "/postcheck.release";

  int arm_fd = open(arm.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(arm_fd >= 0);
  close(arm_fd);

  std::atomic<bool> thread_done{false};
  std::thread t([&]() {
    test_hooks::postcheck_after_index_read();
    thread_done = true;
  });

  // Wait for reached file to appear
  start = std::chrono::steady_clock::now();
  while (access(reached.c_str(), F_OK) != 0) {
    ASSERT_TRUE(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }

  // Verify thread is still blocked after 100 ms
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  ASSERT_TRUE(!thread_done);

  // Create release file
  int rel_fd = open(release.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(rel_fd >= 0);
  close(rel_fd);

  t.join();
  ASSERT_TRUE(thread_done.load());

  // arm, reached, release must all be deleted
  ASSERT_TRUE(access(arm.c_str(), F_OK) != 0);
  ASSERT_TRUE(access(reached.c_str(), F_OK) != 0);
  ASSERT_TRUE(access(release.c_str(), F_OK) != 0);

  // 3. Two threads call concurrently with only one arm: exactly one thread pauses
  arm_fd = open(arm.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(arm_fd >= 0);
  close(arm_fd);

  std::atomic<bool> t1_done{false};
  std::atomic<bool> t2_done{false};

  std::thread th1([&]() {
    test_hooks::postcheck_after_index_read();
    t1_done = true;
  });
  std::thread th2([&]() {
    test_hooks::postcheck_after_index_read();
    t2_done = true;
  });

  // One thread must finish immediately (< 200 ms) while the other blocks
  start = std::chrono::steady_clock::now();
  while (!t1_done && !t2_done) {
    ASSERT_TRUE(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_TRUE(t1_done ^ t2_done);

  // Release the paused one
  rel_fd = open(release.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(rel_fd >= 0);
  close(rel_fd);

  th1.join();
  th2.join();
  ASSERT_TRUE(t1_done && t2_done);

  rmdir(dir.c_str());
}

void test_test_hooks_relative_path_disabled() {
  setenv("RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR", "relative/path", 1);
  test_hooks::init_from_env();
  ASSERT_TRUE(!test_hooks::enabled());

  auto start = std::chrono::steady_clock::now();
  test_hooks::postcheck_after_index_read();
  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(elapsed < std::chrono::milliseconds(50));
}

void test_named_pause_points_independent() {
  char temp_template[] = "/tmp/test_hooks_named_XXXXXX";
  char* temp_dir = mkdtemp(temp_template);
  ASSERT_TRUE(temp_dir != nullptr);
  std::string dir(temp_dir);

  setenv("RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR", dir.c_str(), 1);
  test_hooks::init_from_env();
  ASSERT_TRUE(test_hooks::enabled());

  // Arm only discover
  std::string discover_arm = dir + "/discover.arm";
  std::string discover_reached = dir + "/discover.reached";
  std::string discover_release = dir + "/discover.release";
  int arm_fd = open(discover_arm.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(arm_fd >= 0);
  close(arm_fd);

  // Calling precheck_after_index_read must return immediately (not blocked by discover.arm)
  auto start = std::chrono::steady_clock::now();
  test_hooks::precheck_after_index_read();
  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(elapsed < std::chrono::milliseconds(100));

  // Calling discover_after_index_read must pause
  std::atomic<bool> discover_done{false};
  std::thread t([&]() {
    test_hooks::discover_after_index_read();
    discover_done = true;
  });

  start = std::chrono::steady_clock::now();
  while (access(discover_reached.c_str(), F_OK) != 0) {
    ASSERT_TRUE(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_FALSE(discover_done.load());

  // Release discover
  int rel_fd = open(discover_release.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(rel_fd >= 0);
  close(rel_fd);

  t.join();
  ASSERT_TRUE(discover_done.load());

  rmdir(dir.c_str());
}

void test_null_raw_head_probe_env() {
  unsetenv("RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE");
  test_hooks::init_from_env();
  ASSERT_FALSE(test_hooks::null_raw_head_probe_enabled());

  setenv("RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE", "0", 1);
  test_hooks::init_from_env();
  ASSERT_FALSE(test_hooks::null_raw_head_probe_enabled());

  setenv("RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE", "true", 1);
  test_hooks::init_from_env();
  ASSERT_FALSE(test_hooks::null_raw_head_probe_enabled());

  setenv("RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE", "1", 1);
  test_hooks::init_from_env();
  ASSERT_TRUE(test_hooks::null_raw_head_probe_enabled());

  unsetenv("RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE");
  test_hooks::init_from_env();
  ASSERT_FALSE(test_hooks::null_raw_head_probe_enabled());
}

void test_pretransition_hook_independent() {
  char temp_template[] = "/tmp/test_hooks_pretrans_XXXXXX";
  char* temp_dir = mkdtemp(temp_template);
  ASSERT_TRUE(temp_dir != nullptr);
  std::string dir(temp_dir);

  setenv("RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR", dir.c_str(), 1);
  test_hooks::init_from_env();
  ASSERT_TRUE(test_hooks::enabled());

  // Arm only pretransition
  std::string pretrans_arm = dir + "/pretransition.arm";
  std::string pretrans_reached = dir + "/pretransition.reached";
  std::string pretrans_release = dir + "/pretransition.release";
  int arm_fd = open(pretrans_arm.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(arm_fd >= 0);
  close(arm_fd);

  // Calling other hooks must return immediately (< 100 ms)
  auto start = std::chrono::steady_clock::now();
  test_hooks::discover_after_index_read();
  test_hooks::precheck_after_index_read();
  test_hooks::postcheck_after_index_read();
  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(elapsed < std::chrono::milliseconds(100));

  // Calling before_native_transition must pause
  std::atomic<bool> pretrans_done{false};
  std::thread t([&]() {
    test_hooks::before_native_transition();
    pretrans_done = true;
  });

  start = std::chrono::steady_clock::now();
  while (access(pretrans_reached.c_str(), F_OK) != 0) {
    ASSERT_TRUE(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_FALSE(pretrans_done.load());

  // Release pretransition
  int rel_fd = open(pretrans_release.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  ASSERT_TRUE(rel_fd >= 0);
  close(rel_fd);

  t.join();
  ASSERT_TRUE(pretrans_done.load());

  rmdir(dir.c_str());
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting test_hooks_test...\n";
  rgw::tier::transition::test_test_hooks_flow();
  rgw::tier::transition::test_test_hooks_relative_path_disabled();
  rgw::tier::transition::test_named_pause_points_independent();
  rgw::tier::transition::test_pretransition_hook_independent();
  rgw::tier::transition::test_null_raw_head_probe_env();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All test_hooks tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
