// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for StopSignal synchronization primitive.
// Inputs/Outputs: Runs test cases and returns 0 on success.
// Ownership: Test program.
// What it does NOT do: Does not run daemon threads.

#include "daemon/stop_signal.h"
#include "tests/test_main.h"

#include <chrono>
#include <thread>

namespace rgw::tier::transition {

void test_stop_signal_interrupts_long_wait() {
  StopSignal sig;
  bool wait_result = false;
  auto start = std::chrono::steady_clock::now();

  std::thread t([&]() {
    wait_result = sig.wait_for(std::chrono::hours(1));
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  sig.request_stop();
  t.join();

  auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(wait_result);
  ASSERT_TRUE(elapsed < std::chrono::seconds(1));
  ASSERT_TRUE(sig.stop_requested());
}

void test_stop_signal_pre_requested() {
  StopSignal sig;
  sig.request_stop();

  auto start = std::chrono::steady_clock::now();
  bool wait_result = sig.wait_for(std::chrono::hours(1));
  auto elapsed = std::chrono::steady_clock::now() - start;

  ASSERT_TRUE(wait_result);
  ASSERT_TRUE(elapsed < std::chrono::milliseconds(100));
}

void test_stop_signal_timeout_without_stop() {
  StopSignal sig;
  auto start = std::chrono::steady_clock::now();
  bool wait_result = sig.wait_for(std::chrono::milliseconds(20));
  auto elapsed = std::chrono::steady_clock::now() - start;

  ASSERT_TRUE(!wait_result);
  ASSERT_TRUE(elapsed >= std::chrono::milliseconds(18));
  ASSERT_TRUE(!sig.stop_requested());
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting stop_signal_test...\n";
  rgw::tier::transition::test_stop_signal_interrupts_long_wait();
  rgw::tier::transition::test_stop_signal_pre_requested();
  rgw::tier::transition::test_stop_signal_timeout_without_stop();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All stop_signal tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
