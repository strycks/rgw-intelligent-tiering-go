// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for InflightSet and RAII Guard concurrency.
// Inputs/Outputs: Runs test cases and returns 0 if all pass.
// Ownership: Test program.
// What it does NOT do: Does not test network communication.

#include "daemon/inflight.h"
#include "tests/test_main.h"

#include <atomic>
#include <string>
#include <thread>
#include <vector>

namespace rgw::tier::transition {

void test_basic_acquire_and_release() {
  InflightSet set;
  ASSERT_EQ(set.size(), 0);

  auto g1 = set.try_acquire("key1");
  ASSERT_TRUE(g1.has_value());
  ASSERT_EQ(set.size(), 1);

  // Second acquire on the same key must fail (BUSY)
  auto g2 = set.try_acquire("key1");
  ASSERT_FALSE(g2.has_value());
  ASSERT_EQ(set.size(), 1);

  // Distinct key succeeds
  auto g3 = set.try_acquire("key2");
  ASSERT_TRUE(g3.has_value());
  ASSERT_EQ(set.size(), 2);

  // Release g1 explicitly
  g1->release();
  ASSERT_EQ(set.size(), 1);

  // Now key1 can be acquired again
  auto g4 = set.try_acquire("key1");
  ASSERT_TRUE(g4.has_value());
  ASSERT_EQ(set.size(), 2);

  // Destroying g4 releases key1
  g4.reset();
  ASSERT_EQ(set.size(), 1);
}

void test_guard_move_semantics() {
  InflightSet set;
  auto g1 = set.try_acquire("key1");
  ASSERT_TRUE(g1.has_value());

  // Move construct
  InflightSet::Guard g2 = std::move(*g1);
  ASSERT_FALSE(*g1);
  ASSERT_TRUE(g2);

  // Cannot acquire key1 while g2 lives
  ASSERT_FALSE(set.try_acquire("key1").has_value());

  // Move assignment
  InflightSet::Guard g3;
  g3 = std::move(g2);
  ASSERT_FALSE(g2);
  ASSERT_TRUE(g3);

  g3.release();
  ASSERT_TRUE(set.try_acquire("key1").has_value());
}

void test_concurrency_race() {
  InflightSet set;
  constexpr int kNumThreads = 8;
  constexpr int kItersPerThread = 10000;
  const std::string test_key = "shared_hot_key";

  std::atomic<int> active_guards{0};
  std::atomic<bool> violation{false};
  std::atomic<int> successful_acquires{0};

  auto worker = [&]() {
    for (int i = 0; i < kItersPerThread; ++i) {
      auto guard = set.try_acquire(test_key);
      if (guard.has_value()) {
        int count = ++active_guards;
        if (count != 1) {
          violation = true;
        }
        successful_acquires++;
        // Small critical work simulation
        --active_guards;
        guard->release();
      }
    }
  };

  std::vector<std::thread> threads;
  threads.reserve(kNumThreads);
  for (int i = 0; i < kNumThreads; ++i) {
    threads.emplace_back(worker);
  }
  for (auto& t : threads) {
    t.join();
  }

  ASSERT_FALSE(violation.load());
  ASSERT_TRUE(successful_acquires.load() > 0);
  ASSERT_EQ(set.size(), 0);
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting inflight_test...\n";
  rgw::tier::transition::test_basic_acquire_and_release();
  rgw::tier::transition::test_guard_move_semantics();
  rgw::tier::transition::test_concurrency_race();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All inflight tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
