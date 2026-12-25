// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for BoundedQueue capacity bounds, blocking pop, close, and drain.
// Inputs/Outputs: Runs test cases and returns 0 if all pass.
// Ownership: Test program.
// What it does NOT do: Does not test file descriptors.

#include "daemon/bounded_queue.h"
#include "tests/test_main.h"

#include <chrono>
#include <thread>
#include <vector>

namespace rgw::tier::transition {

void test_capacity_and_try_push() {
  BoundedQueue<int> q(2);
  ASSERT_EQ(q.capacity(), 2);
  ASSERT_EQ(q.size(), 0);

  ASSERT_TRUE(q.try_push(10));
  ASSERT_TRUE(q.try_push(20));
  ASSERT_EQ(q.size(), 2);

  // Queue is full -> try_push must return false
  ASSERT_FALSE(q.try_push(30));
  ASSERT_EQ(q.size(), 2);

  auto item = q.pop();
  ASSERT_TRUE(item.has_value());
  ASSERT_EQ(*item, 10);
  ASSERT_EQ(q.size(), 1);

  // Now has space for 30
  ASSERT_TRUE(q.try_push(30));
  ASSERT_EQ(q.size(), 2);
}

void test_close_and_wake() {
  BoundedQueue<int> q(10);

  std::optional<int> pop_res;
  bool popped = false;

  std::thread t([&]() {
    pop_res = q.pop();
    popped = true;
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_FALSE(popped);

  // Closing the empty queue must wake up the waiting thread and return nullopt
  q.close();
  t.join();

  ASSERT_TRUE(popped);
  ASSERT_FALSE(pop_res.has_value());
  ASSERT_TRUE(q.is_closed());

  // Further try_push must fail
  ASSERT_FALSE(q.try_push(100));
}

void test_drain() {
  BoundedQueue<int> q(5);
  q.try_push(1);
  q.try_push(2);
  q.try_push(3);

  std::vector<int> drained = q.drain();
  ASSERT_EQ(drained.size(), 3);
  ASSERT_EQ(drained[0], 1);
  ASSERT_EQ(drained[1], 2);
  ASSERT_EQ(drained[2], 3);
  ASSERT_EQ(q.size(), 0);
}

void test_drain_after_close() {
  BoundedQueue<int> q(5);
  q.try_push(10);
  q.try_push(20);
  q.close();

  // Closing does not discard already-queued items
  auto val1 = q.pop();
  ASSERT_TRUE(val1.has_value());
  ASSERT_EQ(*val1, 10);

  std::vector<int> remaining = q.drain();
  ASSERT_EQ(remaining.size(), 1);
  ASSERT_EQ(remaining[0], 20);

  // Once empty and closed, pop returns nullopt
  auto val2 = q.pop();
  ASSERT_FALSE(val2.has_value());
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting bounded_queue_test...\n";
  rgw::tier::transition::test_capacity_and_try_push();
  rgw::tier::transition::test_close_and_wake();
  rgw::tier::transition::test_drain();
  rgw::tier::transition::test_drain_after_close();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All bounded_queue tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
