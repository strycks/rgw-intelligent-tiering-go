// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Bounded thread-safe blocking queue with non-blocking try_push and close/drain support.
// Inputs/Outputs: Enqueues and dequeues elements across producer and worker threads.
// Ownership: Pure header-only container template; manages enclosed element lifetimes.
// What it does NOT do: Does not spawn threads or handle OS descriptors directly.

#ifndef RGW_TIER_TRANSITION_DAEMON_BOUNDED_QUEUE_H_
#define RGW_TIER_TRANSITION_DAEMON_BOUNDED_QUEUE_H_

#include <condition_variable>
#include <deque>
#include <mutex>
#include <optional>
#include <vector>

namespace rgw::tier::transition {

template <typename T>
class BoundedQueue {
 public:
  explicit BoundedQueue(size_t capacity) : capacity_(capacity) {}

  ~BoundedQueue() {
    close();
  }

  BoundedQueue(const BoundedQueue&) = delete;
  BoundedQueue& operator=(const BoundedQueue&) = delete;

  // Non-blocking push. Returns false if the queue is full or closed.
  bool try_push(T item) {
    std::lock_guard<std::mutex> lock(mu_);
    if (closed_ || queue_.size() >= capacity_) {
      return false;
    }
    queue_.push_back(std::move(item));
    cv_.notify_one();
    return true;
  }

  // Blocking pop. Blocks until an item is available, or returns std::nullopt
  // once the queue is closed and all remaining items have been consumed.
  std::optional<T> pop() {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [this]() {
      return closed_ || !queue_.empty();
    });

    if (!queue_.empty()) {
      T item = std::move(queue_.front());
      queue_.pop_front();
      return item;
    }

    // Closed and empty
    return std::nullopt;
  }

  // Closes the queue. Idempotent. Wakes up all blocked pop() callers.
  void close() noexcept {
    std::lock_guard<std::mutex> lock(mu_);
    if (!closed_) {
      closed_ = true;
      cv_.notify_all();
    }
  }

  // Drains and returns all remaining items currently queued.
  std::vector<T> drain() {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<T> items;
    items.reserve(queue_.size());
    while (!queue_.empty()) {
      items.push_back(std::move(queue_.front()));
      queue_.pop_front();
    }
    return items;
  }

  size_t size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return queue_.size();
  }

  size_t capacity() const noexcept {
    return capacity_;
  }

  bool is_closed() const {
    std::lock_guard<std::mutex> lock(mu_);
    return closed_;
  }

 private:
  const size_t capacity_;
  bool closed_{false};
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::deque<T> queue_;
};

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_BOUNDED_QUEUE_H_
