// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Interruptible wait used by periodic background threads.
// Inputs/Outputs: Wait with timeout -> wakes on stop requested or timeout expiration.
// Ownership: Synchronization primitive.
// What it does NOT do: Does not spawn threads or handle signals.

#ifndef RGW_TIER_TRANSITION_DAEMON_STOP_SIGNAL_H_
#define RGW_TIER_TRANSITION_DAEMON_STOP_SIGNAL_H_

#include <chrono>
#include <condition_variable>
#include <mutex>

namespace rgw::tier::transition {

class StopSignal {
 public:
  // Returns true if stop was requested (possibly before the call); false on timeout.
  template <class Rep, class Period>
  bool wait_for(const std::chrono::duration<Rep, Period>& timeout) {
    std::unique_lock<std::mutex> lk(mu_);
    return cv_.wait_for(lk, timeout, [this] { return stop_; });
  }

  void request_stop() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stop_ = true;
    }
    cv_.notify_all();
  }

  bool stop_requested() const {
    std::lock_guard<std::mutex> lk(mu_);
    return stop_;
  }

 private:
  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool stop_{false};
};

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_STOP_SIGNAL_H_
