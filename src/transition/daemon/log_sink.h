// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Best-effort, bounded, asynchronous line logger for stdout JSON records.
// Inputs/Outputs: try_emit(line) from any thread -> a single writer thread writes line + '\n' to fd.
// Ownership: Owns the record queue and the writer thread.
// What it does NOT do: Never blocks producers; does not guarantee delivery; does not format JSON.

#ifndef RGW_TIER_TRANSITION_DAEMON_LOG_SINK_H_
#define RGW_TIER_TRANSITION_DAEMON_LOG_SINK_H_

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace rgw::tier::transition {

class LogSink {
 public:
  static constexpr size_t kDefaultCapacity = 4096;          // records
  static constexpr size_t kMaxRecordBytes = 64 * 1024;      // excluding the trailing '\n'

  LogSink(int fd, size_t capacity);
  ~LogSink();   // closes the queue and joins the writer; see invariant in implementation
  LogSink(const LogSink&) = delete;
  LogSink& operator=(const LogSink&) = delete;

  void start();                                   // spawns the writer thread; call once

  // Copies `line` into the queue. Never blocks on I/O. Returns false (and counts a drop)
  // when the sink is stopped, the queue is full, the line exceeds kMaxRecordBytes, or
  // allocation fails. Never throws.
  bool try_emit(std::string_view line) noexcept;

  // Increments the dropped record counter when external JSON formatting fails.
  void note_external_drop() noexcept;

  // Stops accepting records and waits until the writer drained the queue or `deadline`
  // passes. Returns true if the writer exited and was joined; false if it is still blocked.
  bool stop(std::chrono::steady_clock::time_point deadline);

  uint64_t dropped() const noexcept;        // records rejected by try_emit or note_external_drop
  uint64_t written() const noexcept;        // records fully written
  uint64_t write_errors() const noexcept;   // records abandoned because write() failed

 private:
  void run_writer();

  const int fd_;
  const size_t capacity_;

  std::atomic<bool> started_{false};
  std::atomic<bool> stopped_{false};
  std::atomic<bool> writer_exited_{false};
  std::atomic<bool> joined_{false};

  std::atomic<uint64_t> dropped_{0};
  std::atomic<uint64_t> written_{0};
  std::atomic<uint64_t> write_errors_{0};

  mutable std::mutex mu_;
  std::condition_variable cv_writer_;
  std::condition_variable cv_drain_;
  std::vector<std::string> slots_;
  size_t head_{0};
  size_t count_{0};
  std::thread writer_thread_;
};

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_LOG_SINK_H_
