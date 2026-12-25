// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Best-effort, bounded, asynchronous line logger for stdout JSON records.
// Inputs/Outputs: try_emit(line) from any thread -> a single writer thread writes line + '\n' to fd.
// Ownership: Owns the record queue and the writer thread.
// What it does NOT do: Never blocks producers; does not guarantee delivery; does not format JSON.

#include "log_sink.h"

#include <poll.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <exception>

namespace rgw::tier::transition {

LogSink::LogSink(int fd, size_t capacity)
    : fd_(fd),
      capacity_(capacity > 0 ? capacity : kDefaultCapacity),
      slots_(capacity > 0 ? capacity : kDefaultCapacity) {}

// Invariant comment: The destructor joins writer_thread_ if joinable. If stop() returned false,
// the writer thread is still blocked in a write() syscall on fd, and the caller MUST terminate
// the process via std::_Exit() instead of allowing the destructor to run and block indefinitely.
LogSink::~LogSink() {
  if (started_.load(std::memory_order_acquire) && !joined_.exchange(true)) {
    stopped_.store(true, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lock(mu_);
      cv_writer_.notify_all();
    }
    if (writer_thread_.joinable()) {
      writer_thread_.join();
    }
  }
}

void LogSink::start() {
  if (started_.exchange(true)) {
    return;
  }
  writer_thread_ = std::thread(&LogSink::run_writer, this);
}

// Invariant comment: No allocations are performed while holding mu_. Every rejected record
// increments dropped_ exactly once. All written records end with a single newline character.
bool LogSink::try_emit(std::string_view line) noexcept {
  if (line.size() > kMaxRecordBytes) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  if (stopped_.load(std::memory_order_relaxed)) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }

  std::string record;
  try {
    record.reserve(line.size() + 1);
    record.assign(line.data(), line.size());
    record.push_back('\n');
  } catch (...) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }

  {
    std::lock_guard<std::mutex> lock(mu_);
    if (stopped_.load(std::memory_order_relaxed) || count_ >= capacity_) {
      dropped_.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    slots_[(head_ + count_) % capacity_] = std::move(record);
    ++count_;
  }
  cv_writer_.notify_one();
  return true;
}

void LogSink::note_external_drop() noexcept {
  dropped_.fetch_add(1, std::memory_order_relaxed);
}

void LogSink::run_writer() {
  while (true) {
    std::string record;
    {
      std::unique_lock<std::mutex> lock(mu_);
      while (count_ == 0 && !stopped_.load(std::memory_order_relaxed)) {
        cv_writer_.wait(lock);
      }
      if (count_ == 0 && stopped_.load(std::memory_order_relaxed)) {
        break;
      }
      record = std::move(slots_[head_]);
      head_ = (head_ + 1) % capacity_;
      --count_;
    }

    try {
      const char* ptr = record.data();
      size_t rem = record.size();
      bool write_ok = true;

      while (rem > 0) {
        ssize_t n = ::write(fd_, ptr, rem);
        if (n > 0) {
          ptr += static_cast<size_t>(n);
          rem -= static_cast<size_t>(n);
          continue;
        }
        if (n < 0) {
          if (errno == EINTR) {
            continue;
          }
          if (errno == EAGAIN || errno == EWOULDBLOCK) {
            struct pollfd pfd{fd_, POLLOUT, 0};
            int pr = poll(&pfd, 1, 100);
            if (pr < 0 && errno != EINTR) {
              write_ok = false;
              break;
            }
            continue;
          }
          // Fatal write error on fd (e.g. EPIPE, EBADF)
          write_ok = false;
          break;
        }
        // n == 0
        struct pollfd pfd{fd_, POLLOUT, 0};
        poll(&pfd, 1, 100);
      }

      if (write_ok) {
        written_.fetch_add(1, std::memory_order_relaxed);
      } else {
        write_errors_.fetch_add(1, std::memory_order_relaxed);
      }
    } catch (...) {
      write_errors_.fetch_add(1, std::memory_order_relaxed);
    }

    {
      std::lock_guard<std::mutex> lock(mu_);
      if (count_ == 0 && stopped_.load(std::memory_order_relaxed)) {
        cv_drain_.notify_all();
      }
    }
  }

  writer_exited_.store(true, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lock(mu_);
    cv_drain_.notify_all();
  }
}

bool LogSink::stop(std::chrono::steady_clock::time_point deadline) {
  if (!started_.load(std::memory_order_acquire)) {
    return true;
  }

  stopped_.store(true, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lock(mu_);
    cv_writer_.notify_all();
  }

  std::unique_lock<std::mutex> lock(mu_);
  while (!writer_exited_.load(std::memory_order_acquire)) {
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      return false;
    }
    if (cv_drain_.wait_until(lock, deadline) == std::cv_status::timeout) {
      if (!writer_exited_.load(std::memory_order_acquire)) {
        return false;
      }
    }
  }
  lock.unlock();

  if (writer_thread_.joinable() && !joined_.exchange(true)) {
    writer_thread_.join();
  }
  return true;
}

uint64_t LogSink::dropped() const noexcept {
  return dropped_.load(std::memory_order_relaxed);
}

uint64_t LogSink::written() const noexcept {
  return written_.load(std::memory_order_relaxed);
}

uint64_t LogSink::write_errors() const noexcept {
  return write_errors_.load(std::memory_order_relaxed);
}

}  // namespace rgw::tier::transition
