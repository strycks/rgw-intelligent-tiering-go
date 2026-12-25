// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests and concurrent stress tests for LogSink module.
// Inputs/Outputs: Runs test cases and returns 0 on success.
// Ownership: Test program.
// What it does NOT do: Does not write to production sockets.

#include "daemon/log_sink.h"
#include "tests/test_main.h"

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <fstream>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace rgw::tier::transition {

void test_normal_concurrent_writes() {
  char temp_path[] = "/tmp/log_sink_test_XXXXXX";
  int fd = mkstemp(temp_path);
  ASSERT_TRUE(fd >= 0);

  auto sink = std::make_unique<LogSink>(fd, 32768);
  sink->start();

  constexpr size_t kThreads = 8;
  constexpr size_t kRecordsPerThread = 2000;

  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (size_t tid = 0; tid < kThreads; ++tid) {
    threads.emplace_back([&sink, tid]() {
      for (size_t seq = 0; seq < kRecordsPerThread; ++seq) {
        size_t pad_len = (seq % 50 == 0) ? 4500 : (seq % 100);
        std::string pad(pad_len, 'y');
        std::string record = "{\"t\":" + std::to_string(tid) +
                             ",\"i\":" + std::to_string(seq) +
                             ",\"pad\":\"" + pad + "\"}";
        bool ok = false;
        while (!ok) {
          ok = sink->try_emit(record);
          if (!ok) {
            std::this_thread::yield();
          }
        }
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  auto now = std::chrono::steady_clock::now();
  bool stopped_cleanly = sink->stop(now + std::chrono::seconds(5));
  ASSERT_TRUE(stopped_cleanly);
  ASSERT_EQ(sink->dropped(), 0);
  ASSERT_EQ(sink->written(), kThreads * kRecordsPerThread);
  ASSERT_EQ(sink->write_errors(), 0);

  sink.reset();
  close(fd);

  std::ifstream infile(temp_path);
  ASSERT_TRUE(infile.is_open());

  std::set<std::pair<size_t, size_t>> seen;
  std::string line;
  size_t line_count = 0;

  while (std::getline(infile, line)) {
    ASSERT_TRUE(!line.empty());
    ++line_count;

    auto t_pos = line.find("{\"t\":");
    auto i_pos = line.find(",\"i\":");
    auto pad_pos = line.find(",\"pad\":\"");
    ASSERT_TRUE(t_pos != std::string::npos);
    ASSERT_TRUE(i_pos != std::string::npos);
    ASSERT_TRUE(pad_pos != std::string::npos);

    size_t tid = std::stoul(line.substr(5, i_pos - 5));
    size_t seq = std::stoul(line.substr(i_pos + 5, pad_pos - (i_pos + 5)));

    size_t pad_len = (seq % 50 == 0) ? 4500 : (seq % 100);
    std::string expected_pad(pad_len, 'y');
    std::string actual_pad = line.substr(pad_pos + 8, line.size() - (pad_pos + 8) - 2);
    ASSERT_EQ(actual_pad, expected_pad);

    auto ins = seen.insert({tid, seq});
    ASSERT_TRUE(ins.second);
  }

  ASSERT_EQ(line_count, kThreads * kRecordsPerThread);
  unlink(temp_path);
}

void test_full_pipe_and_stop_timeout() {
  int p[2];
  ASSERT_EQ(pipe(p), 0);

  // Capacity 16: pipe will fill up and writer will block
  auto sink = std::make_unique<LogSink>(p[1], 16);
  sink->start();

  auto start = std::chrono::steady_clock::now();
  std::string big_line(4096, 'x');
  for (int i = 0; i < 10000; ++i) {
    sink->try_emit(big_line);
  }
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start).count();

  // Producers must never block; 10000 try_emit calls must finish well within 1 s
  ASSERT_TRUE(elapsed_ms < 1000);
  ASSERT_TRUE(sink->dropped() > 0);

  // stop(now + 100ms) must time out and return false because writer is blocked on full pipe
  auto stop_start = std::chrono::steady_clock::now();
  bool stopped = sink->stop(stop_start + std::chrono::milliseconds(100));
  auto stop_elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - stop_start).count();

  ASSERT_FALSE(stopped);
  ASSERT_TRUE(stop_elapsed_ms <= 350);

  // Drain the pipe from reader thread so writer can unblock and finish
  std::thread drainer([&]() {
    char buf[4096];
    while (true) {
      ssize_t n = read(p[0], buf, sizeof(buf));
      if (n <= 0) break;
    }
  });

  // Now stop again with budget, writer should exit cleanly
  bool stopped_eventually = sink->stop(std::chrono::steady_clock::now() + std::chrono::seconds(2));
  ASSERT_TRUE(stopped_eventually);

  sink.reset();  // joined writer successfully
  close(p[1]);   // closing write end sends EOF to drainer
  drainer.join();
  close(p[0]);
}

void test_oversized_record() {
  int p[2];
  ASSERT_EQ(pipe(p), 0);

  LogSink sink(p[1], 16);
  sink.start();

  std::string oversized(LogSink::kMaxRecordBytes + 1, 'x');
  bool ok = sink.try_emit(oversized);
  ASSERT_FALSE(ok);
  ASSERT_EQ(sink.dropped(), 1);

  bool stopped = sink.stop(std::chrono::steady_clock::now() + std::chrono::seconds(1));
  ASSERT_TRUE(stopped);
  ASSERT_EQ(sink.written(), 0);

  close(p[0]);
  close(p[1]);
}

void test_bad_fd() {
  // Closed or invalid fd: emit 10 records, writer should encounter errors and count them
  int p[2];
  ASSERT_EQ(pipe(p), 0);
  close(p[0]);
  close(p[1]);  // fd is closed

  LogSink sink(p[1], 32);
  sink.start();

  for (int i = 0; i < 10; ++i) {
    bool ok = sink.try_emit("{\"test\":true}");
    ASSERT_TRUE(ok);
  }

  bool stopped = sink.stop(std::chrono::steady_clock::now() + std::chrono::seconds(1));
  ASSERT_TRUE(stopped);
  ASSERT_EQ(sink.write_errors(), 10);
  ASSERT_EQ(sink.written(), 0);
}

void test_emit_after_stop() {
  int p[2];
  ASSERT_EQ(pipe(p), 0);

  LogSink sink(p[1], 16);
  sink.start();

  bool stopped = sink.stop(std::chrono::steady_clock::now() + std::chrono::seconds(1));
  ASSERT_TRUE(stopped);

  bool ok = sink.try_emit("{\"after\":\"stop\"}");
  ASSERT_FALSE(ok);
  ASSERT_EQ(sink.dropped(), 1);

  close(p[0]);
  close(p[1]);
}

void test_nonblocking_fd() {
  int p[2];
  ASSERT_EQ(pipe(p), 0);

  // Set write end to O_NONBLOCK
  int flags = fcntl(p[1], F_GETFL, 0);
  ASSERT_TRUE(flags >= 0);
  ASSERT_EQ(fcntl(p[1], F_SETFL, flags | O_NONBLOCK), 0);

  LogSink sink(p[1], 1024);
  sink.start();

  constexpr size_t kRecords = 100;
  constexpr size_t kRecordSize = 8192;

  std::thread reader([&]() {
    std::string all_data;
    char buf[4096];
    while (true) {
      ssize_t n = read(p[0], buf, sizeof(buf));
      if (n > 0) {
        all_data.append(buf, static_cast<size_t>(n));
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      } else if (n == 0) {
        break;
      }
    }

    // Verify all records received intact without fragmentation
    size_t count = 0;
    size_t pos = 0;
    while (pos < all_data.size()) {
      auto nl = all_data.find('\n', pos);
      if (nl == std::string::npos) break;
      std::string line = all_data.substr(pos, nl - pos);
      ASSERT_EQ(line.size(), kRecordSize);
      ++count;
      pos = nl + 1;
    }
    ASSERT_EQ(count, kRecords);
  });

  for (size_t i = 0; i < kRecords; ++i) {
    std::string prefix = "{\"seq\":" + std::to_string(i) + ",\"p\":\"";
    std::string suffix = "\"}";
    size_t pad_len = kRecordSize - prefix.size() - suffix.size();
    std::string pad(pad_len, 'z');
    std::string record = prefix + pad + suffix;
    ASSERT_EQ(record.size(), kRecordSize);
    while (!sink.try_emit(record)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  bool stopped = sink.stop(std::chrono::steady_clock::now() + std::chrono::seconds(5));
  ASSERT_TRUE(stopped);

  close(p[1]);
  reader.join();
  close(p[0]);
}

}  // namespace rgw::tier::transition

int main() {
  signal(SIGPIPE, SIG_IGN);

  std::cout << "Starting log_sink_test...\n";
  rgw::tier::transition::test_normal_concurrent_writes();
  rgw::tier::transition::test_full_pipe_and_stop_timeout();
  rgw::tier::transition::test_oversized_record();
  rgw::tier::transition::test_bad_fd();
  rgw::tier::transition::test_emit_after_stop();
  rgw::tier::transition::test_nonblocking_fd();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All log_sink tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
