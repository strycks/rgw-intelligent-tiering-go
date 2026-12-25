// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests and concurrent stress tests for json_line module.
// Inputs/Outputs: Runs test cases and returns 0 on success.
// Ownership: Test program.
// What it does NOT do: Does not write to production sockets.

#include "daemon/json_line.h"
#include "tests/test_main.h"

#include <fcntl.h>
#include <unistd.h>

#include <fstream>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace rgw::tier::transition {

void test_escape_json_string() {
  std::string input = "\"\t\\\n\r\b\f\x01\x1f tài-liệu";
  std::string escaped = escape_json_string(input);
  // Expected: \" \t \\ \n \r \b \f \u0001 \u001f  tài-liệu
  std::string expected = R"(\"\t\\\n\r\b\f\u0001\u001f tài-liệu)";
  ASSERT_EQ(escaped, expected);
}

void test_format_ready_event() {
  std::string ready_json = format_ready_event_json(
      "1.0.0", 4, "/run/test\"dir\\path.sock", true);
  std::string expected =
      R"({"event":"ready","version":"1.0.0","worker_threads":4,"socket_path":"/run/test\"dir\\path.sock","test_hooks":true})";
  ASSERT_EQ(ready_json, expected);
}

void test_invalid_fd() {
  int r = write_json_line(-1, "test");
  ASSERT_EQ(r, -EBADF);
}

void test_stress_concurrent_writes() {
  char temp_path[] = "/tmp/json_line_test_XXXXXX";
  int fd = mkstemp(temp_path);
  ASSERT_TRUE(fd >= 0);

  constexpr size_t kThreads = 8;
  constexpr size_t kRecordsPerThread = 5000;

  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (size_t tid = 0; tid < kThreads; ++tid) {
    threads.emplace_back([fd, tid]() {
      for (size_t seq = 0; seq < kRecordsPerThread; ++seq) {
        // Vary pad size: occasionally exceed 4096 bytes (e.g. seq % 50 == 0 -> 4500 bytes)
        size_t pad_len = (seq % 50 == 0) ? 4500 : (seq % 100);
        std::string pad(pad_len, 'x');

        std::string record = "{\"t\":" + std::to_string(tid) +
                             ",\"i\":" + std::to_string(seq) +
                             ",\"pad\":\"" + pad + "\"}";
        int r = write_json_line(fd, record);
        ASSERT_EQ(r, 0);
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }
  close(fd);

  // Read back and verify exactly 40000 lines, no empty lines, complete set of (tid, seq)
  std::ifstream infile(temp_path);
  ASSERT_TRUE(infile.is_open());

  std::set<std::pair<size_t, size_t>> seen;
  std::string line;
  size_t line_count = 0;

  while (std::getline(infile, line)) {
    ASSERT_TRUE(!line.empty());
    ++line_count;

    // Parse {"t":<tid>,"i":<seq>,"pad":"<pad>"}
    auto t_pos = line.find("{\"t\":");
    auto i_pos = line.find(",\"i\":");
    auto pad_pos = line.find(",\"pad\":\"");
    ASSERT_TRUE(t_pos != std::string::npos);
    ASSERT_TRUE(i_pos != std::string::npos);
    ASSERT_TRUE(pad_pos != std::string::npos);

    size_t tid = std::stoul(line.substr(5, i_pos - 5));
    size_t seq = std::stoul(line.substr(i_pos + 5, pad_pos - (i_pos + 5)));

    size_t pad_len = (seq % 50 == 0) ? 4500 : (seq % 100);
    std::string expected_pad(pad_len, 'x');
    std::string actual_pad = line.substr(pad_pos + 8, line.size() - (pad_pos + 8) - 2); // strip "}
    ASSERT_EQ(actual_pad, expected_pad);

    auto ins = seen.insert({tid, seq});
    ASSERT_TRUE(ins.second);  // No duplicates
  }

  ASSERT_EQ(line_count, kThreads * kRecordsPerThread);
  ASSERT_EQ(seen.size(), kThreads * kRecordsPerThread);

  unlink(temp_path);
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting json_line_test...\n";
  rgw::tier::transition::test_escape_json_string();
  rgw::tier::transition::test_format_ready_event();
  rgw::tier::transition::test_invalid_fd();
  rgw::tier::transition::test_stress_concurrent_writes();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All json_line tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
