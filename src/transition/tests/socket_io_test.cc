// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for low-level socket operations, absolute deadlines, prepare, and cleanup.
// Inputs/Outputs: Runs test cases and returns 0 if all pass.
// Ownership: Test program.
// What it does NOT do: Does not connect to live Ceph services.

#include "daemon/socket_io.h"
#include "tests/test_main.h"

#include <fcntl.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace rgw::tier::transition {

namespace {

void empty_sig_handler(int) {}

}  // namespace

void test_partial_before_deadline() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  std::thread writer([&]() {
    uint8_t chunk1[] = {1, 2, 3};
    uint8_t chunk2[] = {4, 5, 6, 7};
    [[maybe_unused]] auto w1 = write(sv[1], chunk1, sizeof(chunk1));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    [[maybe_unused]] auto w2 = write(sv[1], chunk2, sizeof(chunk2));
  });

  uint8_t buf[7];
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
  ssize_t n = read_exact(sv[0], buf, sizeof(buf), deadline);
  writer.join();

  ASSERT_EQ(n, 7);
  for (int i = 0; i < 7; ++i) {
    ASSERT_EQ(buf[i], i + 1);
  }

  close(sv[0]);
  close(sv[1]);
}

void test_socketpair_eof() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  uint8_t chunk[] = {1, 2, 3};
  [[maybe_unused]] auto w3 = write(sv[1], chunk, sizeof(chunk));
  close(sv[1]);

  uint8_t buf[10];
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
  ssize_t n = read_exact(sv[0], buf, sizeof(buf), deadline);
  ASSERT_EQ(n, 0);  // Premature EOF returns 0

  close(sv[0]);
}

void test_deadline_already_passed() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  // Write data into socket
  uint8_t data[] = "available";
  [[maybe_unused]] auto w4 = write(sv[1], data, sizeof(data));

  // Deadline in the past
  auto deadline = std::chrono::steady_clock::now() - std::chrono::milliseconds(1);
  uint8_t buf[10];
  ssize_t n = read_exact(sv[0], buf, sizeof(buf), deadline);
  ASSERT_EQ(n, -ETIMEDOUT);

  close(sv[0]);
  close(sv[1]);
}

void test_slow_sender_timeout() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  std::atomic<bool> stop_writer{false};
  std::thread writer([&]() {
    uint8_t b = 0xAA;
    while (!stop_writer.load()) {
      [[maybe_unused]] auto w5 = write(sv[1], &b, 1);
      std::this_thread::sleep_for(std::chrono::milliseconds(60));
    }
  });

  auto start = std::chrono::steady_clock::now();
  auto deadline = start + std::chrono::milliseconds(100);
  uint8_t buf[8];
  ssize_t n = read_exact(sv[0], buf, sizeof(buf), deadline);
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start).count();

  stop_writer.store(true);
  writer.join();

  ASSERT_EQ(n, -ETIMEDOUT);
  // Wide bounds for CI/slow machines: [100, 350) ms
  ASSERT_TRUE(elapsed_ms >= 100);
  ASSERT_TRUE(elapsed_ms < 350);

  close(sv[0]);
  close(sv[1]);
}

void test_shared_deadline_header_and_payload() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  std::atomic<bool> stop_writer{false};
  std::thread writer([&]() {
    // Send 12 byte header immediately
    uint8_t hdr[12] = {0};
    [[maybe_unused]] auto w6 = write(sv[1], hdr, 12);
    // Then slow payload: 1 byte every 60 ms
    uint8_t b = 0xBB;
    while (!stop_writer.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(60));
      [[maybe_unused]] auto w7 = write(sv[1], &b, 1);
    }
  });

  auto start = std::chrono::steady_clock::now();
  auto deadline = start + std::chrono::milliseconds(200);

  uint8_t hdr_buf[12];
  ssize_t n1 = read_exact(sv[0], hdr_buf, 12, deadline);
  ASSERT_EQ(n1, 12);

  uint8_t payload_buf[16];
  ssize_t n2 = read_exact(sv[0], payload_buf, 16, deadline);
  auto total_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start).count();

  stop_writer.store(true);
  writer.join();

  ASSERT_EQ(n2, -ETIMEDOUT);
  ASSERT_TRUE(total_ms < 450);

  close(sv[0]);
  close(sv[1]);
}

void test_eintr_does_not_reset_deadline() {
  struct sigaction sa;
  std::memset(&sa, 0, sizeof(sa));
  sa.sa_handler = empty_sig_handler;
  sigemptyset(&sa.sa_mask);
  // Do NOT set SA_RESTART so signals interrupt poll/read
  sa.sa_flags = 0;
  sigaction(SIGUSR1, &sa, nullptr);

  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  std::atomic<bool> stop_killer{false};
  pthread_t reader_tid = pthread_self();

  auto start = std::chrono::steady_clock::now();
  auto deadline = start + std::chrono::milliseconds(200);

  std::thread killer([&]() {
    while (!stop_killer.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(30));
      if (!stop_killer.load()) {
        pthread_kill(reader_tid, SIGUSR1);
      }
    }
  });

  uint8_t buf[10];
  ssize_t n = read_exact(sv[0], buf, sizeof(buf), deadline);
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start).count();

  stop_killer.store(true);
  killer.join();

  ASSERT_EQ(n, -ETIMEDOUT);
  ASSERT_TRUE(elapsed_ms >= 200);
  ASSERT_TRUE(elapsed_ms < 450);

  close(sv[0]);
  close(sv[1]);
}

void test_slow_receiver_timeout() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  // Buffer large enough to fill socket buffers (8 MiB)
  const size_t kSize = 8 * 1024 * 1024;
  std::vector<uint8_t> data(kSize, 0x55);

  auto start = std::chrono::steady_clock::now();
  auto deadline = start + std::chrono::milliseconds(100);
  ssize_t n = write_all(sv[1], data.data(), data.size(), deadline);
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start).count();

  ASSERT_EQ(n, -ETIMEDOUT);
  ASSERT_TRUE(elapsed_ms >= 100);
  ASSERT_TRUE(elapsed_ms < 350);

  close(sv[0]);
  close(sv[1]);
}

void test_receiver_slow_but_finishes_before_deadline() {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  const size_t kSize = 1024 * 1024;  // 1 MiB
  std::vector<uint8_t> data(kSize, 0x33);

  std::thread reader([&]() {
    std::vector<uint8_t> r_buf(64 * 1024);
    size_t total = 0;
    while (total < kSize) {
      ssize_t r = read(sv[0], r_buf.data(), r_buf.size());
      if (r <= 0) break;
      total += r;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  });

  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(3000);
  ssize_t n = write_all(sv[1], data.data(), data.size(), deadline);
  reader.join();

  ASSERT_EQ(n, static_cast<ssize_t>(kSize));

  close(sv[0]);
  close(sv[1]);
}

void test_write_to_closed_peer_epipe() {
  signal(SIGPIPE, SIG_IGN);

  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);
  close(sv[0]);  // Close reader immediately

  uint8_t data[] = "test data";
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
  ssize_t n = write_all(sv[1], data, sizeof(data), deadline);
  ASSERT_EQ(n, -EPIPE);

  close(sv[1]);
}

void test_prepare_and_cleanup_socket() {
  const std::string tmp_sock = "/tmp/test_transition_socket_" + std::to_string(getpid()) + ".sock";
  const std::string tmp_reg = "/tmp/test_transition_regular_" + std::to_string(getpid()) + ".txt";
  const std::string tmp_sym = "/tmp/test_transition_symlink_" + std::to_string(getpid()) + ".lnk";

  unlink(tmp_sock.c_str());
  unlink(tmp_reg.c_str());
  unlink(tmp_sym.c_str());

  // 1. Regular file exists at socket path -> prepare must refuse to unlink
  int fd_reg = open(tmp_reg.c_str(), O_CREAT | O_WRONLY, 0600);
  ASSERT_TRUE(fd_reg >= 0);
  close(fd_reg);

  SocketIdentity id;
  std::string err;
  int res = prepare_listen_socket(tmp_reg, 0660, 16, &id, &err);
  ASSERT_EQ(res, -EEXIST);
  unlink(tmp_reg.c_str());

  // 2. Prepare new socket cleanly
  int listen_fd = prepare_listen_socket(tmp_sock, 0660, 16, &id, &err);
  ASSERT_TRUE(listen_fd >= 0);
  ASSERT_TRUE(id.ino > 0);

  struct stat st;
  ASSERT_EQ(stat(tmp_sock.c_str(), &st), 0);
  ASSERT_EQ(st.st_ino, id.ino);

  // 3. Stale socket at path: calling prepare again must unlink the stale socket and rebind
  close(listen_fd);
  SocketIdentity id2;
  int listen_fd2 = prepare_listen_socket(tmp_sock, 0660, 16, &id2, &err);
  ASSERT_TRUE(listen_fd2 >= 0);
  ASSERT_TRUE(id2.ino > 0);

  // 4. Inode safe cleanup: cleaning up with mismatched id must NOT remove socket
  SocketIdentity mismatched_id = id2;
  mismatched_id.ino += 99999;
  cleanup_listen_socket(tmp_sock, mismatched_id);
  ASSERT_EQ(stat(tmp_sock.c_str(), &st), 0);  // still exists!

  // Cleanup with matching id removes the socket
  close(listen_fd2);
  cleanup_listen_socket(tmp_sock, id2);
  ASSERT_NE(stat(tmp_sock.c_str(), &st), 0);  // removed
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting socket_io_test...\n";
  rgw::tier::transition::test_partial_before_deadline();
  rgw::tier::transition::test_socketpair_eof();
  rgw::tier::transition::test_deadline_already_passed();
  rgw::tier::transition::test_slow_sender_timeout();
  rgw::tier::transition::test_shared_deadline_header_and_payload();
  rgw::tier::transition::test_eintr_does_not_reset_deadline();
  rgw::tier::transition::test_slow_receiver_timeout();
  rgw::tier::transition::test_receiver_slow_but_finishes_before_deadline();
  rgw::tier::transition::test_write_to_closed_peer_epipe();
  rgw::tier::transition::test_prepare_and_cleanup_socket();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All socket_io tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
