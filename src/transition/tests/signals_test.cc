// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Standalone unit test for block_shutdown_signals.
// Inputs/Outputs: Signal mask verification across threads, SIGPIPE check, kill-sigtimedwait check.
// Ownership: Unit test.
// What it does NOT do: Does not run a full daemon lifecycle.

#include "daemon/signals.h"

#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "daemon/log_sink.h"
#include "test_main.h"

namespace rgw::tier::transition {

void test_signals_mask_and_delivery() {
  sigset_t blocked_mask;
  int r = block_shutdown_signals(&blocked_mask);
  ASSERT_EQ(r, 0);

  // 1. SIGPIPE disposition must be SIG_IGN
  struct sigaction old_sa{};
  ASSERT_EQ(sigaction(SIGPIPE, nullptr, &old_sa), 0);
  ASSERT_TRUE(old_sa.sa_handler == SIG_IGN);

  // SIGUSR1 disposition must remain unchanged (SIG_DFL)
  struct sigaction usr1_sa{};
  ASSERT_EQ(sigaction(SIGUSR1, nullptr, &usr1_sa), 0);
  ASSERT_TRUE(usr1_sa.sa_handler == SIG_DFL);
  ASSERT_FALSE(sigismember(&blocked_mask, SIGUSR1));

  // Create LogSink and start it (writer thread created)
  int pipe_fds[2];
  ASSERT_EQ(pipe(pipe_fds), 0);
  LogSink sink(pipe_fds[1], 16);
  sink.start();

  // Create an additional thread
  std::atomic<bool> thread_running{true};
  std::thread worker([&]() {
    while (thread_running.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  });

  // Small delay to ensure threads are created and running
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // 2. Read /proc/self/task/*/status and verify SigBlk contains SIGHUP(1), SIGINT(2), SIGTERM(15) -> 0x4003
  DIR* task_dir = opendir("/proc/self/task");
  ASSERT_TRUE(task_dir != nullptr);
  struct dirent* entry = nullptr;
  int checked_tasks = 0;

  while ((entry = readdir(task_dir)) != nullptr) {
    if (entry->d_name[0] == '.') continue;
    std::string path = std::string("/proc/self/task/") + entry->d_name + "/status";
    std::ifstream f(path);
    if (!f.is_open()) continue;

    std::string line;
    bool found_sigblk = false;
    uint64_t sigblk_val = 0;
    while (std::getline(f, line)) {
      if (line.rfind("SigBlk:", 0) == 0) {
        size_t colon = line.find(':');
        std::string val_str = line.substr(colon + 1);
        sigblk_val = std::stoull(val_str, nullptr, 16);
        found_sigblk = true;
        break;
      }
    }
    ASSERT_TRUE(found_sigblk);
    // 0x4003 = (1<<(1-1)) | (1<<(2-1)) | (1<<(15-1))
    ASSERT_EQ(sigblk_val & 0x4003ULL, 0x4003ULL);
    ++checked_tasks;
  }
  closedir(task_dir);
  // Main thread + LogSink writer thread + worker thread => at least 3 tasks
  ASSERT_TRUE(checked_tasks >= 3);

  // 3. Send kill(getpid(), SIGTERM) and verify sigtimedwait receives it while process remains alive
  ASSERT_EQ(kill(getpid(), SIGTERM), 0);

  struct timespec ts{};
  ts.tv_sec = 1;
  ts.tv_nsec = 0;
  siginfo_t info{};
  int received_sig = sigtimedwait(&blocked_mask, &info, &ts);
  ASSERT_EQ(received_sig, SIGTERM);

  thread_running.store(false);
  if (worker.joinable()) {
    worker.join();
  }
  sink.stop(std::chrono::steady_clock::now() + std::chrono::milliseconds(500));
  close(pipe_fds[0]);
  close(pipe_fds[1]);
}

void test_sigwait_subprocess() {
  pid_t pid = fork();
  ASSERT_TRUE(pid >= 0);
  if (pid == 0) {
    // Child process
    sigset_t sigmask;
    if (block_shutdown_signals(&sigmask) != 0) {
      std::_Exit(10);
    }

    std::atomic<bool> thread_mask_ok{false};
    std::atomic<bool> worker_ready{false};
    std::thread worker([&]() {
      sigset_t m;
      if (pthread_sigmask(SIG_BLOCK, nullptr, &m) == 0) {
        if (sigismember(&m, SIGHUP) && sigismember(&m, SIGINT) && sigismember(&m, SIGTERM)) {
          thread_mask_ok.store(true);
        }
      }
      worker_ready.store(true);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      kill(getpid(), SIGHUP);
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      kill(getpid(), SIGTERM);
    });

    while (!worker_ready.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    int sig1 = 0;
    int r1 = sigwait(&sigmask, &sig1);
    if (r1 != 0 || sig1 != SIGHUP) {
      std::_Exit(11);
    }

    int sig2 = 0;
    int r2 = sigwait(&sigmask, &sig2);
    if (r2 != 0 || sig2 != SIGTERM) {
      std::_Exit(12);
    }

    worker.join();
    if (!thread_mask_ok.load()) {
      std::_Exit(13);
    }

    std::_Exit(0);
  }

  int status = 0;
  pid_t waited = waitpid(pid, &status, 0);
  ASSERT_EQ(waited, pid);
  ASSERT_TRUE(WIFEXITED(status));
  ASSERT_EQ(WEXITSTATUS(status), 0);
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting signals_test...\n";
  rgw::tier::transition::test_signals_mask_and_delivery();
  rgw::tier::transition::test_sigwait_subprocess();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All signals tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
