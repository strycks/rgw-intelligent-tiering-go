// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Implementation of test hook pause points for race testing.
// Inputs/Outputs: Environment variable -> pause/release file synchronization.
// Ownership: Test instrumentation; only compiled when TRANSITIOND_TEST_HOOKS is defined.
// What it does NOT do: Does not log sensitive object keys, tenants, or bucket identities.

#include "test_hooks.h"

#ifdef TRANSITIOND_TEST_HOOKS

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

namespace rgw::tier::transition::test_hooks {

namespace {

bool s_enabled = false;
bool s_probe_enabled = false;
std::string s_pause_dir;

}  // namespace

bool enabled() noexcept {
  return s_enabled;
}

bool null_raw_head_probe_enabled() noexcept {
  return s_probe_enabled;
}

void init_from_env() {
  s_enabled = false;
  s_probe_enabled = false;
  s_pause_dir.clear();

  const char* env_probe = std::getenv("RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE");
  if (env_probe && std::strcmp(env_probe, "1") == 0) {
    s_probe_enabled = true;
    std::cerr << "rgw-tier-transitiond: null raw head probe enabled [RGW_TIER_TRANSITIOND_TEST_HOOKS_BUILD]\n";
  }

  const char* env_dir = std::getenv("RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR");
  if (!env_dir || *env_dir == '\0') {
    return;
  }

  std::string dir(env_dir);
  if (dir.empty() || dir[0] != '/') {
    std::cerr << "rgw-tier-transitiond: test hook pause dir invalid; hooks disabled\n";
    return;
  }

  struct stat st;
  if (stat(dir.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
    std::cerr << "rgw-tier-transitiond: test hook pause dir invalid; hooks disabled\n";
    return;
  }

  s_pause_dir = dir;
  s_enabled = true;

  // Emit banner containing RGW_TIER_TRANSITIOND_TEST_HOOKS_BUILD marker so it is present in binary symbols/text.
  std::cerr << "rgw-tier-transitiond: test hooks enabled [RGW_TIER_TRANSITIOND_TEST_HOOKS_BUILD], pause dir="
            << s_pause_dir << "\n";
}

void pause_point(const char* name) {
  if (!s_enabled || s_pause_dir.empty() || !name) {
    return;
  }

  std::string arm = s_pause_dir + "/" + name + ".arm";
  std::string reached = s_pause_dir + "/" + name + ".reached";
  std::string release = s_pause_dir + "/" + name + ".release";

  // Invariant comment:
  // Atomic unlink ensures that exactly one request consumes one arm signal.
  if (unlink(arm.c_str()) != 0) {
    return;
  }

  // Ensure no stale release marker exists from a prior operation before publishing reached
  unlink(release.c_str());
  unlink(reached.c_str());

  int fd = open(reached.c_str(), O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0644);
  if (fd >= 0) {
    close(fd);
  }

  constexpr auto kMaxWait = std::chrono::seconds(120);
  constexpr auto kPollInterval = std::chrono::milliseconds(10);
  const auto start = std::chrono::steady_clock::now();

  while (std::chrono::steady_clock::now() - start < kMaxWait) {
    if (access(release.c_str(), F_OK) == 0) {
      unlink(release.c_str());
      unlink(reached.c_str());
      return;
    }
    std::this_thread::sleep_for(kPollInterval);
  }

  std::cerr << "rgw-tier-transitiond: test hook release timeout for " << name << std::endl;
  unlink(reached.c_str());
}

}  // namespace rgw::tier::transition::test_hooks

#endif  // TRANSITIOND_TEST_HOOKS
