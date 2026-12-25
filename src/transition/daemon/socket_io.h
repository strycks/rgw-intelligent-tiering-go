// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Low-level socket I/O, absolute timeouts, listen socket preparation, and inode-safe cleanup.
// Inputs/Outputs: File descriptors, byte buffers, deadlines, socket path/mode, and SocketIdentity.
// Ownership: Pure POSIX socket helper functions.
// What it does NOT do: Does not implement protocol decoding, does not spawn threads.

#ifndef RGW_TIER_TRANSITION_DAEMON_SOCKET_IO_H_
#define RGW_TIER_TRANSITION_DAEMON_SOCKET_IO_H_

#include <sys/stat.h>
#include <sys/types.h>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

namespace rgw::tier::transition {

using Deadline = std::chrono::steady_clock::time_point;

struct SocketIdentity {
  dev_t dev{0};
  ino_t ino{0};
};

// Reads exactly `count` bytes before `deadline`.
// Returns count on success, 0 on premature EOF before count bytes, -ETIMEDOUT when the deadline passes,
// or another negative errno. EINTR and partial reads never extend the deadline.
ssize_t read_exact(int fd, uint8_t* buf, size_t count, Deadline deadline);

// Writes all `count` bytes before `deadline` using MSG_NOSIGNAL.
// Returns count on success, -ETIMEDOUT when the deadline passes, or another negative errno.
ssize_t write_all(int fd, const uint8_t* buf, size_t count, Deadline deadline);

// Prepares and binds an AF_UNIX stream socket at path.
// Safely unlinks existing stale socket files while refusing to remove regular files or symlinks.
// Records (st_dev, st_ino) into out_id for subsequent safe cleanup.
int prepare_listen_socket(const std::string& path, mode_t mode, int backlog,
                          SocketIdentity* out_id, std::string* err_msg);

// Cleans up the socket at path only if the current file is a socket matching expected_id.
void cleanup_listen_socket(const std::string& path, const SocketIdentity& expected_id);

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_SOCKET_IO_H_
