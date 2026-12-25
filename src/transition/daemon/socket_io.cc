// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Low-level socket I/O, absolute timeouts, listen socket preparation, and inode-safe cleanup.
// Inputs/Outputs: File descriptors, byte buffers, deadlines, socket path/mode, and SocketIdentity.
// Ownership: Pure POSIX socket helper functions.
// What it does NOT do: Does not implement protocol decoding, does not spawn threads.

#include "socket_io.h"

#include <climits>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>

namespace rgw::tier::transition {

namespace {

int compute_wait_ms(Deadline deadline, std::chrono::steady_clock::time_point now) {
  if (now >= deadline) return 0;
  auto rem_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now).count();
  int64_t ms = (rem_ns + 999'999) / 1'000'000;
  if (ms < 1) ms = 1;
  if (ms > INT_MAX) ms = INT_MAX;
  return static_cast<int>(ms);
}

}  // namespace

// Invariant comment: read_exact enforces an absolute deadline across the entire read operation
// (header and payload). Partial reads or slow senders (e.g., 1 byte per 60 ms) cannot extend
// the deadline or monopolize worker threads indefinitely.
//
// Invariant comment: MSG_DONTWAIT is used instead of fcntl(O_NONBLOCK) to avoid mutating shared
// file descriptor flags while guaranteeing non-blocking reads following poll().
//
// Invariant comment: Socket deadlines are applied solely to frame transmission, never to backend
// SAL transitions. Large multi-gigabyte object transitions take execution time proportional to object
// size and cluster bandwidth; applying socket deadlines to SAL would prematurely abort legitimate operations.
ssize_t read_exact(int fd, uint8_t* buf, size_t count, Deadline deadline) {
  size_t total = 0;
  while (total < count) {
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      return -ETIMEDOUT;
    }
    int wait_ms = compute_wait_ms(deadline, now);
    struct pollfd pfd{fd, POLLIN, 0};
    int pr = poll(&pfd, 1, wait_ms);
    if (pr < 0) {
      if (errno == EINTR) continue;
      return -errno;
    }
    if (pr == 0) {
      continue;
    }

    ssize_t n = recv(fd, buf + total, count - total, MSG_DONTWAIT);
    if (n < 0) {
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
        continue;
      }
      return -errno;
    }
    if (n == 0) {
      // EOF before reading count bytes
      return 0;
    }
    total += static_cast<size_t>(n);
  }
  return static_cast<ssize_t>(total);
}

// Invariant comment: write_all enforces an absolute deadline across response transmission.
// MSG_NOSIGNAL prevents SIGPIPE signals when a client unexpectedly disconnects.
// MSG_DONTWAIT ensures the thread is never blocked indefinitely in send().
ssize_t write_all(int fd, const uint8_t* buf, size_t count, Deadline deadline) {
  size_t total = 0;
  while (total < count) {
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      return -ETIMEDOUT;
    }
    int wait_ms = compute_wait_ms(deadline, now);
    struct pollfd pfd{fd, POLLOUT, 0};
    int pr = poll(&pfd, 1, wait_ms);
    if (pr < 0) {
      if (errno == EINTR) continue;
      return -errno;
    }
    if (pr == 0) {
      continue;
    }

    ssize_t n = send(fd, buf + total, count - total, MSG_NOSIGNAL | MSG_DONTWAIT);
    if (n < 0) {
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
        continue;
      }
      return -errno;
    }
    if (n == 0) {
      // Stream sockets should not return 0 for positive count; treat as EAGAIN if encountered
      continue;
    }
    total += static_cast<size_t>(n);
  }
  return static_cast<ssize_t>(total);
}

int prepare_listen_socket(const std::string& path, mode_t mode, int backlog,
                          SocketIdentity* out_id, std::string* err_msg) {
  struct stat st;
  if (lstat(path.c_str(), &st) == 0) {
    if (S_ISSOCK(st.st_mode)) {
      // Safe to unlink existing socket because the daemon holds lock_path flock
      if (unlink(path.c_str()) != 0) {
        int err = errno;
        if (err_msg) *err_msg = "failed to unlink existing socket file: " + std::string(strerror(err));
        return -err;
      }
    } else {
      if (err_msg) *err_msg = "path exists and is not a Unix domain socket (refusing to unlink): " + path;
      return -EEXIST;
    }
  } else if (errno != ENOENT) {
    int err = errno;
    if (err_msg) *err_msg = "failed to stat socket path: " + std::string(strerror(err));
    return -err;
  }

  int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    int err = errno;
    if (err_msg) *err_msg = "failed to create AF_UNIX socket: " + std::string(strerror(err));
    return -err;
  }

  struct sockaddr_un sun;
  std::memset(&sun, 0, sizeof(sun));
  sun.sun_family = AF_UNIX;
  if (path.size() >= sizeof(sun.sun_path)) {
    close(fd);
    if (err_msg) *err_msg = "socket path exceeds maximum AF_UNIX path length: " + path;
    return -ENAMETOOLONG;
  }
  std::strncpy(sun.sun_path, path.c_str(), sizeof(sun.sun_path) - 1);

  if (bind(fd, reinterpret_cast<struct sockaddr*>(&sun), sizeof(sun)) < 0) {
    int err = errno;
    close(fd);
    if (err_msg) *err_msg = "failed to bind AF_UNIX socket: " + std::string(strerror(err));
    return -err;
  }

  if (chmod(path.c_str(), mode) < 0) {
    int err = errno;
    close(fd);
    unlink(path.c_str());
    if (err_msg) *err_msg = "failed to chmod AF_UNIX socket to " + std::to_string(mode) + ": " + std::string(strerror(err));
    return -err;
  }

  if (listen(fd, backlog) < 0) {
    int err = errno;
    close(fd);
    unlink(path.c_str());
    if (err_msg) *err_msg = "failed to listen on AF_UNIX socket: " + std::string(strerror(err));
    return -err;
  }

  if (out_id) {
    struct stat new_st;
    if (stat(path.c_str(), &new_st) == 0) {
      out_id->dev = new_st.st_dev;
      out_id->ino = new_st.st_ino;
    }
  }

  return fd;
}

void cleanup_listen_socket(const std::string& path, const SocketIdentity& expected_id) {
  struct stat st;
  if (stat(path.c_str(), &st) == 0) {
    if (S_ISSOCK(st.st_mode) && st.st_dev == expected_id.dev && st.st_ino == expected_id.ino) {
      unlink(path.c_str());
    }
  }
}

}  // namespace rgw::tier::transition
