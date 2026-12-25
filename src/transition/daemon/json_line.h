// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Atomically serialized line-delimited JSON output to file descriptors.
// Inputs/Outputs: JSON string_view -> atomically written line terminated by '\n' to fd/stdout.
// Ownership: Pure utility library; owns process-wide write mutex for serialized records.
// What it does NOT do: Does not format application business logic; does not manage sockets.

#ifndef RGW_TIER_TRANSITION_DAEMON_JSON_LINE_H_
#define RGW_TIER_TRANSITION_DAEMON_JSON_LINE_H_

#include <cstddef>
#include <string>
#include <string_view>

namespace rgw::tier::transition {

// Full JSON string escaping: \" \\ \b \f \n \r \t, other bytes < 0x20 as \u00XX.
// Bytes >= 0x80 pass through unchanged (inputs are validated UTF-8/ASCII upstream).
std::string escape_json_string(std::string_view s);

// Writes line + '\n' to fd with a single serialized write sequence.
// A process-wide mutex serializes records; partial writes and EINTR are retried.
// Returns 0 on success or -errno. Never throws.
int write_json_line(int fd, std::string_view line) noexcept;


// Formats the daemon startup "ready" event JSON.
std::string format_ready_event_json(std::string_view version,
                                    size_t worker_threads,
                                    std::string_view socket_path,
                                    bool test_hooks);

// Formats the daemon forced shutdown event JSON with inflight count.
std::string format_shutdown_forced_json(size_t inflight);

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_JSON_LINE_H_
