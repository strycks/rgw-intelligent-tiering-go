// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Signal masking and process-wide signal configuration.
// Inputs/Outputs: Masks shutdown signals and ignores SIGPIPE in caller.
// Ownership: Pure POSIX signal operations.
// What it does NOT do: Does not run a signal loop, does not invoke handlers.

#ifndef RGW_TIER_TRANSITION_DAEMON_SIGNALS_H_
#define RGW_TIER_TRANSITION_DAEMON_SIGNALS_H_

#include <csignal>

namespace rgw::tier::transition {

// Ignores SIGPIPE and blocks SIGTERM, SIGINT and SIGHUP in the calling thread.
// Must be called from main() before any thread is created so every thread inherits the mask.
// Returns 0 or a negative errno; on error nothing is guaranteed about the mask.
int block_shutdown_signals(sigset_t* out_set) noexcept;

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_SIGNALS_H_
