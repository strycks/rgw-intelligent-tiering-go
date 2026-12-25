// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Ceph SAL backend interface for discovery and native transition.
// Inputs/Outputs: Config -> SalContext; Request -> Response via Ceph SAL.
// Ownership: Manages Driver lifecycle and invokes native RGW transitions.
// What it does NOT do: Does not bind Unix sockets or manage worker concurrency queues.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §6.3, docs/PLANS/transition-nopostcheck/PLAN_v1.md §5

#ifndef RGW_TIER_TRANSITION_DAEMON_SAL_BACKEND_H_
#define RGW_TIER_TRANSITION_DAEMON_SAL_BACKEND_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <boost/intrusive_ptr.hpp>

#include "common/ceph_context.h"
#include "config.h"
#include "inflight.h"
#include "index_lookup.h"
#include "metrics.h"
#include "protocol.h"

namespace rgw::sal {
class Driver;
}

namespace rgw::tier::transition {

struct SalContext {
  std::vector<std::string> args_storage;
  std::vector<const char*> args;
  boost::intrusive_ptr<CephContext> cct;
  rgw::sal::Driver* driver{nullptr};
  uint32_t log_op_flags{0};
  const Config* config{nullptr};
};

// Initializes CephContext and SAL Driver from Config parameters.
int init_sal(const Config& cfg, SalContext* out_ctx, std::string* err_msg);

// Safely closes SAL Driver and releases CephContext.
void shutdown_sal(SalContext* ctx);

struct DiscoverResult {
  Response response;
  LookupTrace trace;
};

struct TransitionResult {
  Response response;
  std::string_view decision;  // static string literal from the list in Section 5.3.1/5.3.3
  LookupTrace trace;
  TransitionPhases phases;
};

// Executes DISCOVER operation and returns snapshot and lookup trace.
DiscoverResult execute_discover(SalContext* ctx, const Request& req, int worker_id);

// Executes TRANSITION operation and returns classified Outcome, decision, trace, and phases.
TransitionResult execute_transition(SalContext* ctx, const Request& req, int worker_id,
                                    InflightSet& inflight, std::atomic<bool>& shutting_down);

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_SAL_BACKEND_H_
