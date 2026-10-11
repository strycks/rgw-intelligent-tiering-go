// Responsibility: Atomic counters, gauge metrics, and stable JSON formatters for metrics and logs.
// Inputs/Outputs: Operation outcomes -> updated atomics; metrics snapshot -> single-line JSON.
// Ownership: Thread-safe metrics repository.
// What it does NOT do: Does not expose HTTP endpoints, does not write directly to disk files.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §5

#ifndef RGW_TIER_TRANSITION_DAEMON_METRICS_H_
#define RGW_TIER_TRANSITION_DAEMON_METRICS_H_

#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>

#include "index_lookup.h"
#include "protocol.h"

namespace rgw::tier::transition {

struct Metrics {
  // Gauges
  std::atomic<uint64_t> ready{0};
  std::atomic<uint64_t> inflight{0};
  std::atomic<uint64_t> queue_depth{0};
  std::atomic<uint64_t> busy_workers{0};
  std::atomic<uint64_t> log_records_dropped{0};
  std::atomic<uint64_t> log_write_errors{0};
  std::atomic<uint64_t> requests_timed_out{0};

  // Cumulative counters
  std::atomic<uint64_t> connections_accepted{0};
  std::atomic<uint64_t> requests_truncated{0};
  std::atomic<uint64_t> requests_invalid{0};
  std::atomic<uint64_t> response_write_failures{0};
  std::atomic<uint64_t> overloaded{0};
  std::atomic<uint64_t> shutting_down_replies{0};

  std::atomic<uint64_t> discover_total{0};
  std::atomic<uint64_t> transition_total{0};

  std::atomic<uint64_t> outcome_discovered{0};
  std::atomic<uint64_t> outcome_completed{0};
  std::atomic<uint64_t> outcome_already_in_target{0};
  std::atomic<uint64_t> outcome_stale{0};
  std::atomic<uint64_t> outcome_not_found{0};
  std::atomic<uint64_t> outcome_busy{0};
  std::atomic<uint64_t> outcome_retryable{0};
  std::atomic<uint64_t> outcome_unknown{0};
  std::atomic<uint64_t> outcome_invalid_request{0};
  std::atomic<uint64_t> outcome_unsupported{0};
  std::atomic<uint64_t> outcome_internal_error{0};

  std::atomic<uint64_t> completed_bytes{0};
  std::atomic<uint64_t> transition_duration_us_sum{0};
  std::atomic<uint64_t> transition_duration_us_max{0};

  // Point lookup counters and timing (§5.1)
  std::atomic<uint64_t> lookup_point{0};
  std::atomic<uint64_t> lookup_point_not_found{0};
  std::atomic<uint64_t> lookup_fallback_absent{0};
  std::atomic<uint64_t> lookup_fallback_pending{0};
  std::atomic<uint64_t> lookup_fallback_mismatch{0};
  std::atomic<uint64_t> lookup_fallback_error{0};
  std::atomic<uint64_t> lookup_list{0};
  std::atomic<uint64_t> index_lookup_us_sum{0};
  std::atomic<uint64_t> index_lookup_us_max{0};
  std::atomic<uint64_t> transition_precheck_us_sum{0};
  std::atomic<uint64_t> transition_precheck_us_max{0};
  std::atomic<uint64_t> transition_copy_us_sum{0};
  std::atomic<uint64_t> transition_copy_us_max{0};
  std::atomic<uint64_t> transition_postcheck_us_sum{0};
  std::atomic<uint64_t> transition_postcheck_us_max{0};
};

struct TransitionPhases {
  uint64_t precheck_us{0};   // execute_transition start -> just before obj->transition(); or until early return
  uint64_t copy_us{0};       // obj->transition() call; 0 if not reached
  uint64_t postcheck_us{0};  // run_post_check() call; 0 if not reached
};

// Records operation execution metrics atomically.
void record_outcome(Metrics& m, Op op, Outcome outcome, uint64_t size, uint64_t duration_us);

// Path None records nothing. Otherwise increments lookup_<path> and adds lookup_us to sum/max.
void record_lookup(Metrics& m, const LookupTrace& t);

// Adds each non-zero phase to its sum/max. Called only for TRANSITION.
void record_transition_phases(Metrics& m, const TransitionPhases& p);

// Formats cumulative metrics into a single-line JSON string according to Section 15.1.
std::string format_metrics_json(const Metrics& m, std::string_view ts);

// Formats a single transition operation log entry into a single-line JSON string according to Section 15.2.
// Escapes job_id and ensures no sensitive keys or tenant/bucket identities are logged.
std::string format_transition_log_json(std::string_view job_id,
                                       Outcome outcome,
                                       int32_t error_code,
                                       uint64_t duration_us,
                                       uint64_t size,
                                       std::string_view target,
                                       std::string_view storage_class,
                                       std::string_view decision,
                                       const LookupTrace& trace = {},
                                       const TransitionPhases& phases = {});

// Formats a single discover operation log entry into a single-line JSON string according to Section 5.2.
std::string format_discover_log_json(std::string_view job_id,
                                     Outcome outcome,
                                     int32_t error_code,
                                     uint64_t duration_us,
                                     const LookupTrace& trace);

// Returns current UTC timestamp in ISO 8601 format (e.g. "2026-09-24T10:00:00Z").
std::string current_utc_timestamp();

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_METRICS_H_
