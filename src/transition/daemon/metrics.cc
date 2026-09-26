// Responsibility: Metrics recording and stable JSON line formatting.
// Inputs/Outputs: Operation outcomes -> updated atomics; metrics snapshot -> single-line JSON.
// Ownership: Pure metrics implementation.
// What it does NOT do: Does not write to stdout directly.

#include "metrics.h"
#include "json_line.h"

#include <chrono>
#include <ctime>
#include <iomanip>
#include <sstream>

namespace rgw::tier::transition {

void record_outcome(Metrics& m, Op op, Outcome outcome, uint64_t size, uint64_t duration_us) {
  if (op == Op::Discover) {
    m.discover_total.fetch_add(1, std::memory_order_relaxed);
  } else if (op == Op::Transition) {
    m.transition_total.fetch_add(1, std::memory_order_relaxed);
    m.transition_duration_us_sum.fetch_add(duration_us, std::memory_order_relaxed);

    uint64_t current_max = m.transition_duration_us_max.load(std::memory_order_relaxed);
    while (duration_us > current_max &&
           !m.transition_duration_us_max.compare_exchange_weak(
               current_max, duration_us, std::memory_order_relaxed)) {
    }
  }

  switch (outcome) {
    case Outcome::Discovered:
      m.outcome_discovered.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Completed:
      m.outcome_completed.fetch_add(1, std::memory_order_relaxed);
      m.completed_bytes.fetch_add(size, std::memory_order_relaxed);
      break;
    case Outcome::AlreadyInTarget:
      m.outcome_already_in_target.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Stale:
      m.outcome_stale.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::NotFound:
      m.outcome_not_found.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Busy:
      m.outcome_busy.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Overloaded:
      m.overloaded.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Retryable:
      m.outcome_retryable.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Unknown:
      m.outcome_unknown.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::InvalidRequest:
      m.outcome_invalid_request.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::Unsupported:
      m.outcome_unsupported.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::InternalError:
      m.outcome_internal_error.fetch_add(1, std::memory_order_relaxed);
      break;
    case Outcome::ShuttingDown:
      m.shutting_down_replies.fetch_add(1, std::memory_order_relaxed);
      break;
  }
}

std::string format_metrics_json(const Metrics& m, std::string_view ts) {
  std::ostringstream oss;
  oss << R"({"event":"metrics","ts":")" << escape_json_string(ts) << R"(",)"
      << R"("ready":)" << m.ready.load(std::memory_order_relaxed) << R"(,)"
      << R"("connections_accepted":)" << m.connections_accepted.load(std::memory_order_relaxed) << R"(,)"
      << R"("requests_truncated":)" << m.requests_truncated.load(std::memory_order_relaxed) << R"(,)"
      << R"("requests_invalid":)" << m.requests_invalid.load(std::memory_order_relaxed) << R"(,)"
      << R"("response_write_failures":)" << m.response_write_failures.load(std::memory_order_relaxed) << R"(,)"
      << R"("overloaded":)" << m.overloaded.load(std::memory_order_relaxed) << R"(,)"
      << R"("shutting_down_replies":)" << m.shutting_down_replies.load(std::memory_order_relaxed) << R"(,)"
      << R"("discover_total":)" << m.discover_total.load(std::memory_order_relaxed) << R"(,)"
      << R"("transition_total":)" << m.transition_total.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_discovered":)" << m.outcome_discovered.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_completed":)" << m.outcome_completed.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_already_in_target":)" << m.outcome_already_in_target.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_stale":)" << m.outcome_stale.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_not_found":)" << m.outcome_not_found.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_busy":)" << m.outcome_busy.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_retryable":)" << m.outcome_retryable.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_unknown":)" << m.outcome_unknown.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_invalid_request":)" << m.outcome_invalid_request.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_unsupported":)" << m.outcome_unsupported.load(std::memory_order_relaxed) << R"(,)"
      << R"("outcome_internal_error":)" << m.outcome_internal_error.load(std::memory_order_relaxed) << R"(,)"
      << R"("completed_bytes":)" << m.completed_bytes.load(std::memory_order_relaxed) << R"(,)"
      << R"("transition_duration_us_sum":)" << m.transition_duration_us_sum.load(std::memory_order_relaxed) << R"(,)"
      << R"("transition_duration_us_max":)" << m.transition_duration_us_max.load(std::memory_order_relaxed) << R"(,)"
      << R"("inflight":)" << m.inflight.load(std::memory_order_relaxed) << R"(,)"
      << R"("queue_depth":)" << m.queue_depth.load(std::memory_order_relaxed) << R"(,)"
      << R"("busy_workers":)" << m.busy_workers.load(std::memory_order_relaxed) << R"(,)"
      << R"("log_records_dropped":)" << m.log_records_dropped.load(std::memory_order_relaxed) << R"(,)"
      << R"("log_write_errors":)" << m.log_write_errors.load(std::memory_order_relaxed) << R"(,)"
      << R"("requests_timed_out":)" << m.requests_timed_out.load(std::memory_order_relaxed) << R"(})";
  return oss.str();
}

std::string format_transition_log_json(std::string_view job_id,
                                       Outcome outcome,
                                       int32_t error_code,
                                       uint64_t duration_us,
                                       uint64_t size,
                                       std::string_view target,
                                       std::string_view storage_class,
                                       std::string_view decision) {
  std::ostringstream oss;
  oss << R"({"event":"transition",)"
      << R"("job_id":")" << escape_json_string(job_id) << R"(",)"
      << R"("outcome":")" << outcome_to_string(outcome) << R"(",)"
      << R"("error_code":)" << error_code << R"(,)"
      << R"("duration_us":)" << duration_us << R"(,)"
      << R"("size":)" << size << R"(,)"
      << R"("target":")" << escape_json_string(target) << R"(",)"
      << R"("storage_class":")" << escape_json_string(storage_class) << R"(",)"
      << R"("decision":")" << escape_json_string(decision) << R"("})";
  return oss.str();
}

std::string current_utc_timestamp() {
  const auto now = std::chrono::system_clock::now();
  const std::time_t t = std::chrono::system_clock::to_time_t(now);
  std::tm tm_buf;
  gmtime_r(&t, &tm_buf);
  std::ostringstream oss;
  oss << std::put_time(&tm_buf, "%Y-%m-%dT%H:%M:%SZ");
  return oss.str();
}

}  // namespace rgw::tier::transition
