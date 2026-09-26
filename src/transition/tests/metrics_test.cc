// Responsibility: Unit tests for metrics atomics, JSON line formatting, and escaping.
// Inputs/Outputs: Runs test cases and returns 0 if all pass.
// Ownership: Test program.
// What it does NOT do: Does not expose metrics over sockets.

#include "daemon/metrics.h"
#include "tests/test_main.h"

#include <string>

namespace rgw::tier::transition {

void test_metrics_json_format() {
  Metrics m;
  m.ready.store(1);
  m.connections_accepted.store(5);
  m.discover_total.store(2);
  m.transition_total.store(3);
  m.outcome_discovered.store(2);
  m.outcome_completed.store(2);
  m.outcome_stale.store(1);
  m.completed_bytes.store(2097152);
  m.transition_duration_us_sum.store(5000000);
  m.transition_duration_us_max.store(3000000);
  m.inflight.store(0);
  m.queue_depth.store(1);
  m.busy_workers.store(1);

  std::string json = format_metrics_json(m, "2026-09-24T10:00:00Z");

  const std::string expected =
      R"({"event":"metrics","ts":"2026-09-24T10:00:00Z","ready":1,"connections_accepted":5,"requests_truncated":0,"requests_invalid":0,"response_write_failures":0,"overloaded":0,"shutting_down_replies":0,"discover_total":2,"transition_total":3,"outcome_discovered":2,"outcome_completed":2,"outcome_already_in_target":0,"outcome_stale":1,"outcome_not_found":0,"outcome_busy":0,"outcome_retryable":0,"outcome_unknown":0,"outcome_invalid_request":0,"outcome_unsupported":0,"outcome_internal_error":0,"completed_bytes":2097152,"transition_duration_us_sum":5000000,"transition_duration_us_max":3000000,"inflight":0,"queue_depth":1,"busy_workers":1,"log_records_dropped":0,"log_write_errors":0,"requests_timed_out":0})";

  ASSERT_EQ(json, expected);
}

void test_record_outcome_updates() {
  Metrics m;
  record_outcome(m, Op::Discover, Outcome::Discovered, 0, 100);
  ASSERT_EQ(m.discover_total.load(), 1);
  ASSERT_EQ(m.outcome_discovered.load(), 1);

  record_outcome(m, Op::Transition, Outcome::Completed, 1048576, 500);
  ASSERT_EQ(m.transition_total.load(), 1);
  ASSERT_EQ(m.outcome_completed.load(), 1);
  ASSERT_EQ(m.completed_bytes.load(), 1048576);
  ASSERT_EQ(m.transition_duration_us_sum.load(), 500);
  ASSERT_EQ(m.transition_duration_us_max.load(), 500);

  // Transition with larger duration updates max
  record_outcome(m, Op::Transition, Outcome::Completed, 1048576, 800);
  ASSERT_EQ(m.transition_total.load(), 2);
  ASSERT_EQ(m.completed_bytes.load(), 2097152);
  ASSERT_EQ(m.transition_duration_us_sum.load(), 1300);
  ASSERT_EQ(m.transition_duration_us_max.load(), 800);

  // Transition with smaller duration does not lower max
  record_outcome(m, Op::Transition, Outcome::Stale, 0, 300);
  ASSERT_EQ(m.outcome_stale.load(), 1);
  ASSERT_EQ(m.transition_duration_us_max.load(), 800);
}

void test_transition_log_json_format() {
  std::string log = format_transition_log_json(
      R"(job-"1")", Outcome::Completed, 0, 2500000, 1048576, "COLD", "COLD", "row5");

  const std::string expected =
      R"({"event":"transition","job_id":"job-\"1\"","outcome":"COMPLETED","error_code":0,"duration_us":2500000,"size":1048576,"target":"COLD","storage_class":"COLD","decision":"row5"})";

  ASSERT_EQ(log, expected);
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting metrics_test...\n";
  rgw::tier::transition::test_metrics_json_format();
  rgw::tier::transition::test_record_outcome_updates();
  rgw::tier::transition::test_transition_log_json_format();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All metrics tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
