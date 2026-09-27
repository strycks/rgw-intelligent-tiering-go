#!/usr/bin/env bash
# selftest_cases.sh — Stub cases for runner and harness self-validation per FIX_v4 §6.7.
#
# Responsibility: Provides simulated test cases exercising pass, fail, error,
# signal, timeout, background PID management, and bucket cleanup branches.
# Inputs/Outputs: Called by run.sh under IT_SELFTEST=1 -> outputs to $CURRENT_CASE_DIR.
# Ownership: Integration harness self-test suite.
# What it does NOT do: Does not make Ceph or S3 calls.

set -euo pipefail

SELFTEST_CASES=(
  SELF_PASS
  SELF_FAIL
  SELF_INCONCLUSIVE
  SELF_ERROR
  SELF_NOSTATUS
  SELF_SIGNAL
  SELF_BG
  SELF_BUCKET_FAIL
  SELF_BUCKET_PASS
  SELF_LOG
)

case_SELF_PASS() {
  record_assertion "PASS" "self_test" "1" "1" "selftest"
}

case_SELF_FAIL() {
  record_assertion "FAIL" "self_test" "0" "1" "selftest"
}

case_SELF_INCONCLUSIVE() {
  mark_inconclusive "simulated inconclusive"
}

case_SELF_ERROR() {
  false
  record_assertion "PASS" "unreachable_after_error" "1" "1" "selftest"
}

case_SELF_NOSTATUS() {
  # Returns 0 without recording any assertions
  :
}

case_SELF_SIGNAL() {
  sleep 300 &
  local bg_pid=$!
  register_bg_pid "$bg_pid"

  if [ -n "${IT_RUNNER_PID:-}" ]; then
    kill -TERM "$IT_RUNNER_PID"
  fi
  sleep 2
  record_assertion "PASS" "unreachable_after_signal" "1" "1" "selftest"
}

case_SELF_BG() {
  sleep 300 &
  local bg1=$!
  register_bg_pid "$bg1"

  sleep 300 &
  local bg2=$!
  register_bg_pid "$bg2"
  kill -STOP "$bg2"
  register_stopped_pid "$bg2"

  false
}

case_SELF_BUCKET_FAIL() {
  register_owned_bucket "b-fail"
  record_assertion "FAIL" "bucket_fail_test" "0" "1" "selftest"
}

case_SELF_BUCKET_PASS() {
  register_owned_bucket "b-pass"
  record_assertion "PASS" "bucket_pass_test" "1" "1" "selftest"
}

case_SELF_LOG() {
  local out_file="$CURRENT_CASE_DIR/daemon.stdout"
  (
    sleep 1
    echo '{"event":"transition","job_id":"job_selftest_log","decision":"row5"}' >> "$out_file"
  ) &
  register_bg_pid $!

  assert_decision "job_selftest_log" "row5" "$out_file"
}
