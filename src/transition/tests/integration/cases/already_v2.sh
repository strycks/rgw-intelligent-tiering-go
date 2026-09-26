#!/usr/bin/env bash
# already_v2.sh — ALREADY_IN_TARGET test cases (A1..A3) per FIX_v2.md Section 9.5.
#
# Responsibility: Verifies ALREADY_IN_TARGET head-verification and null-noncurrent fencing.
# Inputs/Outputs: Environment from lib.sh -> evidence under $IT_WS/evidence/A*/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify daemon binary or Ceph configuration.

set -euo pipefail

run_already_v2_tests() {
  local cfg="$IT_WS/run/config_already.json"
  it_config "$cfg"

  local pause_dir="$IT_WS/pause"
  rm -rf "$pause_dir"
  mkdir -p "$pause_dir"

  # Case A1: Unversioned G1 already COLD. Arm precheck. TRANSITION -> COLD with expected G1.
  # During pause: PUT G2 with class COLD.
  case_begin "A1"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-a1"
  echo "content-a1-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Baseline transition to COLD
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_transition"
  local init_resp="$CURRENT_CASE_DIR/responses/init_transition.json"
  local g1_mtime
  g1_mtime="$(jq -r .mtime_ns "$init_resp")"

  hook_arm "precheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_a1" &
  local cli_pid=$!

  hook_wait "precheck" 30
  echo "content-a1-g2" | s3 put-object --bucket "$b" --key "$k" --storage-class "$COLD_CLASS" --body /dev/stdin >/dev/null
  hook_release "precheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_a1.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_a1.exit")" "2"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "STALE"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_head_generation_mismatch"
  daemon_stop
  case_end

  # Case A2: null COLD when still current, then enable + PUT v1 (null is non-current, index says COLD).
  # Action: TRANSITION k -> COLD.
  case_begin "A2"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-a2"
  echo "content-a2-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_transition"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-a2-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_a2" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_a2.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_a2.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNSUPPORTED"
  assert_eq "error_code" "$(jq -r .error_code "$resp")" "-95"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_null_noncurrent"
  daemon_stop
  case_end

  # Case A3: unversioned already COLD. Verify rados object count doesn't increase.
  case_begin "A3"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-a3"
  echo "content-a3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_transition"

  local count_before
  count_before="$(rados_tool -p "$COLD_POOL" ls | wc -l)"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_a3"

  local count_after
  count_after="$(rados_tool -p "$COLD_POOL" ls | wc -l)"

  local resp="$CURRENT_CASE_DIR/responses/transition_a3.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_a3.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "ALREADY_IN_TARGET"
  assert_eq "id_tag_real" "$(jq -r .id_tag_real "$resp")" "true"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_already_in_target"
  assert_eq "pool_count_diff" "$((count_after - count_before))" "0"
  daemon_stop
  case_end
}
