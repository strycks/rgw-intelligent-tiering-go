#!/usr/bin/env bash
# race_v1.sh — Race condition test cases (R0..R6, R2x, R3x) per FIX_v2.md Section 9.5 and FIX_v1 Section 5.9.
#
# Responsibility: Verifies concurrency fences in post-check using test-hooks pause point.
# Inputs/Outputs: Environment from lib.sh -> evidence under $IT_WS/evidence/R*/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify daemon binary or Ceph configuration.

set -euo pipefail

run_race_v1_tests() {
  local cfg="$IT_WS/run/config_race.json"
  it_config "$cfg"

  local pause_dir="$IT_WS/pause"
  rm -rf "$pause_dir"
  mkdir -p "$pause_dir"

  # Case R0: baseline pause. Unversioned. No interference in hook, release immediately.
  case_begin "R0"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-r0"
  echo "content-r0" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_r0" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r0.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r0.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row5"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  assert_eq "s3_md5" "$(md5_of "$b" "$k")" "$c1"
  daemon_stop
  case_end

  # Case R1: unversioned. Interference in hook: PUT G2 STANDARD.
  case_begin "R1"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-r1"
  echo "content-r1-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_r1"
  local g1_mtime
  g1_mtime="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/discover_r1.json")"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_r1" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  echo "content-r1-g2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r1.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r1.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNKNOWN"
  assert_eq "id_tag_real" "$(jq -r .id_tag_real "$resp")" "false"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row4b"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  assert_eq "s3_md5" "$(md5_of "$b" "$k")" "$c2"

  # Retry with expected G1 -> STALE pre_expected_mtime_mismatch
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_r1_retry" || true
  local resp2="$CURRENT_CASE_DIR/responses/transition_r1_retry.json"
  assert_eq "retry_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r1_retry.exit")" "2"
  assert_eq "retry_outcome" "$(jq -r .outcome "$resp2")" "STALE"
  local jid2
  jid2="$(jq -r .job_id "$resp2")"
  local log_line2
  log_line2="$(log_line_for_job "$jid2")"
  assert_eq "retry_decision" "$(echo "$log_line2" | jq -r .decision)" "pre_expected_mtime_mismatch"
  daemon_stop
  case_end

  # Case R2: unversioned. Interference in hook: PUT G2 with class COLD.
  case_begin "R2"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-r2"
  echo "content-r2-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_r2"
  local g1_mtime
  g1_mtime="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/discover_r2.json")"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_r2" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  echo "content-r2-g2" | s3 put-object --bucket "$b" --key "$k" --storage-class "$COLD_CLASS" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r2.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r2.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNKNOWN"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row4b"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  assert_eq "s3_md5" "$(md5_of "$b" "$k")" "$c2"

  # Retry with expected G1 -> STALE
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_r2_retry" || true
  local resp2="$CURRENT_CASE_DIR/responses/transition_r2_retry.json"
  assert_eq "retry_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r2_retry.exit")" "2"
  assert_eq "retry_outcome" "$(jq -r .outcome "$resp2")" "STALE"
  local jid2
  jid2="$(jq -r .job_id "$resp2")"
  local log_line2
  log_line2="$(log_line_for_job "$jid2")"
  assert_eq "retry_decision" "$(echo "$log_line2" | jq -r .decision)" "pre_expected_mtime_mismatch"
  daemon_stop
  case_end

  # Case R3: suspended, null current. Interference in hook: PUT null G2 with class COLD.
  case_begin "R3"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-r3"
  echo "content-r3-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_r3"
  local g1_mtime
  g1_mtime="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/discover_r3.json")"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_r3" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  echo "content-r3-g2" | s3 put-object --bucket "$b" --key "$k" --storage-class "$COLD_CLASS" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r3.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r3.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNKNOWN"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row4b"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  assert_eq "s3_md5" "$(md5_of "$b" "$k")" "$c2"

  # Retry with expected G1 -> STALE
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_r3_retry" || true
  local resp2="$CURRENT_CASE_DIR/responses/transition_r3_retry.json"
  assert_eq "retry_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r3_retry.exit")" "2"
  assert_eq "retry_outcome" "$(jq -r .outcome "$resp2")" "STALE"
  local jid2
  jid2="$(jq -r .job_id "$resp2")"
  local log_line2
  log_line2="$(log_line_for_job "$jid2")"
  assert_eq "retry_decision" "$(echo "$log_line2" | jq -r .decision)" "pre_expected_mtime_mismatch"
  daemon_stop
  case_end

  # Case R4: versioned, v1 current. Interference in hook: PUT creates v2.
  case_begin "R4"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new enabled)"
  local k="obj-r4"
  echo "content-r4-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[0].VersionId')"
  local c1
  c1="$(md5_of "$b" "$k" "$v1")"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "transition_r4" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  echo "content-r4-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r4.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r4.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row5"

  assert_eq "s3_v1_class" "$(head_json "$b" "$k" "$v1" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  assert_eq "s3_v1_md5" "$(md5_of "$b" "$k" "$v1")" "$c1"
  assert_eq "s3_latest_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  daemon_stop
  case_end

  # Case R5: versioned. Interference in hook: DELETE versionId=v1.
  case_begin "R5"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new enabled)"
  local k="obj-r5"
  echo "content-r5-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[0].VersionId')"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "transition_r5" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  s3 delete-object --bucket "$b" --key "$k" --version-id "$v1" >/dev/null
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r5.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r5.exit")" "3"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "NOT_FOUND"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row3"
  daemon_stop
  case_end

  # Case R6: unversioned. Interference in hook: DELETE object.
  case_begin "R6"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-r6"
  echo "content-r6" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_r6" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r6.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r6.exit")" "3"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "NOT_FOUND"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row3"
  daemon_stop
  case_end

  # Case R2x: versioned (historical variant). PUT creates v2 while transitioning v1.
  case_begin "R2x"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new enabled)"
  local k="obj-r2x"
  echo "content-r2x-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[0].VersionId')"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "transition_r2x" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  echo "content-r2x-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r2x.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r2x.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row5"
  daemon_stop
  case_end

  # Case R3x: versioned, v1 current (historical variant). DELETE without version (creates delete marker with ID).
  case_begin "R3x"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new enabled)"
  local k="obj-r3x"
  echo "content-r3x-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[0].VersionId')"

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "transition_r3x" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_r3x.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_r3x.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row5"
  daemon_stop
  case_end
}
