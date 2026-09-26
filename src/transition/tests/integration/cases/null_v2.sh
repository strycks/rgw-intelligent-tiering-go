#!/usr/bin/env bash
# null_v2.sh — Null identity test cases (N1..N7, N1t) per FIX_v2.md Section 9.5.
#
# Responsibility: Verifies null version behavior under various versioning states and race conditions.
# Inputs/Outputs: Environment from lib.sh -> evidence under $IT_WS/evidence/N*/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify daemon binary or Ceph configuration.

set -euo pipefail

run_null_v2_tests() {
  local cfg="$IT_WS/run/config_null.json"
  it_config "$cfg"

  # Case N1: Unversioned PUT -> enable versioning -> DELETE without version (DM with ID created, null is non-current)
  # Action: DISCOVER k using regular daemon
  case_begin "N1"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-n1"
  echo "content-n1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  local mtime1
  mtime1="$(head_json "$b" "$k" | jq -r .LastModified)"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_n1" || true

  local resp="$CURRENT_CASE_DIR/responses/discover_n1.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/discover_n1.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "DISCOVERED"
  assert_eq "snapshot_present" "$(jq -r .snapshot_present "$resp")" "true"
  assert_eq "id_tag_real" "$(jq -r .id_tag_real "$resp")" "false"
  assert_eq "is_current" "$(jq -r .is_current "$resp")" "false"

  local msg
  msg="$(jq -r .message "$resp")"
  if [[ "$msg" =~ non-current\ null\ version ]]; then
    echo "[PASS] message contains 'non-current null version'" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] message does not contain 'non-current null version': '$msg'" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi

  # Exact version S3 check
  head_json "$b" "$k" "null" > "$CURRENT_CASE_DIR/s3/head_null.json"
  assert_eq "s3_null_md5" "$(md5_of "$b" "$k" "null")" "$c1"
  daemon_stop
  case_end

  # Case N1t: Same setup as N1, action TRANSITION k -> COLD
  case_begin "N1t"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-n1t"
  echo "content-n1t" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_n1t" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_n1t.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n1t.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNSUPPORTED"
  assert_eq "error_code" "$(jq -r .error_code "$resp")" "-95"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_null_noncurrent"
  assert_eq "s3_null_class" "$(head_json "$b" "$k" "null" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  assert_eq "s3_null_md5" "$(md5_of "$b" "$k" "null")" "$c1"
  daemon_stop
  case_end

  # Cases N2..N4 and N7 require testhooks daemon
  local pause_dir="$IT_WS/pause"
  rm -rf "$pause_dir"
  mkdir -p "$pause_dir"

  # Case N2: versioned, null current. Arm discover, DISCOVER k. While paused: DELETE k (DM with ID). Release.
  case_begin "N2"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-n2"
  echo "content-n2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null

  hook_arm "discover"
  cli_discover "$b" "$bid" "$k" "" "discover_n2" &
  local cli_pid=$!

  hook_wait "discover" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "discover"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/discover_n2.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/discover_n2.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "DISCOVERED"
  assert_eq "snapshot_present" "$(jq -r .snapshot_present "$resp")" "true"
  assert_eq "id_tag_real" "$(jq -r .id_tag_real "$resp")" "false"
  assert_eq "is_current" "$(jq -r .is_current "$resp")" "false"
  daemon_stop
  case_end

  # Case N3: versioned, null current. Arm precheck, TRANSITION k -> COLD. While paused: DELETE k. Release.
  case_begin "N3"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-n3"
  echo "content-n3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null

  hook_arm "precheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_n3" &
  local cli_pid=$!

  hook_wait "precheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "precheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_n3.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n3.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNSUPPORTED"
  assert_eq "error_code" "$(jq -r .error_code "$resp")" "-95"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_null_noncurrent"
  assert_eq "s3_null_class" "$(head_json "$b" "$k" "null" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  assert_eq "s3_null_md5" "$(md5_of "$b" "$k" "null")" "$c1"
  daemon_stop
  case_end

  # Case N4: versioned, null current. Arm postcheck, TRANSITION k -> COLD. While paused: DELETE k. Release.
  case_begin "N4"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-n4"
  echo "content-n4" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null

  hook_arm "postcheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_n4" &
  local cli_pid=$!

  hook_wait "postcheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "postcheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_n4.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n4.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNKNOWN"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row3c"

  local actual_class
  actual_class="$(head_json "$b" "$k" "null" | jq -r '.StorageClass // "STANDARD"')"
  echo "Observed null version storage class: $actual_class" >> "$CURRENT_CASE_DIR/assertions.txt"

  # Retry with expected mtime -> expect UNSUPPORTED pre_null_noncurrent
  local mtime_ns
  mtime_ns="$(jq -r .mtime_ns "$resp")"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$mtime_ns" "transition_n4_retry" || true

  local resp2="$CURRENT_CASE_DIR/responses/transition_n4_retry.json"
  assert_eq "retry_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n4_retry.exit")" "4"
  assert_eq "retry_outcome" "$(jq -r .outcome "$resp2")" "UNSUPPORTED"
  local jid2
  jid2="$(jq -r .job_id "$resp2")"
  local log_line2
  log_line2="$(log_line_for_job "$jid2")"
  assert_eq "retry_decision" "$(echo "$log_line2" | jq -r .decision)" "pre_null_noncurrent"
  daemon_stop
  case_end

  # Case N5: versioned with null data + v1. DELETE --version-id null. DISCOVER and TRANSITION.
  case_begin "N5"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-n5"
  echo "content-n5-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-n5-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 delete-object --bucket "$b" --key "$k" --version-id "null" >/dev/null

  cli_discover "$b" "$bid" "$k" "null" "discover_n5" || true
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "transition_n5" || true

  assert_eq "discover_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/discover_n5.exit")" "3"
  assert_eq "discover_outcome" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/discover_n5.json")" "NOT_FOUND"

  assert_eq "transition_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n5.exit")" "3"
  assert_eq "transition_outcome" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/transition_n5.json")" "NOT_FOUND"
  local jid
  jid="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/transition_n5.json")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_entry_not_found"
  daemon_stop
  case_end

  # Case N6: suspended bucket, null data current. DELETE without version (null DM replaces null data).
  case_begin "N6"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-n6"
  echo "content-n6" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_n6" || true
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_n6" || true

  assert_eq "discover_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/discover_n6.exit")" "3"
  assert_eq "discover_outcome" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/discover_n6.json")" "NOT_FOUND"

  assert_eq "transition_exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n6.exit")" "3"
  assert_eq "transition_outcome" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/transition_n6.json")" "NOT_FOUND"
  local jid
  jid="$(jq -r .job_id "$CURRENT_CASE_DIR/responses/transition_n6.json")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_entry_not_found"
  daemon_stop
  case_end

  # Case N7: unversioned bucket. Arm precheck. TRANSITION -> COLD. During pause: DELETE object. Release.
  case_begin "N7"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR=$pause_dir"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-n7"
  echo "content-n7" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  hook_arm "precheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_n7" &
  local cli_pid=$!

  hook_wait "precheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "precheck"

  wait "$cli_pid" || true

  local resp="$CURRENT_CASE_DIR/responses/transition_n7.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_n7.exit")" "3"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "NOT_FOUND"

  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_state_not_found"
  daemon_stop
  case_end
}
