#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# null_v2.sh — Null identity test cases N1–N7, N1t per FIX_v4 §7.3.
#
# Responsibility: Verifies null version behavior under versioned/suspended buckets,
# delete markers, and precheck/postcheck deletion races.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

case_N1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-n1"
  echo "content-n1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="DISCOVERED" present=1 id_tag=0 current=0

  # Compare mtime_ns with the mtime of the null version per FIX_v5 §7.6
  local head_null_out
  head_null_out="$(s3 head-object --bucket "$b" --key "$k" --version-id="null")"
  local s3_null_mtime
  s3_null_mtime="$(echo "$head_null_out" | jq -r .LastModified)"
  local s3_null_ns
  s3_null_ns="$(s3_mtime_to_ns "$s3_null_mtime")"
  local disc_mtime_ns
  disc_mtime_ns="$(jq -r .mtime_ns "$resp")"
  echo "N1: s3_null_ns=$s3_null_ns disc_mtime_ns=$disc_mtime_ns" > "$CURRENT_CASE_DIR/mtime_compare.txt"
  local s3_sec=$(( s3_null_ns / 1000000000 ))
  local disc_sec=$(( disc_mtime_ns / 1000000000 ))
  assert_eq "n1_mtime_match" "$disc_sec" "$s3_sec" "head-object_null"

  assert_s3_object "$b" "$k" version="null" class="STANDARD" md5="$c1"
  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_N1t() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-n1t"
  echo "content-n1t" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNSUPPORTED" error_code=-95
  assert_decision "$(jq -r .job_id "$resp")" "pre_null_noncurrent"

  assert_s3_object "$b" "$k" version="null" class="STANDARD" md5="$c1"
  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_N2() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-n2"
  echo "content-n2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null

  hook_arm "discover"
  cli_discover "$b" "$bid" "$k" "" "main" &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "discover" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "discover"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="DISCOVERED" current=0

  local msg
  msg="$(jq -r .message "$resp")"
  if echo "$msg" | grep -qi "non-current"; then
    record_assertion "PASS" "msg_non_current" "matched" "matched" "$resp"
  else
    record_assertion "FAIL" "msg_non_current" "$msg" "non-current" "$resp"
  fi

  assert_s3_object "$b" "$k" version="null" class="STANDARD" md5="$c1"
  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_N3() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-n3"
  echo "content-n3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null

  hook_arm "precheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "precheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "precheck"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNSUPPORTED"
  assert_decision "$(jq -r .job_id "$resp")" "pre_null_noncurrent"

  assert_s3_object "$b" "$k" version="null" class="STANDARD" md5="$c1"
  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_N4() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-n4"
  echo "content-n4" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

  # Record actual storage class of null and assert md5 per §7.3
  local head_out
  head_out="$(s3 head-object --bucket "$b" --key "$k" --version-id="null" 2>/dev/null || true)"
  local actual_class
  actual_class="$(echo "$head_out" | jq -r '.StorageClass // "STANDARD"')"
  echo "null_actual_class=$actual_class" > "$CURRENT_CASE_DIR/null_class.txt"
  assert_eq "s3_null_class" "$actual_class" "$COLD_CLASS" "head-object"

  local actual_md5
  actual_md5="$(md5_of "$b" "$k" "null" || true)"
  assert_eq "s3_md5" "$actual_md5" "$c1" "get-object"

  # Retry -> UNSUPPORTED pre_null_noncurrent
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="UNSUPPORTED"
  assert_decision "$(jq -r .job_id "$resp_ret")" "pre_null_noncurrent"

  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_N5() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-n5"
  echo "content-n5-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-n5-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 delete-object --bucket "$b" --key "$k" --version-id="null" >/dev/null

  cli_discover "$b" "$bid" "$k" "null" "disc" || true
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "main" || true

  assert_response "$CURRENT_CASE_DIR/responses/disc.json" outcome="NOT_FOUND"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$CURRENT_CASE_DIR/responses/main.json")" "pre_entry_not_found"

  assert_s3_absent "$b" "$k" version="null"
  daemon_stop
}

case_N6() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-n6"
  echo "content-n6" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Unversioned DELETE replaces null data with null delete marker
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "null" "disc" || true
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "main" || true

  assert_response "$CURRENT_CASE_DIR/responses/disc.json" outcome="NOT_FOUND"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$CURRENT_CASE_DIR/responses/main.json")" "pre_entry_not_found"

  assert_s3_absent "$b" "$k" version="null"
  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_N7() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-n7"
  echo "content-n7" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  hook_arm "precheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "precheck" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "precheck"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$resp")" "pre_state_not_found"

  assert_s3_absent "$b" "$k" version=-
  daemon_stop
}
