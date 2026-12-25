#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# race_v1.sh — Postcheck concurrent race test cases R0–R6, R2x, R3x per FIX_v4 §7.4.
#
# Responsibility: Exercises RGW native fence and post-check classification under
# concurrent PUT / DELETE mutations racing against final publication.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

case_R0() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-r0"
  echo "content-r0" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" mtime_ns="$g1"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  daemon_stop
}

case_R1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-r1"
  echo "content-r1-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  echo "content-r1-g2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  echo "c2 $c2" > "$CURRENT_CASE_DIR/md5.txt"
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" mtime_ns="$g1" id_tag=1 storage_class="$COLD_CLASS"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"
  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c2"

  # Retry with original expected mtime G1 -> STALE
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="STALE"
  assert_decision "$(jq -r .job_id "$resp_ret")" "pre_expected_mtime_mismatch"

  daemon_stop
}

case_R2() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-r2"
  echo "content-r2-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  echo "content-r2-g2" | s3 put-object --bucket "$b" --key "$k" --storage-class "$COLD_CLASS" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  echo "c2 $c2" > "$CURRENT_CASE_DIR/md5.txt"
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" mtime_ns="$g1" id_tag=1 storage_class="$COLD_CLASS"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"
  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c2"

  # Retry -> STALE pre_expected_mtime_mismatch
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="STALE"
  assert_decision "$(jq -r .job_id "$resp_ret")" "pre_expected_mtime_mismatch"

  daemon_stop
}

case_R3() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-r3"
  echo "content-r3-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  echo "content-r3-g2" | s3 put-object --bucket "$b" --key "$k" --storage-class "$COLD_CLASS" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k" "null")"
  echo "c2 $c2" > "$CURRENT_CASE_DIR/md5.txt"
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" mtime_ns="$g1" id_tag=1 storage_class="$COLD_CLASS"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"
  assert_s3_object "$b" "$k" version="null" class="$COLD_CLASS" md5="$c2"

  # Retry -> STALE
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="STALE"
  assert_decision "$(jq -r .job_id "$resp_ret")" "pre_expected_mtime_mismatch"

  assert_current_version "$b" "$k" "null"
  daemon_stop
}

case_R4() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new enabled b bid
  local k="obj-r4"
  echo "content-r4-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"
  local c1
  c1="$(md5_of "$b" "$k" "$v1")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "$v1" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "$g1" "main" &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  echo "content-r4-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v2
  v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  local c2
  c2="$(md5_of "$b" "$k" "$v2")"
  echo "c2 $c2" >> "$CURRENT_CASE_DIR/md5.txt"
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

  assert_s3_object "$b" "$k" version="$v1" class="$COLD_CLASS" md5="$c1"
  assert_s3_object "$b" "$k" version="$v2" class="STANDARD" md5="$c2"
  assert_current_version "$b" "$k" "$v2"

  daemon_stop
}

case_R5() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new enabled b bid
  local k="obj-r5"
  echo "content-r5-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"

  cli_discover "$b" "$bid" "$k" "$v1" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  s3 delete-object --bucket "$b" --key "$k" --version-id="$v1" >/dev/null
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

  assert_s3_absent "$b" "$k" version="$v1"
  daemon_stop
}

case_R6() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-r6"
  echo "content-r6" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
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

  assert_s3_absent "$b" "$k" version=-
  daemon_stop
}

case_R2x() {
  # Same scenario as R4: versioned PUT creating v2 while transition v1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new enabled b bid
  local k="obj-r2x"
  echo "content-r2x-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"
  local c1
  c1="$(md5_of "$b" "$k" "$v1")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "$v1" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "$g1" "main" &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  echo "content-r2x-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v2
  v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  local c2
  c2="$(md5_of "$b" "$k" "$v2")"
  echo "c2 $c2" >> "$CURRENT_CASE_DIR/md5.txt"
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

  assert_s3_object "$b" "$k" version="$v1" class="$COLD_CLASS" md5="$c1"
  assert_s3_object "$b" "$k" version="$v2" class="STANDARD" md5="$c2"
  assert_current_version "$b" "$k" "$v2"

  daemon_stop
}

case_R3x() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new enabled b bid
  local k="obj-r3x"
  echo "content-r3x-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"
  local c1
  c1="$(md5_of "$b" "$k" "$v1")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "$v1" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "post_transition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "$g1" "main" &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "post_transition" 30
  # Delete without version creates a delete marker as current version
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "post_transition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

  assert_s3_object "$b" "$k" version="$v1" class="$COLD_CLASS" md5="$c1"
  assert_current_version "$b" "$k" "delete-marker"

  daemon_stop
}
