#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# already_v2.sh — ALREADY_IN_TARGET regression test cases A1–A3 per FIX_v4 §7.4.
#
# Responsibility: Verifies idempotent transition behavior, generation mismatch
# on already cold objects, and non-current null version rejection.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

case_A1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-a1"
  echo "content-a1-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init"
  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "precheck"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "precheck" 30
  echo "content-a1-g2" | s3 put-object --bucket "$b" --key "$k" --storage-class "$COLD_CLASS" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  echo "c2 $c2" > "$CURRENT_CASE_DIR/md5.txt"
  hook_release "precheck"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="STALE"
  assert_decision "$(jq -r .job_id "$resp")" "pre_head_generation_mismatch"
  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c2"

  daemon_stop
}

case_A2() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-a2"
  echo "content-a2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "init"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-a2-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNSUPPORTED"
  assert_decision "$(jq -r .job_id "$resp")" "pre_null_noncurrent"
  assert_s3_object "$b" "$k" version="null" class="$COLD_CLASS" md5="$c1"

  local cur_v
  cur_v="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  assert_current_version "$b" "$k" "$cur_v"

  daemon_stop
}

case_A3() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-a3"
  echo "content-a3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init"

  local cold_before=0
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    cold_before="$(rados_tool -p "$COLD_POOL" ls 2>/dev/null | wc -l)"
  fi

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="ALREADY_IN_TARGET" id_tag=1
  assert_decision "$(jq -r .job_id "$resp")" "pre_already_in_target"

  local cold_after=0
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    cold_after="$(rados_tool -p "$COLD_POOL" ls 2>/dev/null | wc -l)"
    assert_eq "cold_pool_count_unchanged" "$cold_before" "$cold_after"
  fi
  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"

  daemon_stop
}
