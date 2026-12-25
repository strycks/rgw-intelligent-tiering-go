#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# nopostcheck.sh — Dedicated tests NP01–NP03 for native transition without postcheck.
#
# Responsibility: Tests happy path unversioned (NP01) and versioned (NP02) across
# both index lookup modes (point, list), and raced cancel classification (NP03).
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component per docs/PLANS/transition-nopostcheck/PLAN_v1.md §7.2.
# What it does NOT do: Does not modify Ceph cluster configuration.

set -euo pipefail

# NP01: Happy path unversioned transition with both lookup=point and lookup=list.
case_NP01() {
  for lk_mode in point list; do
    local cfg="$CURRENT_CASE_DIR/cfg_${lk_mode}.json"
    it_config "$cfg" "index_lookup=${lk_mode}"
    daemon_start --label "$lk_mode" "$DAEMON_BIN" "$cfg"

    local b="" bid=""
    bucket_new none b bid
    local k="obj-np01-${lk_mode}"
    echo "content-np01-${lk_mode}" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
    local c1
    c1="$(md5_of "$b" "$k")"
    echo "c1_${lk_mode} $c1" >> "$CURRENT_CASE_DIR/md5.txt"

    cli_discover "$b" "$bid" "$k" "" "disc_${lk_mode}"
    local g1
    g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc_${lk_mode}.json")"

    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main_${lk_mode}"
    local resp="$CURRENT_CASE_DIR/responses/main_${lk_mode}.json"
    assert_response "$resp" outcome="COMPLETED" error_code=0
    assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

    # Assert S3 object storage class is COLD and content preserved
    assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"

    # Verify no postcheck_us phase was logged in transition event
    local inv_stdout="$CURRENT_CASE_DIR/daemon/$CURRENT_DAEMON_INV_ID/stdout"
    local jid
    jid="$(jq -r .job_id "$resp")"
    if grep -q "\"job_id\":\"$jid\"" "$inv_stdout" 2>/dev/null; then
      local post_us
      post_us="$(grep "\"job_id\":\"$jid\"" "$inv_stdout" | jq -r '.postcheck_us // empty' 2>/dev/null || true)"
      if [ -z "$post_us" ]; then
        record_assertion "PASS" "np01_${lk_mode}_no_postcheck_field" "none" "none" "$inv_stdout"
      else
        record_assertion "FAIL" "np01_${lk_mode}_no_postcheck_field" "$post_us" "none" "$inv_stdout"
      fi
    fi

    daemon_stop
  done
}

# NP02: Happy path versioned transition with both lookup=point and lookup=list.
case_NP02() {
  for lk_mode in point list; do
    local cfg="$CURRENT_CASE_DIR/cfg_${lk_mode}.json"
    it_config "$cfg" "index_lookup=${lk_mode}"
    daemon_start --label "$lk_mode" "$DAEMON_BIN" "$cfg"

    local b="" bid=""
    bucket_new enabled b bid
    local k="obj-np02-${lk_mode}"

    echo "content-np02-v1-${lk_mode}" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
    local v1
    v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"
    local c1
    c1="$(md5_of "$b" "$k" "$v1")"

    echo "content-np02-v2-${lk_mode}" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
    local v2
    v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
    local c2
    c2="$(md5_of "$b" "$k" "$v2")"

    echo "c1_${lk_mode} $c1" >> "$CURRENT_CASE_DIR/md5.txt"
    echo "c2_${lk_mode} $c2" >> "$CURRENT_CASE_DIR/md5.txt"

    cli_discover "$b" "$bid" "$k" "$v1" "disc_${lk_mode}"
    local g1
    g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc_${lk_mode}.json")"

    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "$g1" "main_${lk_mode}"
    local resp="$CURRENT_CASE_DIR/responses/main_${lk_mode}.json"
    assert_response "$resp" outcome="COMPLETED" error_code=0
    assert_decision "$(jq -r .job_id "$resp")" "rc_ok"

    # Assert v1 at COLD, v2 at STANDARD, and latest version remains v2
    assert_s3_object "$b" "$k" version="$v1" class="$COLD_CLASS" md5="$c1"
    assert_s3_object "$b" "$k" version="$v2" class="STANDARD" md5="$c2"
    assert_current_version "$b" "$k" "$v2"

    daemon_stop
  done
}

# NP03: Raced cancel classification without postcheck.
case_NP03() {
  if ! grep -a -q -F "$TC_PATCH_MARKER" "$DAEMON_TESTHOOKS_BIN"; then
    case_error "binary_not_patched"
  fi

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  local b="" bid=""
  bucket_new none b bid
  local k="obj-np03"

  # Multipart upload to ensure tail objects exist in COLD pool
  tc_mp_put "$b" "$k"
  local c1="$TC_C1"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  local marker
  marker="$(radmin bucket stats --bucket "$b" | jq -r '.marker // empty')"
  [ -n "$marker" ] || case_error "bucket_marker_missing"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"
  tc_cold_list "$marker" before

  # Pause before native transition publish, PUT overwrite G2, then release
  hook_arm "pretransition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"
  hook_wait "pretransition" 30 || case_error "pretransition_not_reached"

  # PUT G2 while transition of G1 is paused
  echo "content-np03-g2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  echo "c2 $c2" >> "$CURRENT_CASE_DIR/md5.txt"

  hook_release "pretransition"
  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="STALE" error_code=-125
  assert_decision "$(jq -r .job_id "$resp")" "rc_canceled"

  # S3 object retains G2 STANDARD
  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c2"

  # Cold pool tail objects from G1 must NOT be published as head
  tc_assert_cold_unchanged "$marker"

  # Log must contain the cancel marker from Ceph patch 0002
  tc_assert_marker present

  daemon_stop
}
