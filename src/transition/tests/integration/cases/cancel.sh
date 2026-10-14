#!/usr/bin/env bash
# cancel.sh — Canceled final publication race cases TC01–TC05 per docs/PLANS/transition-cancel/PLAN_v1.md §3.
#
# Responsibility: Races a client PUT/DELETE against the final head write of a native transition of a
# multipart object (tail-only data, so the copy itself is not fenced) and records how the daemon classifies it,
# for both the vanilla binary and the binary linked with ceph-patches/0001-transition-obj-report-canceled.patch.
# Inputs/Outputs: Environment from lib.sh plus TC_VARIANT (vanilla|cancel) -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component (experiment, registry_cancel.txt).
# What it does NOT do: Does not modify Ceph, cluster configuration or the classifier.

set -euo pipefail

TC_PATCH_MARKER="final publication canceled"
TC_PART_MIB=5
TC_PARTS=3

# Checks TC_VARIANT and that DAEMON_TESTHOOKS_BIN is the matching binary (the patch adds a log string).
tc_check_variant() {
  case "${TC_VARIANT:-}" in
    vanilla|cancel) ;;
    *) case_error "tc_variant_invalid:${TC_VARIANT:-unset}" ;;
  esac
  local has_marker=0
  if grep -a -q -F "$TC_PATCH_MARKER" "$DAEMON_TESTHOOKS_BIN"; then
    has_marker=1
  fi
  echo "variant=$TC_VARIANT binary=$DAEMON_TESTHOOKS_BIN has_marker=$has_marker" > "$CURRENT_CASE_DIR/variant.txt"
  sha256sum "$DAEMON_TESTHOOKS_BIN" >> "$CURRENT_CASE_DIR/variant.txt"
  if [ "$TC_VARIANT" = "cancel" ] && [ "$has_marker" != "1" ]; then
    case_error "tc_binary_not_patched"
  fi
  if [ "$TC_VARIANT" = "vanilla" ] && [ "$has_marker" != "0" ]; then
    case_error "tc_binary_patched_for_vanilla"
  fi
}

# Picks the expected value for the current variant.
tc_expect() {
  if [ "$TC_VARIANT" = "cancel" ]; then echo "$2"; else echo "$1"; fi
}

# Uploads a multipart object (TC_PARTS x TC_PART_MIB MiB of random data); sets TC_C1 to its md5.
tc_mp_put() {
  local b="$1" k="$2"
  local part_f="$CURRENT_CASE_DIR/part.bin"
  local all_f="$CURRENT_CASE_DIR/all.bin"
  : > "$all_f"
  local upload_id
  upload_id="$(s3 create-multipart-upload --bucket "$b" --key "$k" | jq -r '.UploadId // empty')"
  [ -n "$upload_id" ] || case_error "create_multipart_failed"
  local parts=() p etag
  for p in $(seq 1 "$TC_PARTS"); do
    dd if=/dev/urandom of="$part_f" bs=1M count="$TC_PART_MIB" status=none
    cat "$part_f" >> "$all_f"
    etag="$(s3 upload-part --bucket "$b" --key "$k" --part-number "$p" --upload-id "$upload_id" \
      --body "$part_f" | jq -r '.ETag // empty')"
    [ -n "$etag" ] || case_error "upload_part_failed"
    parts+=("{\"PartNumber\": $p, \"ETag\": $etag}")
  done
  local spec
  spec="$(IFS=,; echo "{\"Parts\": [${parts[*]}]}")"
  s3 complete-multipart-upload --bucket "$b" --key "$k" --upload-id "$upload_id" --multipart-upload "$spec" >/dev/null
  echo "$upload_id" > "$CURRENT_CASE_DIR/upload_id.txt"
  TC_C1="$(md5sum "$all_f" | cut -d' ' -f1)"
  rm -f "$part_f" "$all_f"
}

# Proves that the head holds no data (so reading the data during the copy is not fenced by the ID tag):
# manifest.head_size == 0, size and manifest prefix of this multipart upload. Works for versioned objects.
tc_assert_tail_only() {
  local stat_f="$CURRENT_CASE_DIR/object_stat_before.json"
  local args=(object stat --bucket "$TC_B" --object "$TC_K")
  [ -n "$TC_V1" ] && args+=(--object-version "$TC_V1")
  radmin "${args[@]}" > "$stat_f" || case_error "object_stat_failed"
  local got want
  got="$(jq -c '{head_size: .manifest.head_size, size: .size, prefix: .manifest.prefix}' "$stat_f")"
  want="$(jq -nc --argjson size "$((TC_PARTS * TC_PART_MIB * 1048576))" \
    --arg prefix "${TC_K}.$(cat "$CURRENT_CASE_DIR/upload_id.txt")" '{head_size: 0, size: $size, prefix: $prefix}')"
  if [ "$got" != "$want" ]; then
    record_assertion "FAIL" "multipart_tail_only" "$got" "$want" "$stat_f"
    case_error "multipart_tail_not_proven"
  fi
  record_assertion "PASS" "multipart_tail_only" "$got" "$want" "$stat_f"
}

# Writes the sorted COLD pool objects of the bucket (by bucket marker) to $CURRENT_CASE_DIR/cold_<label>.txt.
tc_cold_list() {
  local marker="$1" label="$2"
  local raw="$CURRENT_CASE_DIR/cold_${label}.raw"
  rados_tool -p "$COLD_POOL" ls > "$raw" 2>/dev/null || case_error "cold_pool_ls_failed"
  grep -F "${marker}_" "$raw" | sort > "$CURRENT_CASE_DIR/cold_${label}.txt" || true
  rm -f "$raw"
}

# Asserts that COLD pool objects of the bucket are unchanged (canceled copy was removed). Polls up to 10 s.
tc_assert_cold_unchanged() {
  local marker="$1"
  local i
  for i in $(seq 1 20); do
    tc_cold_list "$marker" after
    if cmp -s "$CURRENT_CASE_DIR/cold_before.txt" "$CURRENT_CASE_DIR/cold_after.txt"; then
      record_assertion "PASS" "cold_pool_unchanged" "equal" "equal" "$CURRENT_CASE_DIR/cold_after.txt"
      return 0
    fi
    sleep 0.5
  done
  local extra
  extra="$(comm -13 "$CURRENT_CASE_DIR/cold_before.txt" "$CURRENT_CASE_DIR/cold_after.txt" | wc -l)"
  record_assertion "FAIL" "cold_pool_unchanged" "extra=$extra" "equal" "$CURRENT_CASE_DIR/cold_after.txt"
}

# Asserts that the transition added objects to the COLD pool for the bucket.
tc_assert_cold_grew() {
  local marker="$1"
  tc_cold_list "$marker" after
  local extra
  extra="$(comm -13 "$CURRENT_CASE_DIR/cold_before.txt" "$CURRENT_CASE_DIR/cold_after.txt" | wc -l)"
  if [ "$extra" -gt 0 ]; then
    record_assertion "PASS" "cold_pool_grew" "extra=$extra" "extra>0" "$CURRENT_CASE_DIR/cold_after.txt"
  else
    record_assertion "FAIL" "cold_pool_grew" "extra=$extra" "extra>0" "$CURRENT_CASE_DIR/cold_after.txt"
  fi
}

# Asserts whether the patched Ceph log line is present in the daemon stderr.
tc_assert_marker() {
  local expected="$1"
  local f actual=absent
  for f in "$CURRENT_CASE_DIR"/daemon/*/stderr; do
    [ -f "$f" ] || continue
    if grep -q -F "$TC_PATCH_MARKER" "$f"; then
      actual=present
    fi
  done
  if [ "$actual" = "$expected" ]; then
    record_assertion "PASS" "patch_log_line" "$actual" "$expected" "$CURRENT_CASE_DIR/daemon"
  else
    record_assertion "FAIL" "patch_log_line" "$actual" "$expected" "$CURRENT_CASE_DIR/daemon"
  fi
}

# Common flow: multipart G1, discover, pause before the native transition, run "$action", release.
# Sets TC_B TC_BID TC_K TC_V1 TC_G1 TC_C1 TC_MARKER.
tc_race() {
  local versioning="$1" k="$2" action="$3"
  tc_check_variant
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new "$versioning" TC_B TC_BID
  TC_K="$k"
  tc_mp_put "$TC_B" "$TC_K"
  echo "c1 $TC_C1" > "$CURRENT_CASE_DIR/md5.txt"
  TC_V1=""
  if [ "$versioning" = "enabled" ]; then
    TC_V1="$(s3 list-object-versions --bucket "$TC_B" --prefix "$TC_K" | jq -r '(.Versions // [])[0].VersionId')"
  fi
  TC_MARKER="$(radmin bucket stats --bucket "$TC_B" | jq -r '.marker // empty')"
  [ -n "$TC_MARKER" ] || case_error "bucket_marker_missing"

  tc_assert_tail_only

  cli_discover "$TC_B" "$TC_BID" "$TC_K" "$TC_V1" "disc"
  TC_G1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"
  tc_cold_list "$TC_MARKER" before

  hook_arm "pretransition"
  cli_transition "$TC_B" "$TC_BID" "$TC_K" "$COLD_CLASS" "$TC_V1" "$TC_G1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"
  hook_wait "pretransition" 30 || case_error "pretransition_not_reached"
  "$action"
  hook_release "pretransition"
  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"
}

tc_noop() { :; }

tc_put_g2() {
  echo "content-${CASE_ID}-g2" | s3 put-object --bucket "$TC_B" --key "$TC_K" --body /dev/stdin >/dev/null
}

tc_delete_key() {
  s3 delete-object --bucket "$TC_B" --key "$TC_K" >/dev/null
}

tc_delete_v1() {
  s3 delete-object --bucket "$TC_B" --key "$TC_K" --version-id "$TC_V1" >/dev/null
}

# TC01: no race (control).
case_TC01() {
  tc_race none "obj-tc01" tc_noop
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" mtime_ns="$TC_G1"
  assert_decision "$(jq -r .job_id "$resp")" "row5"
  assert_s3_object "$TC_B" "$TC_K" version=- class="$COLD_CLASS" md5="$TC_C1"
  tc_assert_cold_grew "$TC_MARKER"
  tc_assert_marker absent
  daemon_stop
}

# TC02: PUT G2 while paused; the final head write of G1 must lose.
case_TC02() {
  tc_race none "obj-tc02" tc_put_g2
  local c2
  c2="$(md5_of "$TC_B" "$TC_K")"
  echo "c2 $c2" >> "$CURRENT_CASE_DIR/md5.txt"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="STALE" error_code=-125
  assert_decision "$(jq -r .job_id "$resp")" "$(tc_expect row4 row1)"
  assert_s3_object "$TC_B" "$TC_K" version=- class="STANDARD" md5="$c2"
  tc_assert_cold_unchanged "$TC_MARKER"
  tc_assert_marker "$(tc_expect absent present)"

  cli_transition "$TC_B" "$TC_BID" "$TC_K" "$COLD_CLASS" "" "$TC_G1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="STALE"
  assert_decision "$(jq -r .job_id "$resp_ret")" "pre_expected_mtime_mismatch"
  daemon_stop
}

# TC03: DELETE the key while paused (unversioned).
case_TC03() {
  tc_race none "obj-tc03" tc_delete_key
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="$(tc_expect NOT_FOUND STALE)"
  assert_decision "$(jq -r .job_id "$resp")" "$(tc_expect row3 row1)"
  assert_s3_absent "$TC_B" "$TC_K" version=-
  tc_assert_cold_unchanged "$TC_MARKER"
  tc_assert_marker "$(tc_expect absent present)"

  cli_discover "$TC_B" "$TC_BID" "$TC_K" "" "rediscover" || true
  assert_response "$CURRENT_CASE_DIR/responses/rediscover.json" outcome="NOT_FOUND"
  daemon_stop
}

# TC04: DELETE the exact version while paused (versioned).
case_TC04() {
  tc_race enabled "obj-tc04" tc_delete_v1
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="$(tc_expect NOT_FOUND STALE)"
  assert_decision "$(jq -r .job_id "$resp")" "$(tc_expect row3 row1)"
  assert_s3_absent "$TC_B" "$TC_K" version="$TC_V1"
  tc_assert_cold_unchanged "$TC_MARKER"
  tc_assert_marker "$(tc_expect absent present)"

  cli_discover "$TC_B" "$TC_BID" "$TC_K" "$TC_V1" "rediscover" || true
  assert_response "$CURRENT_CASE_DIR/responses/rediscover.json" outcome="NOT_FOUND"
  daemon_stop
}

# TC05: PUT a new version while paused; the transitioned instance is not raced (control).
case_TC05() {
  tc_race enabled "obj-tc05" tc_put_g2
  local v2
  v2="$(s3 list-object-versions --bucket "$TC_B" --prefix "$TC_K" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  local c2
  c2="$(md5_of "$TC_B" "$TC_K" "$v2")"
  echo "c2 $c2" >> "$CURRENT_CASE_DIR/md5.txt"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" mtime_ns="$TC_G1"
  assert_decision "$(jq -r .job_id "$resp")" "row5"
  assert_s3_object "$TC_B" "$TC_K" version="$TC_V1" class="$COLD_CLASS" md5="$TC_C1"
  assert_s3_object "$TC_B" "$TC_K" version="$v2" class="STANDARD" md5="$c2"
  assert_current_version "$TC_B" "$TC_K" "$v2"
  tc_assert_cold_grew "$TC_MARKER"
  tc_assert_marker absent
  daemon_stop
}
