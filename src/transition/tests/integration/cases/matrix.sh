#!/usr/bin/env bash
# matrix.sh — Functional test matrix cases F01–F21 per FIX_v4 §7.2.
#
# Responsibility: Verifies functional transition matrix, versioning behaviors,
# parameter checks, and large-object concurrent execution paths.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

case_F01() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f01"
  echo "content-f01" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  obj_stat "$b" "$k"

  cli_discover "$b" "$bid" "$k" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="DISCOVERED" error_code=0 present=1 id_tag=1 current=1 storage_class="STANDARD"

  local g1
  g1="$(jq -r .mtime_ns "$resp")"
  echo "$g1" > "$CURRENT_CASE_DIR/G1.txt"

  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
  daemon_stop
}

case_F02() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f02"
  echo "content-f02" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "" "discover"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/discover.json")"

  obj_stat "$b" "$k"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" error_code=0 present=1 id_tag=1 current=1 storage_class="$COLD_CLASS" mtime_ns="$g1"
  assert_decision "$(jq -r .job_id "$resp")" "row5"

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  daemon_stop
}

case_F03() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f03"
  echo "content-f03" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  # Initial transition to COLD
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init"

  local cold_before=0
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    cold_before="$(rados_tool -p "$COLD_POOL" ls 2>/dev/null | wc -l)"
  fi

  obj_stat "$b" "$k"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"

  local cold_after=0
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    cold_after="$(rados_tool -p "$COLD_POOL" ls 2>/dev/null | wc -l)"
    assert_eq "cold_pool_count_unchanged" "$cold_before" "$cold_after"
  fi

  assert_response "$resp" outcome="ALREADY_IN_TARGET" error_code=0 present=1 id_tag=1 current=1 storage_class="$COLD_CLASS"
  assert_decision "$(jq -r .job_id "$resp")" "pre_already_in_target"
  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  daemon_stop
}

case_F04() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f04"
  echo "content-f04-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/discover.json")"

  # Overwrite with G2
  echo "content-f04-g2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  echo "c2 $c2" > "$CURRENT_CASE_DIR/md5.txt"

  obj_stat "$b" "$k"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="STALE" error_code=-125
  assert_decision "$(jq -r .job_id "$resp")" "pre_expected_mtime_mismatch"
  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c2"
  daemon_stop
}

case_F05() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f05"
  echo "content-f05" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init"
  obj_stat "$b" "$k"

  cli_transition "$b" "$bid" "$k" "STANDARD" "" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" error_code=0
  assert_decision "$(jq -r .job_id "$resp")" "row5"
  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
  daemon_stop
}

case_F06() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new enabled b bid
  local k="obj-f06"
  echo "content-f06-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"
  local c1
  c1="$(md5_of "$b" "$k" "$v1")"

  echo "content-f06-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v2
  v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  local c2
  c2="$(md5_of "$b" "$k" "$v2")"
  echo "c1 $c1" >> "$CURRENT_CASE_DIR/md5.txt"
  echo "c2 $c2" >> "$CURRENT_CASE_DIR/md5.txt"

  obj_stat "$b" "$k"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" error_code=0
  assert_decision "$(jq -r .job_id "$resp")" "row5"

  assert_s3_object "$b" "$k" version="$v1" class="$COLD_CLASS" md5="$c1"
  assert_s3_object "$b" "$k" version="$v2" class="STANDARD" md5="$c2"
  assert_current_version "$b" "$k" "$v2"
  daemon_stop
}

case_F07() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-f07"
  echo "content-f07" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  obj_stat "$b" "$k"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED" error_code=0
  assert_decision "$(jq -r .job_id "$resp")" "row5"

  assert_s3_object "$b" "$k" version="null" class="$COLD_CLASS" md5="$c1"
  assert_current_version "$b" "$k" "null"
  daemon_stop
}

case_F08() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-f08"
  echo "content-f08-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-f08-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  obj_stat "$b" "$k"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNSUPPORTED" error_code=-95
  assert_decision "$(jq -r .job_id "$resp")" "pre_null_noncurrent"

  assert_s3_object "$b" "$k" version="null" class="STANDARD" md5="$c1"

  local cur_v
  cur_v="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  assert_current_version "$b" "$k" "$cur_v"

  daemon_stop
}

case_F09a() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new suspended b bid
  local k="obj-f09a"
  echo "content-f09a" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$resp")" "pre_entry_not_found"

  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_F09b() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f09b"
  echo "content-f09b-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k" "null")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover" || true
  local d_resp="$CURRENT_CASE_DIR/responses/discover.json"
  assert_response "$d_resp" outcome="DISCOVERED" current=0

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNSUPPORTED" error_code=-95
  assert_decision "$(jq -r .job_id "$resp")" "pre_null_noncurrent"

  assert_s3_object "$b" "$k" version="null" class="STANDARD" md5="$c1"
  assert_current_version "$b" "$k" "delete-marker"
  daemon_stop
}

case_F10() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new enabled b bid
  local k="obj-f10"
  echo "content-f10" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '(.Versions // [])[0].VersionId')"

  s3 delete-object --bucket "$b" --key "$k" --version-id "$v1" >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$resp")" "pre_entry_not_found"

  assert_s3_absent "$b" "$k" version="$v1"
  daemon_stop
}

case_F11() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f11"
  echo "content-f11" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "nonexistent_bucket_id_123" "$k" "$COLD_CLASS" "" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$resp")" "pre_bucket_not_found"
  daemon_stop
}

case_F12() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f12"
  echo "content-f12" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_transition "$b" "$bid" "$k" "NONEXISTENT_TIER_CLASS" "" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="INVALID_REQUEST"
  assert_decision "$(jq -r .job_id "$resp")" "pre_target_not_allowed"

  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
  daemon_stop
}

case_F13() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "allowed_placement_ids=[\"forbidden-placement\"]"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f13"
  echo "content-f13" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="INVALID_REQUEST"
  assert_decision "$(jq -r .job_id "$resp")" "pre_placement_not_allowed"

  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
  daemon_stop
}

case_F14() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f14-zero"
  echo -n "" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "" "discover"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"

  local out
  out="$(jq -r .outcome "$resp")"
  echo "F14 zero-byte transition outcome: $out" >> "$CURRENT_CASE_DIR/assertions.txt"

  # Object must remain readable with empty md5
  assert_s3_object "$b" "$k" version=- class="$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" md5="d41d8cd98f00b204e9800998ecf8427e"

  if [ "$out" = "COMPLETED" ]; then
    assert_decision "$(jq -r .job_id "$resp")" "row5"
    assert_eq "f14_s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  fi
  daemon_stop
}

case_F15() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid

  # Create prefix siblings
  for name in "a" "a0" "a/b" "aa"; do
    echo "content-$name" | s3 put-object --bucket "$b" --key "$name" --body /dev/stdin >/dev/null
  done

  # Create 1500 objects a-0000..a-1499 using xargs -P 16
  local tmp_keys="$CURRENT_CASE_DIR/keys.txt"
  seq -f "a-%04g" 0 1499 > "$tmp_keys"

  local t_start
  t_start="$(date +%s)"
  cat "$tmp_keys" | xargs -n 1 -P 16 -I {} aws --endpoint-url "$S3_ENDPOINT" s3api put-object --bucket "$b" --key "{}" --body "$tmp_keys" >/dev/null
  local t_end
  t_end="$(date +%s)"
  echo "Creation of 1500 keys took $((t_end - t_start))s" >> "$CURRENT_CASE_DIR/commands.txt"

  # Verify exact total of 1504 keys via paginated list-objects-v2
  local total_keys=0
  local cont_token=""
  while true; do
    local list_cmd=(s3 list-objects-v2 --bucket "$b" --max-keys 1000)
    if [ -n "$cont_token" ]; then
      list_cmd+=(--continuation-token "$cont_token")
    fi
    local l_out
    l_out="$("${list_cmd[@]}" 2>/dev/null || true)"
    local page_cnt
    page_cnt="$(echo "$l_out" | jq '(.Contents // []) | length')"
    total_keys=$((total_keys + page_cnt))

    local is_trunc
    is_trunc="$(echo "$l_out" | jq -r '.IsTruncated // false')"
    if [ "$is_trunc" != "true" ]; then
      break
    fi
    cont_token="$(echo "$l_out" | jq -r '.NextContinuationToken // empty')"
    [ -z "$cont_token" ] && break
  done

  if [ "$total_keys" -ne 1504 ]; then
    echo "ERROR: expected 1504 keys, observed $total_keys" >&2
    record_assertion "FAIL" "total_keys_count" "$total_keys" "1504" "list-objects-v2"
    daemon_stop
    return 1
  fi
  record_assertion "PASS" "total_keys_count" "1504" "1504" "list-objects-v2"

  # DISCOVER a, a-0001, a-9999x
  cli_discover "$b" "$bid" "a" "" "disc_a"
  local s3_mtime_a
  s3_mtime_a="$(head_json "$b" "a" | jq -r .LastModified)"
  local s3_ns_a
  s3_ns_a="$(s3_mtime_to_ns "$s3_mtime_a")"
  local disc_ns_a
  disc_ns_a="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc_a.json")"
  echo "F15_a: s3_ns=$s3_ns_a disc_ns=$disc_ns_a" >> "$CURRENT_CASE_DIR/mtime_compare.txt"
  local s3_sec_a=$(( s3_ns_a / 1000000000 ))
  local disc_sec_a=$(( disc_ns_a / 1000000000 ))
  assert_eq "f15_mtime_match_a" "$disc_sec_a" "$s3_sec_a" "head-object_a"
  assert_response "$CURRENT_CASE_DIR/responses/disc_a.json" outcome="DISCOVERED" present=1

  cli_discover "$b" "$bid" "a-0001" "" "disc_a0001"
  local s3_mtime_a0001
  s3_mtime_a0001="$(head_json "$b" "a-0001" | jq -r .LastModified)"
  local s3_ns_a0001
  s3_ns_a0001="$(s3_mtime_to_ns "$s3_mtime_a0001")"
  local disc_ns_a0001
  disc_ns_a0001="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc_a0001.json")"
  echo "F15_a0001: s3_ns=$s3_ns_a0001 disc_ns=$disc_ns_a0001" >> "$CURRENT_CASE_DIR/mtime_compare.txt"
  local s3_sec_a0001=$(( s3_ns_a0001 / 1000000000 ))
  local disc_sec_a0001=$(( disc_ns_a0001 / 1000000000 ))
  assert_eq "f15_mtime_match_a0001" "$disc_sec_a0001" "$s3_sec_a0001" "head-object_a0001"
  assert_response "$CURRENT_CASE_DIR/responses/disc_a0001.json" outcome="DISCOVERED" present=1

  cli_discover "$b" "$bid" "a-9999x" "" "disc_nonexistent" || true
  assert_response "$CURRENT_CASE_DIR/responses/disc_nonexistent.json" outcome="NOT_FOUND"

  daemon_stop
}

case_F16() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "metrics_interval_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg"

  local info_file="$CURRENT_CASE_DIR/large_object.json"
  large_object_ensure || {
    mark_inconclusive "large_object_not_measured"
    daemon_stop
    return 0
  }
  local size_mib
  size_mib="$(jq -r .selected_mib "$info_file")"
  local sample_dur_ns
  sample_dur_ns="$(jq -r '.samples[0].duration_ns // 0' "$info_file")"
  local dur_s=$(( sample_dur_ns / 1000000000 ))
  if [ "$dur_s" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (${dur_s}s for ${size_mib}MiB)"
    daemon_stop
    return 0
  fi

  bucket_new none b bid
  local k="obj-f16-large"

  local tmp_f="$CURRENT_CASE_DIR/large_f16.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Launch A in background per §6.6
  local pid_a=""
  local timing_a=""
  cli_transition_async "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_a" pid_a timing_a

  # Poll copy in progress per (1)-(2) §6.6
  if ! poll_copy_in_progress "$timing_a" "$dur_s"; then
    mark_inconclusive "copy_in_progress_not_proven"
    kill -9 "$pid_a" 2>/dev/null || true
    daemon_stop
    return 0
  fi

  # When copy proven in progress: send B with same identity per §7.2
  local b_code=0
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_b" || b_code=$?

  wait "$pid_a" 2>/dev/null || true
  unregister_bg_pid "$pid_a"

  local resp_a="$CURRENT_CASE_DIR/responses/main_a.json"
  local resp_b="$CURRENT_CASE_DIR/responses/main_b.json"

  assert_response "$resp_a" outcome="COMPLETED"
  assert_decision "main" "$(jq -r .job_id "$resp_a")" "row5"

  assert_response "$resp_b" outcome="BUSY"
  assert_decision "main" "$(jq -r .job_id "$resp_b")" "pre_busy"

  local t_send_b
  t_send_b="$(jq -r .t_send_ns "$CURRENT_CASE_DIR/responses/main_b.meta.json" 2>/dev/null || echo 0)"
  local t_recv_a
  t_recv_a="$(jq -r .t_recv_ns "$CURRENT_CASE_DIR/responses/main_a.meta.json" 2>/dev/null || echo 0)"

  if [ "$t_send_b" -gt 0 ] && [ "$t_recv_a" -gt 0 ] && [ "$t_send_b" -lt "$t_recv_a" ]; then
    record_assertion "PASS" "send_b_before_recv_a" "$t_send_b" "lt_$t_recv_a" "$timing_a"
  else
    record_assertion "FAIL" "send_b_before_recv_a" "$t_send_b" "lt_$t_recv_a" "$timing_a"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  daemon_stop
}

case_F18() {
  local info_file="$CURRENT_CASE_DIR/large_object.json"
  large_object_ensure || {
    mark_inconclusive "large_object_not_measured"
    return 0
  }
  local size_mib
  size_mib="$(jq -r .selected_mib "$info_file")"
  local sample_dur_ns
  sample_dur_ns="$(jq -r '.samples[0].duration_ns // 0' "$info_file")"
  local dur_s=$(( sample_dur_ns / 1000000000 ))
  if [ "$dur_s" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (${dur_s}s for ${size_mib}MiB)"
    return 0
  fi

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "worker_threads=1" "accept_queue_capacity=1"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f18-large"
  local tmp_f="$CURRENT_CASE_DIR/large_f18.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Start main request async per §6.6
  local pid_main=""
  local timing_main=""
  cli_transition_async "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" pid_main timing_main

  # Prove copy in progress per (1)-(2) §6.6 (no BUSY probe)
  if ! poll_copy_in_progress "$timing_main" "$dur_s"; then
    mark_inconclusive "copy_in_progress_not_proven"
    kill -9 "$pid_main" 2>/dev/null || true
    daemon_stop
    return 0
  fi

  # Record overloaded metrics before burst
  local ov_before=0
  local d_out
  d_out="$(cat "$CURRENT_CASE_DIR/daemon.stdout" 2>/dev/null || true)"
  local last_m
  last_m="$(grep '"event":"metrics"' <<< "$d_out" | tail -n1 || true)"
  if [ -n "$last_m" ]; then
    ov_before="$(echo "$last_m" | jq -r '.overloaded // 0' 2>/dev/null || echo 0)"
  fi

  # Burst 5 DISCOVER in parallel
  local burst_pids=()
  for i in $(seq 1 5); do
    cli_discover "$b" "$bid" "$k" "" "burst_$i" "3s" || true &
    local bpid=$!
    register_bg_pid "$bpid"
    burst_pids+=("$bpid")
  done

  local max_t_recv_burst=0
  for i in $(seq 1 5); do
    wait "${burst_pids[$((i-1))]}" 2>/dev/null || true
    unregister_bg_pid "${burst_pids[$((i-1))]}"
    local t_recv
    t_recv="$(jq -r .t_recv_ns "$CURRENT_CASE_DIR/responses/burst_$i.meta.json" 2>/dev/null || echo 0)"
    if [ "$t_recv" -gt "$max_t_recv_burst" ]; then
      max_t_recv_burst="$t_recv"
    fi
  done

  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "main" "$(jq -r .job_id "$resp")" "row5"

  local t_recv_main
  t_recv_main="$(jq -r .t_recv_ns "$CURRENT_CASE_DIR/responses/main.meta.json" 2>/dev/null || echo 0)"
  if [ "$t_recv_main" -gt "$max_t_recv_burst" ]; then
    record_assertion "PASS" "main_finished_after_burst" "$t_recv_main" "gt_$max_t_recv_burst" "$timing_main"
  else
    record_assertion "FAIL" "main_finished_after_burst" "$t_recv_main" "gt_$max_t_recv_burst" "$timing_main"
  fi

  local saw_overloaded=0
  for i in $(seq 1 5); do
    local out
    out="$(jq -r .outcome "$CURRENT_CASE_DIR/responses/burst_$i.json" 2>/dev/null || echo "")"
    if [ "$out" = "OVERLOADED" ]; then
      saw_overloaded=1
      break
    fi
  done

  if [ $saw_overloaded -eq 1 ]; then
    record_assertion "PASS" "observed_overloaded" "OVERLOADED" "OVERLOADED" "burst_responses"
  else
    record_assertion "FAIL" "observed_overloaded" "none" "OVERLOADED" "burst_responses"
  fi

  daemon_stop

  # Metrics delta overloaded >= 1
  local ov_after=0
  local final_out
  final_out="$(cat "$CURRENT_CASE_DIR/daemon.stdout" 2>/dev/null || true)"
  local final_m
  final_m="$(grep '"event":"metrics"' <<< "$final_out" | tail -n1 || true)"
  if [ -n "$final_m" ]; then
    ov_after="$(echo "$final_m" | jq -r '.overloaded // 0' 2>/dev/null || echo 0)"
  fi
  local delta_ov=$(( ov_after - ov_before ))
  if [ "$delta_ov" -ge 1 ]; then
    record_assertion "PASS" "metrics_delta_overloaded" "$delta_ov" ">=1" "metrics"
  else
    record_assertion "FAIL" "metrics_delta_overloaded" "$delta_ov" ">=1" "metrics"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
}

case_F19() {
  local info_file="$CURRENT_CASE_DIR/large_object.json"
  large_object_ensure || {
    mark_inconclusive "large_object_not_measured"
    return 0
  }
  local size_mib
  size_mib="$(jq -r .selected_mib "$info_file")"
  local sample_dur_ns
  sample_dur_ns="$(jq -r '.samples[0].duration_ns // 0' "$info_file")"
  local dur_s=$(( sample_dur_ns / 1000000000 ))
  if [ "$dur_s" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (${dur_s}s for ${size_mib}MiB)"
    return 0
  fi

  local grace_s=$(( dur_s * 3 ))
  [ "$grace_s" -lt 30 ] && grace_s=30
  local grace_ms=$(( grace_s * 1000 ))

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=$grace_ms"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-f19-large"
  local tmp_f="$CURRENT_CASE_DIR/large_f19.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Async transition per §6.6
  local pid_main=""
  local timing_main=""
  cli_transition_async "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" pid_main timing_main

  # Prove copy in progress per (1)-(2) §6.6
  if ! poll_copy_in_progress "$timing_main" "$dur_s"; then
    mark_inconclusive "copy_in_progress_not_proven"
    kill -9 "$pid_main" 2>/dev/null || true
    daemon_stop
    return 0
  fi

  local t_signal
  t_signal="$(date +%s%N)"
  echo "$t_signal" > "$CURRENT_CASE_DIR/t_signal.txt"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  daemon_stop "SIGTERM" "$(( grace_s + 10 ))"

  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "main" "$(jq -r .job_id "$resp")" "row5"

  local exit_code=""
  exit_code="$(daemon_exit_code "$inv_id")" || case_error "daemon_exit_code_missing"
  assert_cli_exit "$exit_code" "0"

  local stdout_f="$CURRENT_CASE_DIR/daemon.stdout"
  if grep -q '"shutdown_clean"' "$stdout_f" 2>/dev/null; then
    record_assertion "PASS" "shutdown_clean_logged" "logged" "logged" "$stdout_f"
  else
    record_assertion "FAIL" "shutdown_clean_logged" "missing" "logged" "$stdout_f"
  fi

  local sock_f="$(case_run_dir)/transition.sock"
  if [ ! -e "$sock_f" ]; then
    record_assertion "PASS" "socket_removed" "removed" "removed" "$sock_f"
  else
    record_assertion "FAIL" "socket_removed" "exists" "removed" "$sock_f"
  fi

  local t_recv_main
  t_recv_main="$(jq -r .t_recv_ns "$CURRENT_CASE_DIR/responses/main.meta.json" 2>/dev/null || echo 0)"
  if [ "$t_signal" -lt "$t_recv_main" ]; then
    record_assertion "PASS" "signal_before_recv_main" "$t_signal" "lt_$t_recv_main" "$timing_main"
  else
    record_assertion "FAIL" "signal_before_recv_main" "$t_signal" "lt_$t_recv_main" "$timing_main"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
}

case_F20() {
  local info_file="$CURRENT_CASE_DIR/large_object.json"
  large_object_ensure || {
    mark_inconclusive "large_object_not_measured"
    return 0
  }
  local size_mib
  size_mib="$(jq -r .selected_mib "$info_file")"
  local sample_dur_ns
  sample_dur_ns="$(jq -r '.samples[0].duration_ns // 0' "$info_file")"
  local dur_s=$(( sample_dur_ns / 1000000000 ))
  if [ "$dur_s" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (${dur_s}s for ${size_mib}MiB)"
    return 0
  fi

  local grace_ms=$(( (dur_s * 1000) / 5 ))
  [ "$grace_ms" -lt 1000 ] && grace_ms=1000

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=$grace_ms"
  daemon_start "$DAEMON_BIN" "$cfg" "main"

  bucket_new none b bid
  local k="obj-f20-large"
  local tmp_f="$CURRENT_CASE_DIR/large_f20.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Async transition per §6.6
  local pid_main=""
  local timing_main=""
  cli_transition_async "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_trans" pid_main timing_main

  # Prove copy in progress per (1)-(2) §6.6
  if ! poll_copy_in_progress "$timing_main" "$dur_s"; then
    mark_inconclusive "copy_in_progress_not_proven"
    kill -9 "$pid_main" 2>/dev/null || true
    daemon_stop
    return 0
  fi

  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  daemon_stop "SIGTERM" 10
  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  local exit_code=""
  exit_code="$(daemon_exit_code "$inv_id")" || case_error "daemon_exit_code_missing"
  assert_cli_exit "$exit_code" "3"

  local main_stdout="$CURRENT_CASE_DIR/daemon/01-main/stdout"
  local forced_seen=0
  if [ -f "$main_stdout" ] && grep -q '"shutdown_forced"' "$main_stdout" 2>/dev/null; then
    forced_seen=1
  elif [ -f "$main_stdout" ] && grep -q '"log_records_dropped"' "$main_stdout" 2>/dev/null; then
    forced_seen=1
  fi
  if [ $forced_seen -eq 1 ]; then
    record_assertion "PASS" "shutdown_forced_or_dropped" "logged" "logged" "$main_stdout"
  else
    record_assertion "FAIL" "shutdown_forced_or_dropped" "missing" "logged" "$main_stdout"
  fi

  # Restart daemon under invocation 'restart' with same config
  daemon_start "$DAEMON_BIN" "$cfg" "restart"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_retry"
  local resp="$CURRENT_CASE_DIR/responses/main_retry.json"
  local out
  out="$(jq -r .outcome "$resp")"
  if [ "$out" = "COMPLETED" ] || [ "$out" = "ALREADY_IN_TARGET" ]; then
    record_assertion "PASS" "retry_outcome" "$out" "COMPLETED_or_ALREADY" "$resp"
  else
    record_assertion "FAIL" "retry_outcome" "$out" "COMPLETED_or_ALREADY" "$resp"
  fi

  local resp_class
  resp_class="$(jq -r '.storage_class // "COLD"' "$resp")"
  assert_s3_object "$b" "$k" version=- class="$resp_class" md5="$c1"
  daemon_stop
}

case_F21() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  local sock_f="$(case_run_dir)/transition.sock"
  local inode_before
  inode_before="$(stat -c '%i' "$sock_f" 2>/dev/null || echo "0")"

  # Start daemon B with same lock_path
  local b_code=0
  local b_err="$CURRENT_CASE_DIR/daemon_b.stderr"
  "$DAEMON_BIN" --config "$cfg" >/dev/null 2> "$b_err" || b_code=$?

  assert_cli_exit "$b_code" "1"

  if grep -qi "another instance" "$b_err" 2>/dev/null; then
    record_assertion "PASS" "daemon_b_lock_error_logged" "logged" "logged" "$b_err"
  else
    record_assertion "FAIL" "daemon_b_lock_error_logged" "missing" "logged" "$b_err"
  fi

  bucket_new none b bid
  local k="obj-f21"
  echo "content-f21" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "main"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="DISCOVERED"

  local inode_after
  inode_after="$(stat -c '%i' "$sock_f" 2>/dev/null || echo "0")"
  assert_eq "socket_inode_preserved" "$inode_before" "$inode_after"

  daemon_stop
}
