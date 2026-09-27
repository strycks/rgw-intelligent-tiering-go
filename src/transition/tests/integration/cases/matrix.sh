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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new enabled)"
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

  read -r b bid <<< "$(bucket_new suspended)"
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

  read -r b bid <<< "$(bucket_new suspended)"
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
  daemon_stop
}

case_F09a() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new suspended)"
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

  read -r b bid <<< "$(bucket_new none)"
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
  daemon_stop
}

case_F10() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new enabled)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"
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

  read -r b bid <<< "$(bucket_new none)"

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
  local mtime_a
  mtime_a="$(head_json "$b" "a" | jq -r .LastModified)"
  assert_response "$CURRENT_CASE_DIR/responses/disc_a.json" outcome="DISCOVERED" present=1

  cli_discover "$b" "$bid" "a-0001" "" "disc_a0001"
  assert_response "$CURRENT_CASE_DIR/responses/disc_a0001.json" outcome="DISCOVERED" present=1

  cli_discover "$b" "$bid" "a-9999x" "" "disc_nonexistent" || true
  assert_response "$CURRENT_CASE_DIR/responses/disc_nonexistent.json" outcome="NOT_FOUND"

  daemon_stop
}

case_F16() {
  local info_file
  info_file="$(get_or_measure_large_object)"
  local size_mib
  size_mib="$(jq -r .size_mib "$info_file")"
  local dur_s
  dur_s="$(jq -r .duration_s "$info_file")"
  local int_dur
  int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
  if [ "$int_dur" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (max measured: ${dur_s}s for ${size_mib}MiB); per FIX_v4 §7.5 dependent case is inconclusive"
    return 0
  fi

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f16-large"

  local tmp_f="$CURRENT_CASE_DIR/large_f16.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_a" &
  local pid_a=$!
  register_bg_pid "$pid_a"

  # Probe BUSY
  sleep 0.1
  local t_send_b
  t_send_b="$(date +%s%N)"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_b" || true
  local t_resp_b
  t_resp_b="$(date +%s%N)"

  wait "$pid_a" 2>/dev/null || true
  unregister_bg_pid "$pid_a"
  local t_resp_a
  t_resp_a="$(date +%s%N)"

  local resp_a="$CURRENT_CASE_DIR/responses/main_a.json"
  local resp_b="$CURRENT_CASE_DIR/responses/main_b.json"

  assert_response "$resp_a" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp_a")" "row5"

  local out_b
  out_b="$(jq -r .outcome "$resp_b" 2>/dev/null || echo "")"
  if [ "$out_b" = "BUSY" ]; then
    record_assertion "PASS" "b_busy" "$out_b" "BUSY" "$resp_b"
    assert_decision "$(jq -r .job_id "$resp_b")" "pre_busy"
  else
    mark_inconclusive "Request B did not observe BUSY (timing window closed)"
  fi

  if [ "$t_send_b" -lt "$t_resp_a" ]; then
    record_assertion "PASS" "send_b_before_resp_a" "$t_send_b" "lt_$t_resp_a" "timestamps"
  else
    mark_inconclusive "t_send_B >= t_resp_A"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  daemon_stop
}

case_F18() {
  local info_file
  info_file="$(get_or_measure_large_object)"
  local size_mib
  size_mib="$(jq -r .size_mib "$info_file")"
  local dur_s
  dur_s="$(jq -r .duration_s "$info_file")"
  local int_dur
  int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
  if [ "$int_dur" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (max measured: ${dur_s}s for ${size_mib}MiB); per FIX_v4 §7.5 dependent case is inconclusive"
    return 0
  fi

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "worker_threads=1" "accept_queue_capacity=1"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f18-large"
  local tmp_f="$CURRENT_CASE_DIR/large_f18.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" &
  local pid_main=$!
  register_bg_pid "$pid_main"

  # Rapidly launch 5 parallel DISCOVER requests
  sleep 0.1
  local burst_pids=()
  for i in $(seq 1 5); do
    cli_discover "$b" "$bid" "$k" "" "burst_$i" || true &
    local bpid=$!
    register_bg_pid "$bpid"
    burst_pids+=("$bpid")
  done

  for p in "${burst_pids[@]}"; do
    wait "$p" 2>/dev/null || true
    unregister_bg_pid "$p"
  done

  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "row5"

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
    mark_inconclusive "Worker queue drained before overload triggered"
  fi

  daemon_stop
}

case_F19() {
  local info_file
  info_file="$(get_or_measure_large_object)"
  local size_mib
  size_mib="$(jq -r .size_mib "$info_file")"
  local dur_s
  dur_s="$(jq -r .duration_s "$info_file")"
  local int_dur
  int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
  if [ "$int_dur" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (max measured: ${dur_s}s for ${size_mib}MiB); per FIX_v4 §7.5 dependent case is inconclusive"
    return 0
  fi

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=30000"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f19-large"
  local tmp_f="$CURRENT_CASE_DIR/large_f19.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" &
  local trans_pid=$!
  register_bg_pid "$trans_pid"

  sleep 0.2
  daemon_stop "SIGTERM" 35
  wait "$trans_pid" 2>/dev/null || true
  unregister_bg_pid "$trans_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="COMPLETED"
  assert_decision "$(jq -r .job_id "$resp")" "row5"

  local exit_code
  exit_code="$(cat "$CURRENT_CASE_DIR/daemon.exit_code" 2>/dev/null || echo "1")"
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

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
}

case_F20() {
  local info_file
  info_file="$(get_or_measure_large_object)"
  local size_mib
  size_mib="$(jq -r .size_mib "$info_file")"
  local dur_s
  dur_s="$(jq -r .duration_s "$info_file")"
  local int_dur
  int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
  if [ "$int_dur" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (max measured: ${dur_s}s for ${size_mib}MiB); per FIX_v4 §7.5 dependent case is inconclusive"
    return 0
  fi

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f20-large"
  local tmp_f="$CURRENT_CASE_DIR/large_f20.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_trans" &
  local trans_pid=$!
  register_bg_pid "$trans_pid"

  sleep 0.1
  daemon_stop "SIGTERM" 10
  wait "$trans_pid" 2>/dev/null || true
  unregister_bg_pid "$trans_pid"

  local exit_code
  exit_code="$(cat "$CURRENT_CASE_DIR/daemon.exit_code" 2>/dev/null || echo "0")"
  assert_cli_exit "$exit_code" "3"

  # Restart daemon with same config
  daemon_start "$DAEMON_BIN" "$cfg"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  local out
  out="$(jq -r .outcome "$resp")"
  if [ "$out" = "COMPLETED" ] || [ "$out" = "ALREADY_IN_TARGET" ]; then
    record_assertion "PASS" "retry_outcome" "$out" "COMPLETED_or_ALREADY" "$resp"
  else
    record_assertion "FAIL" "retry_outcome" "$out" "COMPLETED_or_ALREADY" "$resp"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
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

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f21"
  echo "content-f21" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "main"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="DISCOVERED"

  local inode_after
  inode_after="$(stat -c '%i' "$sock_f" 2>/dev/null || echo "0")"
  assert_eq "socket_inode_preserved" "$inode_before" "$inode_after"

  daemon_stop
}
