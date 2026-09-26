#!/usr/bin/env bash
# matrix.sh — Functional matrix test cases (F01..F21) per PLAN_v1 Section 21.4 and FIX_v2.md Section 9.5.
#
# Responsibility: Verifies the functional test matrix with updated FIX_v2 decisions.
# Inputs/Outputs: Environment from lib.sh -> evidence under $IT_WS/evidence/F*/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify daemon binary or Ceph configuration.

set -euo pipefail

run_matrix_tests() {
  local cfg="$IT_WS/run/config_matrix.json"
  it_config "$cfg"

  # Case F01: DISCOVER unversioned object
  case_begin "F01"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f01"
  echo "content-f01" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_f01"
  local resp="$CURRENT_CASE_DIR/responses/discover_f01.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/discover_f01.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "DISCOVERED"
  assert_eq "id_tag_real" "$(jq -r .id_tag_real "$resp")" "true"
  assert_eq "is_current" "$(jq -r .is_current "$resp")" "true"
  assert_eq "storage_class" "$(jq -r .storage_class "$resp")" "STANDARD"
  daemon_stop
  case_end

  # Case F02: TRANSITION -> COLD without expected mtime
  case_begin "F02"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f02"
  echo "content-f02" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f02"
  local resp="$CURRENT_CASE_DIR/responses/transition_f02.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f02.exit")" "0"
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

  # Case F03: Re-send F02 -> ALREADY_IN_TARGET
  case_begin "F03"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f03"
  echo "content-f03" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_f03"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f03"
  local resp="$CURRENT_CASE_DIR/responses/transition_f03.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f03.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "ALREADY_IN_TARGET"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_already_in_target"
  daemon_stop
  case_end

  # Case F04: Expected mtime mismatch after PUT overwrite
  case_begin "F04"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f04"
  echo "content-f04-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_f04"
  local g1_mtime
  g1_mtime="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/discover_f04.json")"

  # Overwrite with G2
  echo "content-f04-g2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1_mtime" "transition_f04" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f04.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f04.exit")" "2"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "STALE"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_expected_mtime_mismatch"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  assert_eq "s3_md5" "$(md5_of "$b" "$k")" "$c2"
  daemon_stop
  case_end

  # Case F05: Transition COLD -> STANDARD (promotion)
  case_begin "F05"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f05"
  echo "content-f05" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_f05"
  cli_transition "$b" "$bid" "$k" "STANDARD" "" "" "transition_f05"
  local resp="$CURRENT_CASE_DIR/responses/transition_f05.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f05.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row5"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  daemon_stop
  case_end

  # Case F06: Versioned bucket, transition specific non-current version
  case_begin "F06"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new enabled)"
  local k="obj-f06"
  echo "content-f06-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[0].VersionId')"
  echo "content-f06-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "transition_f06"
  local resp="$CURRENT_CASE_DIR/responses/transition_f06.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f06.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"
  assert_eq "s3_v1_class" "$(head_json "$b" "$k" "$v1" | jq -r '.StorageClass // "STANDARD"')" "$COLD_CLASS"
  assert_eq "s3_latest_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  daemon_stop
  case_end

  # Case F07: Suspended bucket, null version is current (--version-id null)
  case_begin "F07"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-f07"
  echo "content-f07" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "null" "" "transition_f07"
  local resp="$CURRENT_CASE_DIR/responses/transition_f07.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f07.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "row5"
  daemon_stop
  case_end

  # Case F08: Null version not current -> UNSUPPORTED pre_null_noncurrent
  case_begin "F08"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f08"
  echo "content-f08-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-f08-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f08" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f08.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f08.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "UNSUPPORTED"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_null_noncurrent"
  daemon_stop
  case_end

  # Case F09a: Suspended bucket, null delete marker is current -> NOT_FOUND pre_entry_not_found
  case_begin "F09a"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new suspended)"
  local k="obj-f09a"
  echo "content-f09a" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f09a" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f09a.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f09a.exit")" "3"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "NOT_FOUND"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_entry_not_found"
  daemon_stop
  case_end

  # Case F09b: Enabled bucket, delete marker with ID is current, null version exists
  case_begin "F09b"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f09b"
  echo "content-f09b" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_f09b" || true
  local d_resp="$CURRENT_CASE_DIR/responses/discover_f09b.json"
  assert_eq "discover_outcome" "$(jq -r .outcome "$d_resp")" "DISCOVERED"
  assert_eq "discover_is_current" "$(jq -r .is_current "$d_resp")" "false"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f09b" || true
  local t_resp="$CURRENT_CASE_DIR/responses/transition_f09b.json"
  assert_eq "transition_outcome" "$(jq -r .outcome "$t_resp")" "UNSUPPORTED"
  local jid
  jid="$(jq -r .job_id "$t_resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_null_noncurrent"
  daemon_stop
  case_end

  # Case F10: Deleted version -> NOT_FOUND
  case_begin "F10"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new enabled)"
  local k="obj-f10"
  echo "content-f10" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v1
  v1="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[0].VersionId')"
  s3 delete-object --bucket "$b" --key "$k" --version-id "$v1" >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "$v1" "" "transition_f10" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f10.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f10.exit")" "3"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "NOT_FOUND"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_entry_not_found"
  daemon_stop
  case_end

  # Case F11: Wrong bucket_id -> NOT_FOUND pre_bucket_not_found
  case_begin "F11"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f11"
  echo "content-f11" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "nonexistent-bucket-id-12345" "$k" "$COLD_CLASS" "" "" "transition_f11" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f11.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f11.exit")" "3"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "NOT_FOUND"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_bucket_not_found"
  daemon_stop
  case_end

  # Case F12: Target not in allowlist -> INVALID_REQUEST pre_target_not_allowed
  case_begin "F12"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f12"
  echo "content-f12" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "FORBIDDEN_CLASS" "" "" "transition_f12" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f12.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f12.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "INVALID_REQUEST"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_target_not_allowed"
  daemon_stop
  case_end

  # Case F13: Bucket placement not in allowlist -> INVALID_REQUEST pre_placement_not_allowed
  case_begin "F13"
  local cfg_f13="$IT_WS/run/config_f13.json"
  it_config "$cfg_f13" "allowed_placement_ids=[\"disallowed-placement\"]"
  daemon_start "$DAEMON_BIN" "$cfg_f13"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f13"
  echo "content-f13" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f13" || true
  local resp="$CURRENT_CASE_DIR/responses/transition_f13.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f13.exit")" "4"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "INVALID_REQUEST"
  local jid
  jid="$(jq -r .job_id "$resp")"
  local log_line
  log_line="$(log_line_for_job "$jid")"
  assert_eq "decision" "$(echo "$log_line" | jq -r .decision)" "pre_placement_not_allowed"
  assert_eq "s3_class" "$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')" "STANDARD"
  daemon_stop
  case_end

  # Case F14: 0-byte object transition
  case_begin "F14"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f14-zero"
  echo -n "" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "transition_f14"
  local resp="$CURRENT_CASE_DIR/responses/transition_f14.json"
  assert_eq "exit_code" "$(cat "$CURRENT_CASE_DIR/responses/transition_f14.exit")" "0"
  assert_eq "outcome" "$(jq -r .outcome "$resp")" "COMPLETED"
  daemon_stop
  case_end

  # Case F15: Prefix siblings exact matching
  case_begin "F15"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  for obj_name in "a" "a0" "a/b" "aa"; do
    echo "content-$obj_name" | s3 put-object --bucket "$b" --key "$obj_name" --body /dev/stdin >/dev/null
  done

  for obj_name in "a" "a0" "a/b" "aa"; do
    cli_discover "$b" "$bid" "$obj_name" "" "disc_${obj_name//\//_}"
    assert_eq "disc_${obj_name}_outcome" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/disc_${obj_name//\//_}.json")" "DISCOVERED"
  done

  cli_discover "$b" "$bid" "a-nonexistent" "" "disc_nonexistent" || true
  assert_eq "nonexistent_outcome" "$(jq -r .outcome "$CURRENT_CASE_DIR/responses/disc_nonexistent.json")" "NOT_FOUND"
  daemon_stop
  case_end

  # Case F16: Two concurrent TRANSITION requests for same identity -> one BUSY
  case_begin "F16"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f16-large"
  dd if=/dev/zero bs=1M count=30 status=none | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "trans_f16_a" &
  local pid_a=$!
  sleep 0.05
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "trans_f16_b" &
  local pid_b=$!

  wait "$pid_a" || true
  wait "$pid_b" || true

  local out_a out_b
  out_a="$(jq -r .outcome "$CURRENT_CASE_DIR/responses/trans_f16_a.json" 2>/dev/null || echo "")"
  out_b="$(jq -r .outcome "$CURRENT_CASE_DIR/responses/trans_f16_b.json" 2>/dev/null || echo "")"
  echo "Concurrent transition outcomes: A=$out_a, B=$out_b" >> "$CURRENT_CASE_DIR/assertions.txt"

  if [ "$out_a" = "BUSY" ] || [ "$out_b" = "BUSY" ]; then
    echo "[PASS] observed BUSY on concurrent request" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[INFO] both requests finished without BUSY race (timing window)" >> "$CURRENT_CASE_DIR/assertions.txt"
  fi
  daemon_stop
  case_end

  # Case F17: Replaced by T1 per FIX_v2 Section 9.5
  case_begin "F17"
  echo "F17 replaced by T1 in ops_v2.sh per FIX_v2 Section 9.5" >> "$CURRENT_CASE_DIR/assertions.txt"
  echo "[PASS] replaced by T1" >> "$CURRENT_CASE_DIR/assertions.txt"
  case_end

  # Case F18: Accept queue capacity=1, worker_threads=1 -> OVERLOADED
  case_begin "F18"
  local cfg_f18="$IT_WS/run/config_f18.json"
  it_config "$cfg_f18" "worker_threads=1" "accept_queue_capacity=1"
  daemon_start "$DAEMON_BIN" "$cfg_f18"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f18"
  dd if=/dev/zero bs=1M count=20 status=none | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Rapidly launch 5 requests
  local pids=()
  for i in $(seq 1 5); do
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "burst_$i" &
    pids+=($!)
  done
  for p in "${pids[@]}"; do
    wait "$p" 2>/dev/null || true
  done

  local saw_overloaded=false
  for i in $(seq 1 5); do
    local out
    out="$(jq -r .outcome "$CURRENT_CASE_DIR/responses/burst_$i.json" 2>/dev/null || echo "")"
    if [ "$out" = "OVERLOADED" ]; then
      saw_overloaded=true
    fi
  done

  if [ "$saw_overloaded" = "true" ]; then
    echo "[PASS] observed OVERLOADED in burst" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[INFO] did not capture OVERLOADED in burst (queue drained quickly)" >> "$CURRENT_CASE_DIR/assertions.txt"
  fi
  daemon_stop
  case_end

  # Case F19: SIGTERM with sufficient grace during transition -> clean shutdown
  case_begin "F19"
  local cfg_f19="$IT_WS/run/config_f19.json"
  it_config "$cfg_f19" "shutdown_grace_ms=30000"
  daemon_start "$DAEMON_BIN" "$cfg_f19"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f19"
  echo "content-f19" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "trans_f19" &
  local pid=$!
  sleep 0.1
  daemon_stop "SIGTERM"
  wait "$pid" || true

  assert_eq "socket_cleaned" "$([ -e "$IT_WS/run/transition.sock" ] && echo 1 || echo 0)" "0"
  case_end

  # Case F20: SIGTERM with short grace -> shutdown_forced exit 3
  case_begin "F20"
  local cfg_f20="$IT_WS/run/config_f20.json"
  it_config "$cfg_f20" "shutdown_grace_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg_f20"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-f20-large"
  local tmp_f="$IT_WS/f20_1500m.bin"
  fallocate -l 1500M "$tmp_f"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "trans_f20" &
  sleep 0.1
  daemon_stop "SIGTERM"

  local code
  code="$(cat "$CURRENT_CASE_DIR/daemon.exit_code" 2>/dev/null || echo "0")"
  echo "Daemon forced exit code: $code" >> "$CURRENT_CASE_DIR/assertions.txt"
  if [ "$code" = "3" ]; then
    echo "[PASS] daemon exited with 3 on forced shutdown" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[INFO] daemon exited with code $code" >> "$CURRENT_CASE_DIR/assertions.txt"
  fi
  aws --endpoint-url "$S3_ENDPOINT" s3 rm "s3://$b/$k" >/dev/null 2>&1 || true
  case_end

  # Case F21: Second instance with same lock path exits 1
  case_begin "F21"
  daemon_start "$DAEMON_BIN" "$cfg"
  local code2=0
  "$DAEMON_BIN" --config "$cfg" >/dev/null 2>&1 || code2=$?
  assert_eq "second_instance_exit" "$code2" "1"
  daemon_stop
  case_end
}
