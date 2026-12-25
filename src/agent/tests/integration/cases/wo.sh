#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Worker optimization integration test cases (parallel reads, transition lane, overloaded lease requeue).
# Spec reference: docs/PLANS/worker-v1/PLAN_v1.md §9.2 (I-WO-01, I-WO-02, I-WO-03).
# Key Invariant: Parallel counter reads & GC deletes; transition lane decouples fast worker; OVERLOADED shortens lease.
# Boundary: Exercises worker optimizations against live Ceph cluster, ingress and custom transitiond instance.

set -euo pipefail

I_WO_01() {
  init_case "I-WO-01"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-unver
  local K="case-I-WO-01-${RANDOM}"
  local KH
  KH=$(key_hex "$K")

  # 1. PUT object into it-unver and wait for ingress flush
  run_cmd put_obj -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$K" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$K"
  wait_flush

  # 2. Add extra counters for ingress ID 2 and 3 using rados setomapval
  local ident
  identity ident "$NS" "it-unver" "$KH"
  local shard shard_ver
  shard=$(jq -r '.shard' <<< "$ident")
  shard_ver=$(jq -r '.shard_version' <<< "$ident")

  local cnt_oid_2=".${B}.${shard_ver}.2.${shard}"
  local cnt_oid_3=".${B}.${shard_ver}.3.${shard}"

  run_cmd set_cnt_2 -- "$rados_bin" -c "$conf" -p tiering-cnt -N "$NS" setomapval "$cnt_oid_2" "$K" "5"
  register_cleanup rm_cnt_2 -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-cnt "$NS" "$cnt_oid_2" "$K"

  run_cmd set_cnt_3 -- "$rados_bin" -c "$conf" -p tiering-cnt -N "$NS" setomapval "$cnt_oid_3" "$K" "7"
  register_cleanup rm_cnt_3 -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-cnt "$NS" "$cnt_oid_3" "$K"

  # 3. Create secondary agent.json with ingress_ids_file pointing to real ID + 2 + 3
  local real_ids_file
  real_ids_file=$(jq -r '.ingress_ids_file' "${WS}/agent.json")
  local real_ids
  real_ids=$(cat "$real_ids_file")
  local extra_ids_file="${CURRENT_CASE_DIR}/ingress_ids.txt"
  printf "%s\n2\n3\n" "$real_ids" | sort -u > "$extra_ids_file"

  local extra_agent_cfg="${CURRENT_CASE_DIR}/agent_extra.json"
  jq --arg f "$extra_ids_file" '.ingress_ids_file = $f' "${WS}/agent.json" > "$extra_agent_cfg"

  # Read real ingress counter value
  local c_raw1
  cnt_raw_inst c_raw1 "$NS" "$B" "$KH" 1
  local val_hex1
  val_hex1=$(jq -r '.value_hex // ""' <<< "$c_raw1")
  local real_cnt=0
  if [[ -n "$val_hex1" ]]; then
    real_cnt=$(python3 -c 'import sys; print(int(bytes.fromhex(sys.argv[1]).decode()))' "$val_hex1")
  fi

  # 4. eval with secondary config
  agent_json eval1 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH" --config "$extra_agent_cfg"
  local eval_rc=$?
  local eval_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-eval1.out"
  local eval_log
  eval_log=$(cat "$eval_out")

  local ok_eval_rc=$([[ "$eval_rc" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "eval_rc" "0" "$eval_rc" "$ok_eval_rc"

  local delta
  delta=$(echo "$eval_log" | jq -r '.delta')
  local expected_delta=$(( real_cnt + 12 ))
  local ok_delta=$([[ "$delta" -eq "$expected_delta" ]] && echo "true" || echo "false")
  record_assertion "delta_is_sum" "$expected_delta" "$delta" "$ok_delta"

  # Inspect live state
  agent_json inspect_live -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH" --config "$extra_agent_cfg"
  local insp_live="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_live.out"
  local D_INIT
  D_INIT=$(jq -r '.state.last_eval_day' "$insp_live")

  # 5. Delete object and create tombstone
  wait_day_closed "$D_INIT"
  run_cmd delete_obj -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$K"

  agent_json eval_tomb -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH" --config "$extra_agent_cfg"
  agent_json inspect_tomb -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH" --config "$extra_agent_cfg"
  local insp_tomb="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  local T
  T=$(jq -r '.state.last_eval_day' "$insp_tomb")

  # 6. Wait day closed T+1 and run gc_drain with secondary config
  wait_day_closed $((T+1))
  gc_drain drain "$B" "$KH" $((T+1)) 4 "$extra_agent_cfg"

  # 7. Check all 3 counters absent
  local c_after1 c_after2 c_after3
  cnt_raw_inst c_after1 "$NS" "$B" "$KH" 1
  cnt_raw_inst c_after2 "$NS" "$B" "$KH" 2
  cnt_raw_inst c_after3 "$NS" "$B" "$KH" 3
  local p1 p2 p3
  p1=$(jq -r '.key_present | tostring' <<< "$c_after1")
  p2=$(jq -r '.key_present | tostring' <<< "$c_after2")
  p3=$(jq -r '.key_present | tostring' <<< "$c_after3")
  local all_absent=$([[ "$p1" == "false" && "$p2" == "false" && "$p3" == "false" ]] && echo "true" || echo "false")
  record_assertion "gc_counters_absent" "true" "$all_absent" "$all_absent"

  # 8. Check state absent
  local s_after
  state_raw_inst s_after "$NS" "$B" "$KH"
  local s_pres
  s_pres=$(jq -r '.key_present | tostring' <<< "$s_after")
  local ok_state_absent=$([[ "$s_pres" == "false" ]] && echo "true" || echo "false")
  record_assertion "gc_state_absent" "false" "$s_pres" "$ok_state_absent"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_WO_02() {
  init_case "I-WO-02"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-unver

  # 1. Create 256 MiB big object
  local k_big="a_big_${RANDOM}"
  local kb_hex
  kb_hex=$(key_hex "$k_big")

  local big_file="${CURRENT_CASE_DIR}/big.dat"
  dd if=/dev/urandom of="$big_file" bs=16M count=16 status=none
  register_cleanup rm_big -- rm -f "$big_file"

  run_cmd put_big -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k_big" --body "$big_file"
  register_cleanup purge_big -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k_big"
  run_cmd rm_big -- rm -f "$big_file"
  unregister_cleanup rm_big

  local id_big
  identity id_big "$NS" "it-unver" "$kb_hex"
  local target_shard num_shards
  target_shard=$(jq -r '.shard' <<< "$id_big")
  num_shards=$(jq -r '.num_shards' <<< "$id_big")

  # 2. Pick small object key that sorts AFTER k_big and matches target_shard
  local k_small
  k_small=$(python3 -c '
import sys, os
sys.path.insert(0, os.path.dirname(os.environ["ITLIB_PY"]))
from itlib import djb32, object_shard_id

k_big = sys.argv[1]
target = int(sys.argv[2])
n_shards = int(sys.argv[3])

idx = 1
while True:
    cand = f"z_small_{idx}"
    if cand > k_big:
        h = djb32(cand.encode("utf-8"))
        if object_shard_id(h, n_shards) == target:
            print(cand)
            break
    idx += 1
' "$k_big" "$target_shard" "$num_shards")

  if [[ -z "$k_small" ]]; then
    echo "Could not find matching shard candidate for small object" >&2
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  local ks_hex
  ks_hex=$(key_hex "$k_small")
  local c_id
  identity c_id "$NS" "it-unver" "$ks_hex"
  local c_shard
  c_shard=$(jq -r '.shard' <<< "$c_id")
  if [[ "$c_shard" -ne "$target_shard" ]]; then
    echo "Candidate shard $c_shard != target $target_shard" >&2
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  # 3. Small object: PUT + 2 GET in the same day -> stays STANDARD -> recalc
  run_cmd put_small -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k_small" --body /etc/issue
  register_cleanup purge_small -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k_small"
  run_cmd get_small_1 -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k_small" "${CURRENT_CASE_DIR}/get1.tmp"
  run_cmd get_small_2 -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k_small" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush

  local today
  today=$(current_day)
  wait_day_closed "$today"

  # 4. Secondary config: worker_count = 1, transition_lane_size = 1
  local cfg_wo2="${CURRENT_CASE_DIR}/agent_wo2.json"
  jq '.worker_count = 1 | .transition_lane_size = 1' "${WS}/agent.json" > "$cfg_wo2"

  # 5. Run once
  agent_json once -- once --config "$cfg_wo2"
  local once_rc=$?
  local once_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once.out"

  local ok_once_rc=$([[ "$once_rc" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "once_rc" "0" "$once_rc" "$ok_once_rc"

  # 6. Parse job logs for big and small objects
  local log_big log_small
  log_big=$(jobs_where "$once_out" '.event == "job" and .key_hex == "'"$kb_hex"'"')
  log_small=$(jobs_where "$once_out" '.event == "job" and .key_hex == "'"$ks_hex"'"')

  local big_outcome
  big_outcome=$(echo "$log_big" | jq -r '.transition_outcome // ""')
  local ok_big_comp=$([[ "$big_outcome" == "COMPLETED" ]] && echo "true" || echo "false")
  record_assertion "big_completed" "COMPLETED" "$big_outcome" "$ok_big_comp"

  local sm_path sm_res
  sm_path=$(echo "$log_small" | jq -r '.path // ""')
  sm_res=$(echo "$log_small" | jq -r '.result // ""')
  local ok_sm_comm=$([[ "$sm_path" == "recalc" && "$sm_res" == "committed" ]] && echo "true" || echo "false")
  record_assertion "small_committed" "recalc/committed" "${sm_path}/${sm_res}" "$ok_sm_comm"

  # Verify timing: start_big < ts_small < ts_big
  local timing_ok
  timing_ok=$(python3 -c '
import json, sys, re
from datetime import datetime, timezone

def parse_iso(s):
    s_clean = re.sub(r"(\.\d{6})\d+", r"\1", s.replace("Z", "+00:00"))
    dt = datetime.fromisoformat(s_clean)
    return dt.timestamp() * 1000

jb = json.loads(sys.argv[1])
js = json.loads(sys.argv[2])

ts_big = parse_iso(jb["ts"])
dur_big = float(jb.get("duration_ms", 0))
start_big = ts_big - dur_big

ts_small = parse_iso(js["ts"])

if start_big < ts_small < ts_big:
    print("true")
else:
    sys.stderr.write(f"Timing mismatch: start_big={start_big} ts_small={ts_small} ts_big={ts_big}\n")
    print("false")
' "$log_big" "$log_small")

  local ok_timing=$([[ "$timing_ok" == "true" ]] && echo "true" || echo "false")
  record_assertion "small_finished_during_big" "true" "$timing_ok" "$ok_timing"

  # Check lane_wait_ms of big object is present (not null)
  local lane_wait
  lane_wait=$(echo "$log_big" | jq -r '.lane_wait_ms')
  local ok_lane_wait=$([[ "$lane_wait" != "null" && -n "$lane_wait" ]] && echo "true" || echo "false")
  record_assertion "big_lane_wait_present" "non-null" "$lane_wait" "$ok_lane_wait"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_WO_03() {
  init_case "I-WO-03"
  wait_fresh_day

  local py_exe
  py_exe=$(readlink -f "$(type -P python3)")
  if [[ -z "$py_exe" ]]; then
    echo "Could not resolve absolute python3 exe" >&2
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  local B
  bucket_id B it-unver

  # 1. Start dedicated transitiond instance for this case: worker_threads = 1, accept_queue_capacity = 1
  local t_sock="${CURRENT_CASE_DIR}/transition.sock"
  local t_lock="${CURRENT_CASE_DIR}/transition.lock"
  local t_asok="${CURRENT_CASE_DIR}/transition.asok"
  local t_json="${CURRENT_CASE_DIR}/transitiond.json"

  jq \
    --arg s "$t_sock" \
    --arg l "$t_lock" \
    --arg a "$t_asok" \
    '.socket_path = $s | .lock_path = $l | .admin_socket_path = $a | .worker_threads = 1 | .accept_queue_capacity = 1 | .request_read_timeout_ms = 30000' \
    "${WS}/transitiond.json" > "$t_json"

  start_transitiond_instance "$CURRENT_CASE_DIR" "$t_json"

  # Secondary agent config pointing transition_socket to dedicated instance
  local extra_agent_cfg="${CURRENT_CASE_DIR}/agent_extra.json"
  jq --arg s "$t_sock" '.transition_socket = $s' "${WS}/agent.json" > "$extra_agent_cfg"

  # (a) Part A: discover_overloaded
  # PUT object that needs transition
  local Ka="case-I-WO-03a-${RANDOM}"
  local KHa
  KHa=$(key_hex "$Ka")
  run_cmd put_obja -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$Ka" --body /etc/issue
  register_cleanup purge_obja -- python3 "$ITLIB_PY" s3_purge_key it-unver "$Ka"
  wait_flush

  # Hold 2 unix connections to saturate thread (1) and accept queue (1)
  local hold_pid_a
  start_bg hold_a hold_pid_a --keep -- python3 "$ITLIB_PY" hold_unix_conns "$t_sock" 2 60
  register_cleanup stop_hold_a -- stop_pid "$hold_pid_a" "$py_exe"

  # Wait for "held 2"
  local i held_a=false
  for (( i = 0; i < 300; i++ )); do
    if [[ -f "${CURRENT_CASE_DIR}/hold_a.out" ]] && grep -q "held 2" "${CURRENT_CASE_DIR}/hold_a.out"; then
      held_a=true
      break
    fi
    sleep 0.1
  done

  if [[ "$held_a" != "true" ]]; then
    echo "Timed out waiting for held 2 in part a" >&2
    stop_pid "$hold_pid_a" "$py_exe" || { write_result "$CURRENT_CASE_ID" "ERROR"; return 1; }
    unregister_cleanup "stop_hold_a"
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  # eval object Ka: should fail DISCOVER with discover_OVERLOADED
  agent_json eval_a -- eval --tenant "" --bucket-instance "$B" --key-hex "$KHa" --config "$extra_agent_cfg"
  local eval_out_a="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-eval_a.out"
  local log_a
  log_a=$(cat "$eval_out_a")

  # Stop holding connections
  stop_pid "$hold_pid_a" "$py_exe" || { write_result "$CURRENT_CASE_ID" "ERROR"; return 1; }
  unregister_cleanup "stop_hold_a"

  local drop_reason_a
  drop_reason_a=$(echo "$log_a" | jq -r '.drop_reason // ""')
  local ok_disc_overload=$([[ "$drop_reason_a" == "discover_OVERLOADED" ]] && echo "true" || echo "false")
  record_assertion "discover_overloaded" "discover_OVERLOADED" "$drop_reason_a" "$ok_disc_overload"

  # (b) Part B: transition_overloaded and lease shortening
  local Kb="case-I-WO-03b-${RANDOM}"
  local KHb
  KHb=$(key_hex "$Kb")
  run_cmd put_objb -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$Kb" --body /etc/issue
  register_cleanup purge_objb -- python3 "$ITLIB_PY" s3_purge_key it-unver "$Kb"
  wait_flush

  local pause_file="${CURRENT_CASE_DIR}/pause_b"
  : > "$pause_file"
  register_cleanup rm_pause_b -- rm -f "$pause_file" "${pause_file}.reached"

  local eval_pid_b
  start_bg eval_b eval_pid_b -- env RGW_TIERING_AGENT_TEST_HOOK="after_cas1:pause:${pause_file}" \
    "${WS}/bin/rgw-tiering-agent-testhooks" eval --tenant "" --bucket-instance "$B" --key-hex "$KHb" --config "$extra_agent_cfg"

  # Wait for hook to reach after_cas1 pause (up to 30s)
  local reached_b=false
  for (( i = 0; i < 300; i++ )); do
    if [[ -f "${pause_file}.reached" ]]; then
      reached_b=true
      break
    fi
    sleep 0.1
  done

  if [[ "$reached_b" != "true" ]]; then
    echo "Timed out waiting for after_cas1 hook pause" >&2
    rm -f "$pause_file" "${pause_file}.reached"
    unregister_cleanup "rm_pause_b"
    stop_pid "$eval_pid_b" "${WS}/bin/rgw-tiering-agent-testhooks" || { write_result "$CURRENT_CASE_ID" "ERROR"; return 1; }
    unregister_cleanup "stop_eval_b"
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  # Now hold 2 connections to overload transitiond
  local hold_pid_b
  start_bg hold_b hold_pid_b --keep -- python3 "$ITLIB_PY" hold_unix_conns "$t_sock" 2 60
  register_cleanup stop_hold_b -- stop_pid "$hold_pid_b" "$py_exe"

  local held_b=false
  for (( i = 0; i < 300; i++ )); do
    if [[ -f "${CURRENT_CASE_DIR}/hold_b.out" ]] && grep -q "held 2" "${CURRENT_CASE_DIR}/hold_b.out"; then
      held_b=true
      break
    fi
    sleep 0.1
  done

  if [[ "$held_b" != "true" ]]; then
    echo "Timed out waiting for held 2 in part b" >&2
    rm -f "$pause_file" "${pause_file}.reached"
    unregister_cleanup "rm_pause_b"
    stop_pid "$hold_pid_b" "$py_exe" || { write_result "$CURRENT_CASE_ID" "ERROR"; return 1; }
    unregister_cleanup "stop_hold_b"
    stop_pid "$eval_pid_b" "${WS}/bin/rgw-tiering-agent-testhooks" || { write_result "$CURRENT_CASE_ID" "ERROR"; return 1; }
    unregister_cleanup "stop_eval_b"
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  # Unpause eval by removing pause_file
  rm -f "$pause_file"
  unregister_cleanup "rm_pause_b"

  # Wait for eval to finish
  local rc_b=0
  wait_bg eval_b "$eval_pid_b" rc_b
  : "$rc_b"
  local t_after_eval_ms
  t_after_eval_ms=$(date +%s%3N)
  unregister_cleanup "stop_eval_b"

  # Stop holding connections
  stop_pid "$hold_pid_b" "$py_exe" || { write_result "$CURRENT_CASE_ID" "ERROR"; return 1; }
  unregister_cleanup "stop_hold_b"

  local log_b
  log_b=$(cat "${CURRENT_CASE_DIR}/eval_b.out")

  local trans_outcome_b
  trans_outcome_b=$(echo "$log_b" | jq -r '.transition_outcome // ""')
  local ok_trans_overload=$([[ "$trans_outcome_b" == "OVERLOADED" ]] && echo "true" || echo "false")
  record_assertion "transition_overloaded" "OVERLOADED" "$trans_outcome_b" "$ok_trans_overload"

  local requeued_b
  requeued_b=$(echo "$log_b" | jq -r '.lease_requeued | tostring')
  local ok_requeued=$([[ "$requeued_b" == "true" ]] && echo "true" || echo "false")
  record_assertion "lease_requeued" "true" "$requeued_b" "$ok_requeued"

  # Inspect object Kb: pending must not be null and 0 < lease_until_unix_ms <= threshold
  local requeue_delay_ms
  requeue_delay_ms=$(jq -e -r '.transition_requeue_delay_ms' "$extra_agent_cfg") || {
    echo "Missing transition_requeue_delay_ms in config" >&2
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  }
  if [[ "$requeue_delay_ms" == "null" || -z "$requeue_delay_ms" ]]; then
    echo "transition_requeue_delay_ms is null or empty" >&2
    write_result "$CURRENT_CASE_ID" "ERROR"
    return 1
  fi

  local threshold=$(( t_after_eval_ms + requeue_delay_ms ))

  agent_json inspect_b -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KHb" --config "$extra_agent_cfg"
  local insp_b="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_b.out"
  local pending_b
  pending_b=$(jq -r '.state.pending' "$insp_b")
  local lease_until_b
  lease_until_b=$(jq -r '.state.pending.lease_until_unix_ms // 0' "$insp_b")

  local ok_pending=false
  if [[ "$pending_b" != "null" && -n "$pending_b" && "$lease_until_b" -le "$threshold" && "$lease_until_b" -gt 0 ]]; then
    ok_pending=true
  fi
  record_assertion "pending_kept" "$threshold" "$lease_until_b" "$ok_pending"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}
