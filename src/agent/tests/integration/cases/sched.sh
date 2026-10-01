#!/usr/bin/env bash
# Purpose: Scheduler integration test cases (open day gating, multi-day catchup, daemon lifecycle).
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.4 (I-SCH-01..04).
# Key Invariant: Enqueues strictly ascending days; open days never scanned or deleted without flag; clean SIGTERM shutdown.
# Boundary: Exercises scheduler scanning against live RADOS schedule pool.

set -euo pipefail

I_SCH_01() {
  local id="I-SCH-01"

  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  local nowSec today
  nowSec=$(date +%s)
  today=$(( nowSec / 60 ))

  # Run agent once (without --include-open-day)
  agent_json "once" -- once

  local b_id
  bucket_id b_id it-unver
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local st
  st=$(jq -r .state "$insp_file")
  local ok_state=$([[ "$st" == "null" ]] && echo "true" || echo "false")
  record_assertion "state_is_null" "null" "$st" "$ok_state"

  local has_entry=false
  local sh_today
  schedule_has sh_today "tiering-v1-d60" "$today" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_today")" == "true" ]]; then
    has_entry=true
  fi
  record_assertion "entry_today_remains" "true" "$has_entry" "$has_entry"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_SCH_02() {
  local id="I-SCH-02"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # Agent is NOT running.
  # D1: wait_fresh_day, PUT + GET, wait_flush
  wait_fresh_day
  run_cmd "put_d1" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_d1" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get1.tmp"
  wait_flush
  local days1 d1
  schedule_days days1 "tiering-v1-d60" "it-unver" "$k_hex"
  d1=$(jq -r '.[-1]' <<<"$days1")

  # D2: wait_fresh_day, GET, wait_flush
  wait_fresh_day
  run_cmd "get_d2" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush
  local days2 d2
  schedule_days days2 "tiering-v1-d60" "it-unver" "$k_hex"
  d2=$(jq -r '.[-1]' <<<"$days2")

  # D3: wait_fresh_day, GET, wait_flush
  wait_fresh_day
  run_cmd "get_d3" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get3.tmp"
  wait_flush
  local days3 d3
  schedule_days days3 "tiering-v1-d60" "it-unver" "$k_hex"
  d3=$(jq -r '.[-1]' <<<"$days3")

  local ok_consecutive=$([[ "$d2" -eq $(( d1 + 1 )) && "$d3" -eq $(( d2 + 1 )) ]] && echo "true" || echo "false")
  record_assertion "three_consecutive_days" "$d1,$((d1+1)),$((d1+2))" "$d1,$d2,$d3" "$ok_consecutive"

  # Close D3
  wait_day_closed "$d3"

  local nowSec closed_day
  nowSec=$(date +%s)
  closed_day=$(( (nowSec - 15) / 60 - 1 ))

  # Call once repeatedly, at most 3 times, stopping early when no days <= closed_day remain
  local once_calls=0
  local combined_once_log="${CURRENT_CASE_DIR}/combined_once.log"
  rm -f "$combined_once_log"

  while [[ $once_calls -lt 3 ]]; do
    once_calls=$(( once_calls + 1 ))
    agent_json "once_pass_${once_calls}" -- once
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once_pass_${once_calls}.out" >> "$combined_once_log"

    local cur_days
    schedule_days cur_days "tiering-v1-d60" "it-unver" "$k_hex"
    local has_due=false
    for day_item in $(echo "$cur_days" | jq -r '.[]'); do
      if [[ "$day_item" -le "$closed_day" ]]; then
        has_due=true
        break
      fi
    done
    if [[ "$has_due" == "false" ]]; then
      break
    fi
  done

  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/combined_once.log")

  local ok_calls=$([[ "$once_calls" -le 3 ]] && echo "true" || echo "false")
  record_assertion "once_calls_le_3" "<=3" "$once_calls" "$ok_calls"

  # Assert combined log: jobs of K in strictly ascending day order
  local k_jobs
  k_jobs=$(jobs_where "$combined_once_log" '.event == "job" and .key_hex == "'"$k_hex"'"')
  local job_days job_paths
  job_days=$(echo "$k_jobs" | jq -r .day)
  job_paths=$(echo "$k_jobs" | jq -r .path)

  local sorted_days
  sorted_days=$(echo "$job_days" | sort -n)
  local ok_order=$([[ "$job_days" == "$sorted_days" && -n "$job_days" ]] && echo "true" || echo "false")
  record_assertion "ascending_day_order" "true" "$ok_order" "$ok_order"

  # Exactly 1 path=recalc (at D1) and 2 path=k0
  local recalc_cnt k0_cnt
  recalc_cnt=$(awk '/^recalc$/ {c++} END {print c+0}' <<< "$job_paths")
  k0_cnt=$(awk '/^k0$/ {c++} END {print c+0}' <<< "$job_paths")

  local ok_recalc=$([[ "$recalc_cnt" -eq 1 ]] && echo "true" || echo "false")
  local ok_k0=$([[ "$k0_cnt" -eq 2 ]] && echo "true" || echo "false")
  record_assertion "exactly_one_recalc" "1" "$recalc_cnt" "$ok_recalc"
  record_assertion "exactly_two_k0" "2" "$k0_cnt" "$ok_k0"

  # No remaining entries for D1, D2, D3
  local remaining=0
  for d in "$d1" "$d2" "$d3"; do
    local sh_rem
    schedule_has sh_rem "tiering-v1-d60" "$d" "it-unver" "$k_hex"
    if [[ "$(jq -r .key_present <<<"$sh_rem")" == "true" ]]; then
      remaining=$(( remaining + 1 ))
    fi
  done
  local ok_rem=$([[ "$remaining" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "entries_d1_d2_d3_removed" "0" "$remaining" "$ok_rem"

  # last_cnt = tot
  local b_id
  bucket_id b_id it-unver
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local tot last_cnt
  tot=$(jq -r .tot "$insp_file")
  last_cnt=$(jq -r .state.last_cnt "$insp_file")
  local ok_cnt=$([[ "$tot" -eq "$last_cnt" ]] && echo "true" || echo "false")
  record_assertion "last_cnt_equals_tot" "$tot" "$last_cnt" "$ok_cnt"

  # Store closed_day for I-SCH-03
  echo "$closed_day" > "${WS}/it/${RUN_ID}/sch_closed_day"
  echo "$k" > "${WS}/it/${RUN_ID}/last_sch_key"

  write_result "$id" "$CURRENT_STATUS"
}

I_SCH_03() {
  local id="I-SCH-03"
  local closed_day
  closed_day=$(cat "${WS}/it/${RUN_ID}/sch_closed_day")

  local b_id
  bucket_id b_id it-unver

  # Sweep pass to allow scheduler to RemoveOID for now-empty schedule OIDs
  agent_json "once_sweep" -- once

  # Check bucket_oids for tiering-schedule
  local oids_json
  bucket_oids oids_json "tiering-v1-d60" "tiering-schedule" "it-unver"

  local stale_count=0
  for oid in $(echo "$oids_json" | jq -r '.[]'); do
    local d
    d=$(echo "$oid" | cut -d'.' -f1)
    if [[ "$d" =~ ^(0|[1-9][0-9]*)$ ]] && [[ "$d" -le "$closed_day" ]]; then
      stale_count=$(( stale_count + 1 ))
    fi
  done

  local ok_stale=$([[ "$stale_count" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "no_stale_schedule_oids_for_bucket" "0" "$stale_count" "$ok_stale"

  local k=""
  if [[ -f "${WS}/it/${RUN_ID}/last_sch_key" ]]; then
    read -r k < "${WS}/it/${RUN_ID}/last_sch_key"
    if [[ -n "$k" ]]; then
      register_cleanup cleanup_obj -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
      run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
      unregister_cleanup cleanup_obj
    fi
  fi

  write_result "$id" "$CURRENT_STATUS"
}

I_SCH_04() {
  local id="I-SCH-04"

  local grace_ms
  capture grace_ms get_grace -- jq -er '.shutdown_grace_ms // 30000' "${WS}/agent.json"

  local agent_pid
  start_bg agent_run agent_pid -- "${WS}/bin/rgw-tiering-agent" run --config "${WS}/agent.json"

  local daemon_out="${CURRENT_CASE_DIR}/agent_run.out"
  local daemon_err="${CURRENT_CASE_DIR}/agent_run.err"

  # 3 objects GET every 30s over 180s (6 iterations)
  local k1="case-${id}-1-${RANDOM}"
  local k2="case-${id}-2-${RANDOM}"
  local k3="case-${id}-3-${RANDOM}"

  run_cmd "put_obj1" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k1" --body /etc/issue
  register_cleanup cleanup_obj1 -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k1"

  run_cmd "put_obj2" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k2" --body /etc/issue
  register_cleanup cleanup_obj2 -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k2"

  run_cmd "put_obj3" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k3" --body /etc/issue
  register_cleanup cleanup_obj3 -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k3"

  for i in {1..6}; do
    sleep 30
    run_cmd "get_iter_${i}_1" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k1" "${CURRENT_CASE_DIR}/tmp1.dat"
    run_cmd "get_iter_${i}_2" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k2" "${CURRENT_CASE_DIR}/tmp2.dat"
    run_cmd "get_iter_${i}_3" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k3" "${CURRENT_CASE_DIR}/tmp3.dat"
  done

  # Send SIGTERM and record timing
  run_cmd sigterm -- kill -TERM "$agent_pid"
  local t0 t1
  t0=$(date +%s%3N)
  local code=0
  local wait_timeout=$(( grace_ms / 1000 + 30 ))
  wait_bg agent_run "$agent_pid" code "$wait_timeout"
  t1=$(date +%s%3N)

  local elapsed=$(( t1 - t0 ))
  local max_deadline=$(( grace_ms + 30000 ))
  local ok_deadline=$([[ "$elapsed" -le "$max_deadline" ]] && echo "true" || echo "false")
  record_assertion "shutdown_within_deadline" "<= ${max_deadline}" "$elapsed" "$ok_deadline"

  local ok_code=$([[ "$code" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "agent_exit_zero" "0" "$code" "$ok_code"

  # Has startup
  local has_startup=false
  if grep -q '"event":"startup"' "$daemon_out"; then
    has_startup=true
  fi
  record_assertion "has_startup_event" "true" "$has_startup" "$has_startup"

  # Has >= 1 metrics
  local metrics_count
  metrics_count=$(awk '/"event":"metrics"/ {c++} END {print c+0}' "$daemon_out")
  local ok_metrics=$([[ "$metrics_count" -ge 1 ]] && echo "true" || echo "false")
  record_assertion "has_metrics_events" ">=1" "$metrics_count" "$ok_metrics"

  # Last line is shutdown
  local last_line
  last_line=$(tail -n 1 "$daemon_out")
  local is_shutdown=false
  if grep -q '"event":"shutdown"' <<< "$last_line"; then
    is_shutdown=true
  fi
  record_assertion "last_line_is_shutdown" "true" "$is_shutdown" "$is_shutdown"

  # No panic on stderr
  local has_panic=false
  if grep -qi "panic" "$daemon_err"; then
    has_panic=true
  fi
  local no_panic=$([[ "$has_panic" == "false" ]] && echo "true" || echo "false")
  record_assertion "no_panic_on_stderr" "true" "$no_panic" "$no_panic"

  # Check stdout lines JSON and dropped jobs
  local parsed_stats bad_json_lines dropped_other
  parsed_stats=$(python3 -c '
import sys, json
bad_json = 0
dropped_cnt = 0
for line in open(sys.argv[1]):
    line = line.strip()
    if not line:
        continue
    try:
        obj = json.loads(line)
        if obj.get("result") == "dropped":
            r = str(obj.get("drop_reason", ""))
            if not r.startswith("discover_"):
                dropped_cnt += 1
    except Exception:
        bad_json += 1
print(f"{bad_json} {dropped_cnt}")
' "$daemon_out")
  bad_json_lines=$(awk '{print $1}' <<< "$parsed_stats")
  dropped_other=$(awk '{print $2}' <<< "$parsed_stats")

  local ok_json=$([[ "$bad_json_lines" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "all_stdout_lines_json" "0" "$bad_json_lines" "$ok_json"

  local ok_dropped=$([[ "$dropped_other" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "no_non_discover_dropped_jobs" "0" "$dropped_other" "$ok_dropped"

  run_cmd "cleanup_obj1" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k1"
  unregister_cleanup cleanup_obj1
  run_cmd "cleanup_obj2" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k2"
  unregister_cleanup cleanup_obj2
  run_cmd "cleanup_obj3" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k3"
  unregister_cleanup cleanup_obj3

  write_result "$id" "$CURRENT_STATUS"
}
