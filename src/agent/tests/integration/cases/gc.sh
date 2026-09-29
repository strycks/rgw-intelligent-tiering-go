#!/usr/bin/env bash
# Purpose: Garbage collection and bucket purge integration tests (I-GC-01..06).
# Spec reference: docs/PLANS/gc/PLAN_v1.md §16.3.
# Key Invariant: Tombstones collected after gc_after_days; deleted buckets purged in reconciler.

set -euo pipefail

I_GC_01() {
  local id="I-GC-01"
  init_case "$id"
  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  # 1. PUT K, GET 1 time, wait_flush
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  # 2. eval -> live state
  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  # 3. delete-object K, eval -> tombstone
  run_cmd "delete_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  agent_json "eval2" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  agent_json "inspect_tomb" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_tomb_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"

  # Check eval2: deleted=true, next_eval_day=t+1, schedule_has_inst(t+1)
  local t next_eval_day is_deleted
  is_deleted=$(jq -r '.state.deleted // false' "$insp_tomb_file")
  t=$(jq -r '.state.last_eval_day' "$insp_tomb_file")
  next_eval_day=$(jq -r '.state.next_eval_day' "$insp_tomb_file")
  local expected_next=$(( t + 1 ))

  local ok_del=$([[ "$is_deleted" == "true" ]] && echo "true" || echo "false")
  record_assertion "eval2_is_deleted" "true" "$is_deleted" "$ok_del"

  local ok_next=$([[ "$next_eval_day" -eq "$expected_next" ]] && echo "true" || echo "false")
  record_assertion "eval2_next_eval_day" "$expected_next" "$next_eval_day" "$ok_next"

  local sched_has=false
  if schedule_has_inst "tiering-v1-d60" "$next_eval_day" "$b_id" "$k_hex"; then
    sched_has=true
  fi
  local ok_sched=$([[ "$sched_has" == "true" ]] && echo "true" || echo "false")
  record_assertion "schedule_has_t_plus_1" "true" "$sched_has" "$ok_sched"

  # 4. wait_day_closed t+1; once (drain up to 3 passes per §16.3 note)
  wait_day_closed "$expected_next"
  local once_calls=0
  local combined_once_log="${CURRENT_CASE_DIR}/combined_once.log"
  rm -f "$combined_once_log"

  while [[ $once_calls -lt 3 ]]; do
    once_calls=$(( once_calls + 1 ))
    agent_json "once_pass_${once_calls}" -- once
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once_pass_${once_calls}.out" >> "$combined_once_log"
    if ! schedule_has_inst "tiering-v1-d60" "$expected_next" "$b_id" "$k_hex"; then
      break
    fi
  done
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/combined_once.log")
  local once_file="$combined_once_log"

  # Find jobs for K in once output:
  # exactly one job with path=gc, result=committed, state_deleted=true, counters_deleted=1
  # all other jobs for K must have path=no_data (per §16.3)
  local gc_jobs other_non_nodata_jobs
  gc_jobs=$(jobs_where "$once_file" '.key_hex == "'"$k_hex"'" and .path == "gc" and .result == "committed" and .state_deleted == true and .counters_deleted == 1')
  local gc_count
  gc_count=$(echo "$gc_jobs" | grep -c '^{"ts"' || true)
  local ok_gc=$([[ "$gc_count" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "job_gc_committed_once" "1" "$gc_count" "$ok_gc"

  other_non_nodata_jobs=$(jobs_where "$once_file" '.key_hex == "'"$k_hex"'" and .path != "gc" and .path != "no_data"')
  local other_count
  other_count=$(echo "$other_non_nodata_jobs" | grep -c '^{"ts"' || true)
  local ok_other=$([[ "$other_count" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "all_other_jobs_no_data" "0" "$other_count" "$ok_other"

  # state_raw_inst key absent
  local st_raw
  st_raw=$(state_raw_inst "tiering-v1-d60" "$b_id" "$k_hex")
  local st_present
  st_present=$(echo "$st_raw" | jq -r '.key_present // false')
  local ok_st_absent=$([[ "$st_present" == "false" ]] && echo "true" || echo "false")
  record_assertion "state_key_absent" "false" "$st_present" "$ok_st_absent"

  # cnt_raw_inst(..., 1) key absent
  local cnt_raw
  cnt_raw=$(cnt_raw_inst "tiering-v1-d60" "$b_id" "$k_hex" "1")
  local cnt_present
  cnt_present=$(echo "$cnt_raw" | jq -r '.key_present // false')
  local ok_cnt_absent=$([[ "$cnt_present" == "false" ]] && echo "true" || echo "false")
  record_assertion "cnt_key_absent" "false" "$cnt_present" "$ok_cnt_absent"

  # entry t+1 absent
  local sched_after=false
  if schedule_has_inst "tiering-v1-d60" "$expected_next" "$b_id" "$k_hex"; then
    sched_after=true
  fi
  local ok_sched_after=$([[ "$sched_after" == "false" ]] && echo "true" || echo "false")
  record_assertion "schedule_t_plus_1_absent" "false" "$sched_after" "$ok_sched_after"

  write_result "$id" "$CURRENT_STATUS"
}

I_GC_02() {
  local id="I-GC-02"
  init_case "$id"
  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  # 1. PUT, GET, flush, eval -> live state
  run_cmd "put_obj1" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj1" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get1.tmp"
  wait_flush
  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  # 2. delete; eval -> tombstone (t)
  run_cmd "delete_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  agent_json "eval2" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  agent_json "inspect_tomb" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_tomb_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  local t
  t=$(jq -r '.state.last_eval_day' "$insp_tomb_file")

  # 3. PUT again + GET (same day t), flush
  run_cmd "put_obj2" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj2" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush

  # 4. wait_day_closed t; once (once 1)
  wait_day_closed "$t"
  agent_json "once1" -- once
  local once1_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once1.out"

  # once 1: job K revived=true
  local revived_job
  revived_job=$(jobs_where "$once1_file" '.key_hex == "'"$k_hex"'" and .revived == true')
  local has_revived
  has_revived=$(echo "$revived_job" | grep -c '^{"ts"' || true)
  local ok_revived=$([[ "$has_revived" -ge 1 ]] && echo "true" || echo "false")
  record_assertion "once1_job_revived_true" "true" "$ok_revived" "$ok_revived"

  # inspect state after once 1: deleted=false
  agent_json "inspect1" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp1_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect1.out"
  local st_del1
  st_del1=$(jq -r '.state.deleted | if . == null then "null" else tostring end' "$insp1_file")
  local ok_not_del=$([[ "$st_del1" == "false" ]] && echo "true" || echo "false")
  record_assertion "once1_state_deleted_false" "false" "$st_del1" "$ok_not_del"

  # 5. wait_day_closed t+1; once (once 2)
  local t_plus_1=$(( t + 1 ))
  wait_day_closed "$t_plus_1"
  agent_json "once2" -- once
  local once2_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once2.out"

  # once 2: no job for K with path=gc
  local gc_jobs2
  gc_jobs2=$(jobs_where "$once2_file" '.key_hex == "'"$k_hex"'" and .path == "gc"')
  local gc_count2
  gc_count2=$(echo "$gc_jobs2" | grep -c '^{"ts"' || true)
  local ok_no_gc=$([[ "$gc_count2" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "once2_no_gc_job" "0" "$gc_count2" "$ok_no_gc"

  # state remains (key_present=true, deleted=false)
  local st_raw2
  st_raw2=$(state_raw_inst "tiering-v1-d60" "$b_id" "$k_hex")
  local st_present2
  st_present2=$(echo "$st_raw2" | jq -r '.key_present // false')
  local ok_st_pres=$([[ "$st_present2" == "true" ]] && echo "true" || echo "false")
  record_assertion "once2_state_present" "true" "$st_present2" "$ok_st_pres"

  agent_json "inspect2" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp2_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect2.out"
  local st_del2
  st_del2=$(jq -r '.state.deleted | if . == null then "null" else tostring end' "$insp2_file")
  local ok_not_del2=$([[ "$st_del2" == "false" ]] && echo "true" || echo "false")
  record_assertion "once2_state_deleted_false" "false" "$st_del2" "$ok_not_del2"

  # counter remains (key_present=true)
  local cnt_raw2
  cnt_raw2=$(cnt_raw_inst "tiering-v1-d60" "$b_id" "$k_hex" "1")
  local cnt_pres2
  cnt_pres2=$(echo "$cnt_raw2" | jq -r '.key_present // false')
  local ok_cnt_pres=$([[ "$cnt_pres2" == "true" ]] && echo "true" || echo "false")
  record_assertion "once2_cnt_present" "true" "$cnt_pres2" "$ok_cnt_pres"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_GC_03() {
  local id="I-GC-03"
  init_case "$id"
  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  # 1. PUT, GET, flush, eval -> live state
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush
  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  # 2. delete-object, eval -> tombstone
  run_cmd "delete_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  agent_json "eval2" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  agent_json "inspect_tomb" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_tomb_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  local t
  t=$(jq -r '.state.last_eval_day' "$insp_tomb_file")
  local expected_next=$(( t + 1 ))

  # 3. wait_day_closed t+1
  wait_day_closed "$expected_next"

  # 4. run rgw-tiering-agent-testhooks once with hook gc_after_counters:exit
  local code=0
  RGW_TIERING_AGENT_TEST_HOOK="gc_after_counters:exit" run_cmd_allow_fail "once_hook" -- \
    "${WS}/bin/rgw-tiering-agent-testhooks" once --config "${WS}/agent.json" || code=$?

  local ok_code=$([[ "$code" -eq 86 ]] && echo "true" || echo "false")
  record_assertion "testhook_exit_86" "86" "$code" "$ok_code"

  # Check: counter absent
  local cnt_raw
  cnt_raw=$(cnt_raw_inst "tiering-v1-d60" "$b_id" "$k_hex" "1")
  local cnt_present
  cnt_present=$(echo "$cnt_raw" | jq -r '.key_present // false')
  local ok_cnt_absent=$([[ "$cnt_present" == "false" ]] && echo "true" || echo "false")
  record_assertion "hook_cnt_absent" "false" "$cnt_present" "$ok_cnt_absent"

  # Check: state remains (tombstone)
  local st_raw
  st_raw=$(state_raw_inst "tiering-v1-d60" "$b_id" "$k_hex")
  local st_present
  st_present=$(echo "$st_raw" | jq -r '.key_present // false')
  local ok_st_present=$([[ "$st_present" == "true" ]] && echo "true" || echo "false")
  record_assertion "hook_state_present" "true" "$st_present" "$ok_st_present"

  # Check: entry t+1 remains
  local sched_has=false
  if schedule_has_inst "tiering-v1-d60" "$expected_next" "$b_id" "$k_hex"; then
    sched_has=true
  fi
  local ok_sched_has=$([[ "$sched_has" == "true" ]] && echo "true" || echo "false")
  record_assertion "hook_schedule_has_t_plus_1" "true" "$sched_has" "$ok_sched_has"

  # 5. run regular once (drain up to 3 passes per §16.3 note)
  local once_calls=0
  local combined_once_log="${CURRENT_CASE_DIR}/combined_once.log"
  rm -f "$combined_once_log"

  while [[ $once_calls -lt 3 ]]; do
    once_calls=$(( once_calls + 1 ))
    agent_json "once2_pass_${once_calls}" -- once
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once2_pass_${once_calls}.out" >> "$combined_once_log"
    if ! schedule_has_inst "tiering-v1-d60" "$expected_next" "$b_id" "$k_hex"; then
      break
    fi
  done
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/combined_once.log")
  local once2_file="$combined_once_log"

  # 2nd run: job K path=gc, discover_outcome=NOT_FOUND, committed
  local gc_jobs2
  gc_jobs2=$(jobs_where "$once2_file" '.key_hex == "'"$k_hex"'" and .path == "gc" and .discover_outcome == "NOT_FOUND" and .result == "committed"')
  local gc_count2
  gc_count2=$(echo "$gc_jobs2" | grep -c '^{"ts"' || true)
  local ok_gc2=$([[ "$gc_count2" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "once2_job_gc_committed" "1" "$gc_count2" "$ok_gc2"

  local other_non_nodata_jobs2
  other_non_nodata_jobs2=$(jobs_where "$once2_file" '.key_hex == "'"$k_hex"'" and .path != "gc" and .path != "no_data"')
  local other_count2
  other_count2=$(echo "$other_non_nodata_jobs2" | grep -c '^{"ts"' || true)
  local ok_other2=$([[ "$other_count2" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "once2_all_other_jobs_no_data" "0" "$other_count2" "$ok_other2"

  # Check: state absent
  local st_raw2
  st_raw2=$(state_raw_inst "tiering-v1-d60" "$b_id" "$k_hex")
  local st_present2
  st_present2=$(echo "$st_raw2" | jq -r '.key_present // false')
  local ok_st_absent2=$([[ "$st_present2" == "false" ]] && echo "true" || echo "false")
  record_assertion "once2_state_absent" "false" "$st_present2" "$ok_st_absent2"

  # Check: entry t+1 absent
  local sched_after2=false
  if schedule_has_inst "tiering-v1-d60" "$expected_next" "$b_id" "$k_hex"; then
    sched_after2=true
  fi
  local ok_sched_after2=$([[ "$sched_after2" == "false" ]] && echo "true" || echo "false")
  record_assertion "once2_schedule_t_plus_1_absent" "false" "$sched_after2" "$ok_sched_after2"

  write_result "$id" "$CURRENT_STATUS"
}

I_GC_04() {
  local id="I-GC-04"
  init_case "$id"
  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  # 1. Complete GC cycle as in I-GC-01
  run_cmd "put_obj1" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj1" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get1.tmp"
  wait_flush
  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  run_cmd "delete_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  agent_json "eval2" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  agent_json "inspect_tomb" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_tomb_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  local t
  t=$(jq -r '.state.last_eval_day' "$insp_tomb_file")
  local t_plus_1=$(( t + 1 ))

  wait_day_closed "$t_plus_1"
  local once_calls=0
  while [[ $once_calls -lt 3 ]]; do
    once_calls=$(( once_calls + 1 ))
    agent_json "once_gc_pass_${once_calls}" -- once
    if ! schedule_has_inst "tiering-v1-d60" "$t_plus_1" "$b_id" "$k_hex"; then
      break
    fi
  done

  # 2. Wait fresh day, PUT K again + GET, flush
  wait_fresh_day
  local nowSec today_put
  nowSec=$(date +%s)
  today_put=$(( nowSec / 60 ))

  run_cmd "put_obj2" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_obj2" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush

  # wait_day_closed for the PUT day; once
  wait_day_closed "$today_put"
  agent_json "once_eval" -- once

  # cnt_total = 2 (baseline from 0, the old value is not added)
  local cnt_res
  cnt_res=$(cnt_total "tiering-v1-d60" "it-unver" "$k_hex")
  local tot
  tot=$(echo "$cnt_res" | jq -r '.total // 0')
  local ok_tot=$([[ "$tot" -eq 2 ]] && echo "true" || echo "false")
  record_assertion "cnt_total_is_2" "2" "$tot" "$ok_tot"

  # inspect: generation=1, last_cnt=2, deleted=false
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local gen last_cnt is_del
  gen=$(jq -r '.state.generation' "$insp_file")
  last_cnt=$(jq -r '.state.last_cnt' "$insp_file")
  is_del=$(jq -r '.state.deleted | if . == null then "null" else tostring end' "$insp_file")

  local ok_gen=$([[ "$gen" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "inspect_generation_1" "1" "$gen" "$ok_gen"

  local ok_last_cnt=$([[ "$last_cnt" -eq 2 ]] && echo "true" || echo "false")
  record_assertion "inspect_last_cnt_2" "2" "$last_cnt" "$ok_last_cnt"

  local ok_not_del=$([[ "$is_del" == "false" ]] && echo "true" || echo "false")
  record_assertion "inspect_deleted_false" "false" "$is_del" "$ok_not_del"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_GC_05() {
  local id="I-GC-05"
  init_case "$id"
  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local b_id
  b_id=$(bucket_id it-ver)

  # PUT K into it-ver
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$k" --body /etc/issue
  local put_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-put_obj.out"
  local v
  v=$(jq -r .VersionId "$put_file")

  local k_hex
  k_hex=$(key_hex "$k" "$v")

  # GET v
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-ver --key "$k" --version-id="$v" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  # eval K\xFFv -> live state
  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  # delete-object --version-id v
  run_cmd "del_ver" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-ver --key "$k" --version-id="$v"

  # eval -> tombstone
  agent_json "eval2" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  agent_json "inspect_tomb" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_tomb_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  local t next_eval_day is_deleted
  is_deleted=$(jq -r '.state.deleted // false' "$insp_tomb_file")
  t=$(jq -r '.state.last_eval_day' "$insp_tomb_file")
  next_eval_day=$(jq -r '.state.next_eval_day' "$insp_tomb_file")
  local expected_next=$(( t + 1 ))

  local ok_del=$([[ "$is_deleted" == "true" ]] && echo "true" || echo "false")
  record_assertion "eval2_is_deleted" "true" "$is_deleted" "$ok_del"

  local ok_next=$([[ "$next_eval_day" -eq "$expected_next" ]] && echo "true" || echo "false")
  record_assertion "eval2_next_eval_day" "$expected_next" "$next_eval_day" "$ok_next"

  # wait_day_closed t+1; once (drain up to 3 passes per §16.3 note)
  wait_day_closed "$expected_next"
  local once_calls=0
  local combined_once_log="${CURRENT_CASE_DIR}/combined_once.log"
  rm -f "$combined_once_log"

  while [[ $once_calls -lt 3 ]]; do
    once_calls=$(( once_calls + 1 ))
    agent_json "once_pass_${once_calls}" -- once
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once_pass_${once_calls}.out" >> "$combined_once_log"
    local cur_sched_days
    cur_sched_days=$(schedule_days_inst "tiering-v1-d60" "$b_id" "$k_hex")
    local has_due=false
    for d_item in $(echo "$cur_sched_days" | jq -r '.[]'); do
      if [[ "$d_item" -le "$expected_next" ]]; then
        has_due=true
        break
      fi
    done
    if [[ "$has_due" == "false" ]]; then
      break
    fi
  done
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/combined_once.log")
  local once_file="$combined_once_log"

  # job path=gc (exactly one job for K with path=gc, all others no_data per §16.3)
  local gc_jobs
  gc_jobs=$(jobs_where "$once_file" '.key_hex == "'"$k_hex"'" and .path == "gc" and .result == "committed" and .state_deleted == true and .counters_deleted == 1')
  local gc_count
  gc_count=$(echo "$gc_jobs" | grep -c '^{"ts"' || true)
  local ok_gc=$([[ "$gc_count" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "job_gc_committed_once" "1" "$gc_count" "$ok_gc"

  local other_non_nodata_jobs
  other_non_nodata_jobs=$(jobs_where "$once_file" '.key_hex == "'"$k_hex"'" and .path != "gc" and .path != "no_data"')
  local other_count
  other_count=$(echo "$other_non_nodata_jobs" | grep -c '^{"ts"' || true)
  local ok_other=$([[ "$other_count" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "all_other_jobs_no_data" "0" "$other_count" "$ok_other"

  # state absent
  local st_raw
  st_raw=$(state_raw_inst "tiering-v1-d60" "$b_id" "$k_hex")
  local st_present
  st_present=$(echo "$st_raw" | jq -r '.key_present // false')
  local ok_st_absent=$([[ "$st_present" == "false" ]] && echo "true" || echo "false")
  record_assertion "state_key_absent" "false" "$st_present" "$ok_st_absent"

  # counter absent
  local cnt_raw
  cnt_raw=$(cnt_raw_inst "tiering-v1-d60" "$b_id" "$k_hex" "1")
  local cnt_present
  cnt_present=$(echo "$cnt_raw" | jq -r '.key_present // false')
  local ok_cnt_absent=$([[ "$cnt_present" == "false" ]] && echo "true" || echo "false")
  record_assertion "cnt_key_absent" "false" "$cnt_present" "$ok_cnt_absent"

  write_result "$id" "$CURRENT_STATUS"
}

I_GC_06() {
  local id="I-GC-06"
  init_case "$id"
  wait_fresh_day

  local b="it-gc-${RANDOM}"
  # Create bucket with placement :intelligent-tiering
  run_cmd "create_bucket" -- aws --endpoint-url "$endpoint" s3api create-bucket \
    --bucket "$b" --create-bucket-configuration LocationConstraint=":intelligent-tiering"

  local b_inst
  b_inst=$(bucket_id "$b")

  local k1="case-${id}-k1-${RANDOM}"
  local k2="case-${id}-k2-${RANDOM}"
  local k1_hex k2_hex
  k1_hex=$(key_hex "$k1")
  k2_hex=$(key_hex "$k2")

  # PUT 2 keys + GET, flush
  run_cmd "put_k1" -- aws --endpoint-url "$endpoint" s3api put-object --bucket "$b" --key "$k1" --body /etc/issue
  run_cmd "get_k1" -- aws --endpoint-url "$endpoint" s3api get-object --bucket "$b" --key "$k1" "${CURRENT_CASE_DIR}/get1.tmp"
  run_cmd "put_k2" -- aws --endpoint-url "$endpoint" s3api put-object --bucket "$b" --key "$k2" --body /etc/issue
  run_cmd "get_k2" -- aws --endpoint-url "$endpoint" s3api get-object --bucket "$b" --key "$k2" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush

  # eval both -> state
  agent_json "eval_k1" -- eval --tenant "" --bucket-instance "$b_inst" --key-hex "$k1_hex"
  agent_json "eval_k2" -- eval --tenant "" --bucket-instance "$b_inst" --key-hex "$k2_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  # Delete 2 objects then delete the bucket
  run_cmd "del_k1" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket "$b" --key "$k1"
  run_cmd "del_k2" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket "$b" --key "$k2"
  run_cmd "del_bucket" -- aws --endpoint-url "$endpoint" s3api delete-bucket --bucket "$b"

  # eval key 1
  agent_json "eval_del" -- eval --tenant "" --bucket-instance "$b_inst" --key-hex "$k1_hex"
  local eval_del_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-eval_del.out"

  # After eval: job path=bucket_deleted
  local del_job
  del_job=$(jobs_where "$eval_del_file" '.path == "bucket_deleted"')
  local has_del_path
  has_del_path=$(echo "$del_job" | grep -c '^{"ts"' || true)
  local ok_del_path=$([[ "$has_del_path" -ge 1 ]] && echo "true" || echo "false")
  record_assertion "eval_path_bucket_deleted" "true" "$ok_del_path" "$ok_del_path"

  # control_fields_inst: reshard_status=DELETED, deleted_day=d
  local ctl_fields
  ctl_fields=$(control_fields_inst "tiering-v1-d60" "$b_inst")
  local r_status d
  r_status=$(echo "$ctl_fields" | jq -r '.reshard_status // empty')
  d=$(echo "$ctl_fields" | jq -r '.deleted_day // empty')

  local ok_rstatus=$([[ "$r_status" == "DELETED" ]] && echo "true" || echo "false")
  record_assertion "control_reshard_status_deleted" "DELETED" "$r_status" "$ok_rstatus"

  local ok_d=$([[ -n "$d" && "$d" != "null" ]] && echo "true" || echo "false")
  record_assertion "control_deleted_day_present" "true" "$ok_d" "$ok_d"

  # reconcile (run A) - not yet due
  agent_json "rec_a" -- reconcile
  local rec_a_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-rec_a.out"

  # Run A: no reconcile_purge for b_inst
  local purge_a
  purge_a=$(jobs_where "$rec_a_file" '.event == "reconcile_purge" and .bucket_instance == "'"$b_inst"'"')
  local purge_a_count
  purge_a_count=$(echo "$purge_a" | grep -c '^{"ts"' || true)
  local ok_purge_a=$([[ "$purge_a_count" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "rec_a_no_purge" "0" "$purge_a_count" "$ok_purge_a"

  # bucket_oids_inst state still has >= 1 OID
  local st_oids_a
  st_oids_a=$(bucket_oids_inst "tiering-state" "tiering-v1-d60" "$b_inst")
  local st_oids_a_len
  st_oids_a_len=$(echo "$st_oids_a" | jq 'length')
  local ok_st_oids_a=$([[ "$st_oids_a_len" -ge 1 ]] && echo "true" || echo "false")
  record_assertion "rec_a_state_oids_ge_1" "true" "$ok_st_oids_a" "$ok_st_oids_a"

  # wait_day_closed d (d = deleted_day)
  wait_day_closed "$d"

  # reconcile (run B) - now due!
  agent_json "rec_b" -- reconcile
  local rec_b_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-rec_b.out"

  # Run B: there is a reconcile_purge line for b_inst with purged=true, errors=0
  local purge_b
  purge_b=$(jobs_where "$rec_b_file" '.event == "reconcile_purge" and .bucket_instance == "'"$b_inst"'" and .purged == true and .errors == 0')
  local purge_b_count
  purge_b_count=$(echo "$purge_b" | grep -c '^{"ts"' || true)
  local ok_purge_b=$([[ "$purge_b_count" -ge 1 ]] && echo "true" || echo "false")
  record_assertion "rec_b_purged_true_errors_0" "true" "$ok_purge_b" "$ok_purge_b"

  # bucket_oids_inst in the state pool has only the control OID left (OID == f".{b_inst}")
  local st_oids_b
  st_oids_b=$(bucket_oids_inst "tiering-state" "tiering-v1-d60" "$b_inst")
  local expected_ctrl_oid=".${b_inst}"
  local st_b_match
  st_b_match=$(echo "$st_oids_b" | jq -r --arg exp "$expected_ctrl_oid" 'length == 1 and .[0] == $exp')
  local ok_st_b=$([[ "$st_b_match" == "true" ]] && echo "true" || echo "false")
  record_assertion "rec_b_state_only_control_oid" "true" "$st_b_match" "$ok_st_b"

  # cnt and schedule pools have no OID of b_inst left
  local cnt_oids_b sched_oids_b
  cnt_oids_b=$(bucket_oids_inst "tiering-cnt" "tiering-v1-d60" "$b_inst")
  sched_oids_b=$(bucket_oids_inst "tiering-schedule" "tiering-v1-d60" "$b_inst")
  local cnt_b_len sched_b_len
  cnt_b_len=$(echo "$cnt_oids_b" | jq 'length')
  sched_b_len=$(echo "$sched_oids_b" | jq 'length')
  local ok_cnt_clean=$([[ "$cnt_b_len" -eq 0 ]] && echo "true" || echo "false")
  local ok_sched_clean=$([[ "$sched_b_len" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "rec_b_cnt_oids_0" "0" "$cnt_b_len" "$ok_cnt_clean"
  record_assertion "rec_b_sched_oids_0" "0" "$sched_b_len" "$ok_sched_clean"

  # control reshard_status=PURGED
  local ctl_b_after
  ctl_b_after=$(control_fields_inst "tiering-v1-d60" "$b_inst")
  local r_status_b
  r_status_b=$(echo "$ctl_b_after" | jq -r '.reshard_status // empty')
  local ok_r_status_b=$([[ "$r_status_b" == "PURGED" ]] && echo "true" || echo "false")
  record_assertion "control_reshard_status_purged" "PURGED" "$r_status_b" "$ok_r_status_b"

  # reconcile (run C)
  agent_json "rec_c" -- reconcile
  local rec_c_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-rec_c.out"

  # Run C: no reconcile_purge for b_inst
  local purge_c
  purge_c=$(jobs_where "$rec_c_file" '.event == "reconcile_purge" and .bucket_instance == "'"$b_inst"'"')
  local purge_c_count
  purge_c_count=$(echo "$purge_c" | grep -c '^{"ts"' || true)
  local ok_purge_c=$([[ "$purge_c_count" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "rec_c_no_purge" "0" "$purge_c_count" "$ok_purge_c"

  write_result "$id" "$CURRENT_STATUS"
}
