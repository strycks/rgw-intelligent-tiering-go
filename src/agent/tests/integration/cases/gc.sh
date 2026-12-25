#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Garbage collection and deleted-bucket purge integration cases (I-GC-01..06).
# Spec reference: docs/PLANS/gc/FIX_v1.md section 7.4 (supersedes docs/PLANS/gc/PLAN_v1.md section 16.3 for these IDs).
# Key Invariant: GC assertions are evaluated over every once pass of a drain; helper errors abort the case (ERROR) and are never read as absent.
# Boundary: Runs through run.sh against the vstart test cluster; touches only it-unver, it-ver and it-gc-* buckets.

set -euo pipefail

# Why drain is used: The Scheduler scans closed days in ascending order and skips jobs matching
# an in-flight InflightKey (which does not contain day). When key K has multiple closed entries
# (PUT day ingress hint, next_eval_day entry from eval, GC due entry), a single once pass often
# processes only the earliest entry for K; subsequent entries are deduped. The PLAN_v1 section 16.3
# note ("same once pass") was therefore non-deterministic. Drain repeatedly calls once (<= 4 passes,
# each being exactly one scheduler pass) until no entry of K remains on a day <= target; all assertions
# evaluate over all jobs of K across all passes.
# Why wait for a fresh day before deleting object: eval on a state with last_eval_day == today
# takes the k0 branch (agent PLAN_v1 section 11.4) and does not create a tombstone.

gc_prologue_unver() {
  # P1: put object
  run_cmd put_obj -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$K" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$K"

  # P2: get object & wait flush
  run_cmd get_obj -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$K" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  # P3: eval1 & inspect live state
  agent_json eval1 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH"
  agent_json inspect_live -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_live="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_live.out"
  D_INIT=$(jq -r '.state.last_eval_day' "$insp_live")
  local live_del
  live_del=$(jq -r '.state.deleted | tostring' "$insp_live")
  assert_eq live_state_deleted false "$live_del"

  # P4: wait day closed D_INIT
  wait_day_closed "$D_INIT"

  # P5: delete object
  run_cmd delete_obj -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$K"

  # P6: eval2 & inspect tombstone
  agent_json eval2 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH"
  agent_json inspect_tomb -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_tomb="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  T=$(jq -r '.state.last_eval_day' "$insp_tomb")
  GEN_TOMB=$(jq -r '.state.generation' "$insp_tomb")
  local tomb_del
  tomb_del=$(jq -r '.state.deleted | tostring' "$insp_tomb")
  assert_eq tomb_deleted true "$tomb_del"
  local after_live="false"
  [[ "$T" -gt "$D_INIT" ]] && after_live="true"
  assert_eq tomb_day_after_live true "$after_live"
  local next_eval
  next_eval=$(jq -r '.state.next_eval_day' "$insp_tomb")
  assert_eq tomb_next_eval_day "$((T+1))" "$next_eval"

  # P7: schedule has entry at T+1
  local sched_res
  schedule_has_inst sched_res "$NS" $((T+1)) "$B" "$KH"
  local sched_pres
  sched_pres=$(jq -r '.key_present | tostring' <<< "$sched_res")
  assert_eq tomb_schedule_t_plus_1 true "$sched_pres"
}

gc_assert_set_a() {
  local S_json="$1"
  local last_day="$2"

  assert_eq drain_closed_entries_remaining 0 "$DRAIN_REMAINING"

  local gc_cnt
  gc_cnt=$(jq -r '.gc_count' <<< "$S_json")
  assert_eq gc_job_count 1 "$gc_cnt"

  local f_path
  f_path=$(jq -r '.first_path' <<< "$S_json")
  assert_eq gc_job_is_first_key_job gc "$f_path"

  local gc_res
  gc_res=$(jq -r '.gc.result' <<< "$S_json")
  assert_eq gc_job_result committed "$gc_res"

  local st_del
  st_del=$(jq -r '.gc.state_deleted | tostring' <<< "$S_json")
  assert_eq gc_job_state_deleted true "$st_del"

  local entry_del
  entry_del=$(jq -r '.gc.entry_deleted | tostring' <<< "$S_json")
  assert_eq gc_job_entry_deleted true "$entry_del"

  local other_cnt
  other_cnt=$(jq -r '.other_not_no_data' <<< "$S_json")
  assert_eq other_key_jobs_not_no_data 0 "$other_cnt"

  local st_raw
  state_raw_inst st_raw "$NS" "$B" "$KH"
  local st_pres
  st_pres=$(jq -r '.key_present | tostring' <<< "$st_raw")
  assert_eq state_key_present_after false "$st_pres"

  local sched_raw
  schedule_has_inst sched_raw "$NS" "$last_day" "$B" "$KH"
  local sched_pres
  sched_pres=$(jq -r '.key_present | tostring' <<< "$sched_raw")
  assert_eq schedule_t_plus_1_present_after false "$sched_pres"
}

I_GC_01() {
  init_case "I-GC-01"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-unver
  local K="case-I-GC-01-${RANDOM}"
  local KH
  KH=$(key_hex "$K")

  local D_INIT T GEN_TOMB
  gc_prologue_unver

  wait_day_closed $((T+1))
  gc_drain drain "$B" "$KH" $((T+1)) 4
  local S
  S=$(key_jobs_summary "${CURRENT_CASE_DIR}/drain.log" "$KH")
  echo "$S" > "${CURRENT_CASE_DIR}/drain.summary.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/drain.summary.json")

  gc_assert_set_a "$S" $((T+1))

  local cnts_del
  cnts_del=$(jq -r '.gc.counters_deleted' <<< "$S")
  assert_eq gc_job_counters_deleted 1 "$cnts_del"

  local disc_out
  disc_out=$(jq -r '.gc.discover_outcome | if . == "" then "none" else . end' <<< "$S")
  assert_eq gc_job_discover_outcome none "$disc_out"

  local c_raw
  cnt_raw_inst c_raw "$NS" "$B" "$KH" 1
  local cnt_pres
  cnt_pres=$(jq -r '.key_present | tostring' <<< "$c_raw")
  assert_eq cnt_key_present_after false "$cnt_pres"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_GC_02() {
  init_case "I-GC-02"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-unver
  local K="case-I-GC-02-${RANDOM}"
  local KH
  KH=$(key_hex "$K")

  local D_INIT T GEN_TOMB
  gc_prologue_unver

  local put_day
  put_day=$(current_day)
  run_cmd put_obj2 -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$K" --body /etc/issue
  run_cmd get_obj2 -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$K" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush

  wait_day_closed "$T"
  agent_json once1 -- once
  local S1
  S1=$(key_jobs_summary "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once1.out" "$KH")
  echo "$S1" > "${CURRENT_CASE_DIR}/once1.summary.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/once1.summary.json")

  agent_json inspect1 -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp1="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect1.out"

  wait_day_closed $((T+1))
  gc_drain drain2 "$B" "$KH" $((T+1)) 4
  local S2
  S2=$(key_jobs_summary "${CURRENT_CASE_DIR}/drain2.log" "$KH")
  echo "$S2" > "${CURRENT_CASE_DIR}/drain2.summary.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/drain2.summary.json")

  agent_json inspect_final -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_final="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_final.out"

  assert_eq reput_same_day_as_t "$T" "$put_day"

  local revived
  revived=$(jq -r '.first.revived | tostring' <<< "$S1")
  assert_eq once1_first_key_job_revived true "$revived"

  local first_res
  first_res=$(jq -r '.first.result' <<< "$S1")
  assert_eq once1_first_key_job_result committed "$first_res"

  local rev_cnt
  rev_cnt=$(jq -r '.revived_count' <<< "$S1")
  assert_eq once1_revived_job_count 1 "$rev_cnt"

  local st_del1
  st_del1=$(jq -r '.state.deleted | tostring' "$insp1")
  assert_eq once1_state_deleted false "$st_del1"

  assert_eq drain2_closed_entries_remaining 0 "$DRAIN_REMAINING"

  local drain2_gc_cnt
  drain2_gc_cnt=$(jq -r '.gc_count' <<< "$S2")
  assert_eq drain2_gc_job_count 0 "$drain2_gc_cnt"

  local st_raw_final
  state_raw_inst st_raw_final "$NS" "$B" "$KH"
  local final_st_pres
  final_st_pres=$(jq -r '.key_present | tostring' <<< "$st_raw_final")
  assert_eq final_state_key_present true "$final_st_pres"

  local final_st_del
  final_st_del=$(jq -r '.state.deleted | tostring' "$insp_final")
  assert_eq final_state_deleted false "$final_st_del"

  local c_raw_final
  cnt_raw_inst c_raw_final "$NS" "$B" "$KH" 1
  local final_c_pres
  final_c_pres=$(jq -r '.key_present | tostring' <<< "$c_raw_final")
  assert_eq final_cnt_key_present true "$final_c_pres"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_GC_03() {
  init_case "I-GC-03"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-unver
  local K="case-I-GC-03-${RANDOM}"
  local KH
  KH=$(key_hex "$K")

  local D_INIT T GEN_TOMB
  gc_prologue_unver

  wait_day_closed $((T+1))

  local hook_rc=0
  RGW_TIERING_AGENT_TEST_HOOK=gc_after_counters:exit RGW_TIERING_AGENT_TEST_HOOK_KEY_HEX="$KH" \
    run_cmd_allow_fail once_hook -- "${WS}/bin/rgw-tiering-agent-testhooks" once --config "${WS}/agent.json" || hook_rc=$?
  assert_eq hook_exit_code 86 "$hook_rc"

  local c_raw_hook
  cnt_raw_inst c_raw_hook "$NS" "$B" "$KH" 1
  local hook_c_pres
  hook_c_pres=$(jq -r '.key_present | tostring' <<< "$c_raw_hook")
  assert_eq hook_cnt_key_present false "$hook_c_pres"

  agent_json inspect_after_hook -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_hook="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_after_hook.out"

  local hook_st_del
  hook_st_del=$(jq -r '.state.deleted | tostring' "$insp_hook")
  assert_eq hook_state_deleted true "$hook_st_del"

  local hook_gen
  hook_gen=$(jq -r '.state.generation' "$insp_hook")
  assert_eq hook_state_generation "$GEN_TOMB" "$hook_gen"

  local hook_next
  hook_next=$(jq -r '.state.next_eval_day' "$insp_hook")
  assert_eq hook_state_next_eval_day "$((T+1))" "$hook_next"

  local sched_hook
  schedule_has_inst sched_hook "$NS" $((T+1)) "$B" "$KH"
  local sched_hook_pres
  sched_hook_pres=$(jq -r '.key_present | tostring' <<< "$sched_hook")
  assert_eq hook_schedule_t_plus_1_present true "$sched_hook_pres"

  gc_drain drain "$B" "$KH" $((T+1)) 4
  local S
  S=$(key_jobs_summary "${CURRENT_CASE_DIR}/drain.log" "$KH")
  echo "$S" > "${CURRENT_CASE_DIR}/drain.summary.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/drain.summary.json")

  gc_assert_set_a "$S" $((T+1))

  local cnts_del
  cnts_del=$(jq -r '.gc.counters_deleted' <<< "$S")
  assert_eq gc_job_counters_deleted 0 "$cnts_del"

  local disc_out
  disc_out=$(jq -r '.gc.discover_outcome | if . == "" then "none" else . end' <<< "$S")
  assert_eq gc_job_discover_outcome NOT_FOUND "$disc_out"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_GC_04() {
  init_case "I-GC-04"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-unver
  local K="case-I-GC-04-${RANDOM}"
  local KH
  KH=$(key_hex "$K")

  local D_INIT T GEN_TOMB
  gc_prologue_unver

  wait_day_closed $((T+1))
  gc_drain drain "$B" "$KH" $((T+1)) 4
  local S
  S=$(key_jobs_summary "${CURRENT_CASE_DIR}/drain.log" "$KH")
  echo "$S" > "${CURRENT_CASE_DIR}/drain.summary.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/drain.summary.json")

  assert_eq pre_drain_closed_entries_remaining 0 "$DRAIN_REMAINING"

  local pre_gc_cnt
  pre_gc_cnt=$(jq -r '.gc_count' <<< "$S")
  assert_eq pre_gc_job_count 1 "$pre_gc_cnt"

  local pre_gc_res
  pre_gc_res=$(jq -r '.gc.result' <<< "$S")
  assert_eq pre_gc_job_result committed "$pre_gc_res"

  local st_pre
  state_raw_inst st_pre "$NS" "$B" "$KH"
  local st_pre_pres
  st_pre_pres=$(jq -r '.key_present | tostring' <<< "$st_pre")
  assert_eq pre_state_key_present false "$st_pre_pres"

  local c_pre
  cnt_raw_inst c_pre "$NS" "$B" "$KH" 1
  local c_pre_pres
  c_pre_pres=$(jq -r '.key_present | tostring' <<< "$c_pre")
  assert_eq pre_cnt_key_present false "$c_pre_pres"

  wait_fresh_day
  local put_day
  put_day=$(current_day)
  run_cmd put_obj2 -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$K" --body /etc/issue
  run_cmd get_obj2 -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$K" "${CURRENT_CASE_DIR}/get2.tmp"
  wait_flush

  local get_day
  get_day=$(current_day)
  wait_day_closed "$put_day"

  agent_json once_eval -- once
  local tot
  cnt_total tot "$NS" it-unver "$KH"

  agent_json inspect_new -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_new="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_new.out"

  assert_eq reput_same_day "$put_day" "$get_day"

  local tot_val
  tot_val=$(jq -r '.total' <<< "$tot")
  assert_eq cnt_total_after 2 "$tot_val"

  local new_gen
  new_gen=$(jq -r '.state.generation' "$insp_new")
  assert_eq new_generation 1 "$new_gen"

  local new_lcnt
  new_lcnt=$(jq -r '.state.last_cnt' "$insp_new")
  assert_eq new_last_cnt 2 "$new_lcnt"

  local new_del
  new_del=$(jq -r '.state.deleted | tostring' "$insp_new")
  assert_eq new_deleted false "$new_del"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_GC_05() {
  init_case "I-GC-05"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local B
  bucket_id B it-ver
  local K="case-I-GC-05-${RANDOM}"

  run_cmd put_obj -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-ver --key "$K" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-ver "$K"
  local put_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-put_obj.out"
  local V
  V=$(jq -r '.VersionId' "$put_out")
  local v_pres="false"
  [[ -n "$V" && "$V" != "null" ]] && v_pres="true"
  assert_eq put_version_id_present true "$v_pres"

  local KH
  KH=$(key_hex "$K" "$V")

  run_cmd get_obj -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-ver --key "$K" --version-id="$V" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  # P3-P4 on it-ver
  agent_json eval1 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH"
  agent_json inspect_live -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_live="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_live.out"
  local D_INIT
  D_INIT=$(jq -r '.state.last_eval_day' "$insp_live")
  local live_del
  live_del=$(jq -r '.state.deleted | tostring' "$insp_live")
  assert_eq live_state_deleted false "$live_del"

  wait_day_closed "$D_INIT"

  run_cmd delete_ver -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-ver --key "$K" --version-id="$V"

  # P6-P7
  agent_json eval2 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH"
  agent_json inspect_tomb -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH"
  local insp_tomb="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tomb.out"
  local T
  T=$(jq -r '.state.last_eval_day' "$insp_tomb")
  local tomb_del
  tomb_del=$(jq -r '.state.deleted | tostring' "$insp_tomb")
  assert_eq tomb_deleted true "$tomb_del"

  local after_live="false"
  [[ "$T" -gt "$D_INIT" ]] && after_live="true"
  assert_eq tomb_day_after_live true "$after_live"

  local next_eval
  next_eval=$(jq -r '.state.next_eval_day' "$insp_tomb")
  assert_eq tomb_next_eval_day "$((T+1))" "$next_eval"

  local sched_res
  schedule_has_inst sched_res "$NS" $((T+1)) "$B" "$KH"
  local sched_pres
  sched_pres=$(jq -r '.key_present | tostring' <<< "$sched_res")
  assert_eq tomb_schedule_t_plus_1 true "$sched_pres"

  wait_day_closed $((T+1))
  gc_drain drain "$B" "$KH" $((T+1)) 4
  local S
  S=$(key_jobs_summary "${CURRENT_CASE_DIR}/drain.log" "$KH")
  echo "$S" > "${CURRENT_CASE_DIR}/drain.summary.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/drain.summary.json")

  gc_assert_set_a "$S" $((T+1))

  local cnts_del
  cnts_del=$(jq -r '.gc.counters_deleted' <<< "$S")
  assert_eq gc_job_counters_deleted 1 "$cnts_del"

  local disc_out
  disc_out=$(jq -r '.gc.discover_outcome | if . == "" then "none" else . end' <<< "$S")
  assert_eq gc_job_discover_outcome none "$disc_out"

  local c_raw
  cnt_raw_inst c_raw "$NS" "$B" "$KH" 1
  local cnt_pres
  cnt_pres=$(jq -r '.key_present | tostring' <<< "$c_raw")
  assert_eq cnt_key_present_after false "$cnt_pres"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_GC_06() {
  init_case "I-GC-06"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local BK="it-gc-${RANDOM}"
  run_cmd create_bucket -- aws --endpoint-url "$endpoint" s3api create-bucket --bucket "$BK" --create-bucket-configuration LocationConstraint=":intelligent-tiering"
  register_cleanup purge_bucket -- python3 "$ITLIB_PY" s3_purge_bucket "$BK"
  local B
  bucket_id B "$BK"

  local K1="k1-${RANDOM}"
  local K2="k2-${RANDOM}"
  local KH1
  KH1=$(key_hex "$K1")
  local KH2
  KH2=$(key_hex "$K2")

  run_cmd put_k1 -- aws --endpoint-url "$endpoint" s3api put-object --bucket "$BK" --key "$K1" --body /etc/issue
  register_cleanup purge_k1 -- python3 "$ITLIB_PY" s3_purge_key "$BK" "$K1"
  run_cmd get_k1 -- aws --endpoint-url "$endpoint" s3api get-object --bucket "$BK" --key "$K1" "${CURRENT_CASE_DIR}/get_k1.tmp"
  run_cmd put_k2 -- aws --endpoint-url "$endpoint" s3api put-object --bucket "$BK" --key "$K2" --body /etc/issue
  register_cleanup purge_k2 -- python3 "$ITLIB_PY" s3_purge_key "$BK" "$K2"
  run_cmd get_k2 -- aws --endpoint-url "$endpoint" s3api get-object --bucket "$BK" --key "$K2" "${CURRENT_CASE_DIR}/get_k2.tmp"
  wait_flush

  agent_json eval_k1 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH1"
  agent_json eval_k2 -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH2"

  agent_json inspect_k1 -- inspect --tenant "" --bucket-instance "$B" --key-hex "$KH1"
  local insp_k1="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_k1.out"
  local D_INIT
  D_INIT=$(jq -r '.state.last_eval_day' "$insp_k1")
  local k1_del
  k1_del=$(jq -r '.state.deleted | tostring' "$insp_k1")
  assert_eq live_k1_state_deleted false "$k1_del"

  wait_day_closed "$D_INIT"

  run_cmd del_k1 -- aws --endpoint-url "$endpoint" s3api delete-object --bucket "$BK" --key "$K1"
  unregister_cleanup purge_k1
  run_cmd del_k2 -- aws --endpoint-url "$endpoint" s3api delete-object --bucket "$BK" --key "$K2"
  unregister_cleanup purge_k2
  run_cmd del_bkt -- aws --endpoint-url "$endpoint" s3api delete-bucket --bucket "$BK"
  unregister_cleanup purge_bucket

  local day_before
  day_before=$(current_day)
  agent_json eval_del -- eval --tenant "" --bucket-instance "$B" --key-hex "$KH1"
  local eval_del_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-eval_del.out"
  local day_after
  day_after=$(current_day)

  local bkt_del_jobs
  bkt_del_jobs=$(jq -s --arg k "$KH1" '[.[] | select(type == "object" and .event == "job" and .key_hex == $k and .path == "bucket_deleted" and .result == "committed")] | length' "$eval_del_out")
  assert_eq eval_del_bucket_deleted_jobs 1 "$bkt_del_jobs"

  local ctl
  control_fields_inst ctl "$NS" "$B"
  local ctl_status
  ctl_status=$(jq -r '.reshard_status' <<< "$ctl")
  assert_eq control_status_after_eval DELETED "$ctl_status"

  local d
  d=$(jq -r '.deleted_day' <<< "$ctl")
  local in_win="false"
  [[ "$d" -ge "$day_before" && "$d" -le "$day_after" ]] && in_win="true"
  assert_eq control_deleted_day_in_eval_window true "$in_win"

  agent_json rec_a -- reconcile
  local rec_a_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-rec_a.out"
  local rec_a_lines
  rec_a_lines=$(jq -s --arg b "$B" '[.[] | select(.event == "reconcile_purge" and .bucket_instance == $b)] | length' "$rec_a_out")
  assert_eq rec_a_purge_lines 0 "$rec_a_lines"

  local oids_a
  bucket_oids_inst oids_a tiering-state "$NS" "$B"
  local other_oids_a_ge_1="false"
  local oids_a_besides_ctrl
  oids_a_besides_ctrl=$(jq --arg ctl ".$B" '[.[] | select(. != $ctl)] | length' <<< "$oids_a")
  [[ "$oids_a_besides_ctrl" -ge 1 ]] && other_oids_a_ge_1="true"
  assert_eq rec_a_state_oids_besides_control_ge_1 true "$other_oids_a_ge_1"

  local oids_a_ctrl
  bucket_oids_inst oids_a_ctrl tiering-control "$NS" "$B"
  local rec_a_ctrl_has_b
  rec_a_ctrl_has_b=$(jq -r --arg ctl ".$B" 'if . == [$ctl] then "true" else "false" end' <<< "$oids_a_ctrl")
  assert_eq rec_a_control_pool_has_control_oid true "$rec_a_ctrl_has_b"

  wait_day_closed "$d"

  agent_json rec_b -- reconcile
  local rec_b_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-rec_b.out"
  local rec_b_lines
  rec_b_lines=$(jq -s --arg b "$B" '[.[] | select(.event == "reconcile_purge" and .bucket_instance == $b)] | length' "$rec_b_out")
  assert_eq rec_b_purge_lines 1 "$rec_b_lines"

  local rec_b_line
  rec_b_line=$(jq -s --arg b "$B" '[.[] | select(.event == "reconcile_purge" and .bucket_instance == $b)][0]' "$rec_b_out")
  local rec_b_p
  rec_b_p=$(jq -r '.purged | tostring' <<< "$rec_b_line")
  assert_eq rec_b_purged true "$rec_b_p"

  local rec_b_e
  rec_b_e=$(jq -r '.errors' <<< "$rec_b_line")
  assert_eq rec_b_errors 0 "$rec_b_e"

  local st_oids_rec
  st_oids_rec=$(jq -r '.state_oids' <<< "$rec_b_line")
  local st_ge_1="false"
  [[ "$st_oids_rec" -ge 1 ]] && st_ge_1="true"
  assert_eq rec_b_state_oids_ge_1 true "$st_ge_1"

  local rem_rec
  rem_rec=$(jq -r '.removed' <<< "$rec_b_line")
  local cnt_oids_rec
  cnt_oids_rec=$(jq -r '.counter_oids' <<< "$rec_b_line")
  local sched_oids_rec
  sched_oids_rec=$(jq -r '.schedule_oids' <<< "$rec_b_line")
  local rem_eq="false"
  [[ "$rem_rec" -eq $((st_oids_rec + cnt_oids_rec + sched_oids_rec)) ]] && rem_eq="true"
  assert_eq rec_b_removed_equals_found true "$rem_eq"

  local oids_state
  bucket_oids_inst oids_state tiering-state "$NS" "$B"
  local oids_cnt
  bucket_oids_inst oids_cnt tiering-cnt "$NS" "$B"
  local oids_sched
  bucket_oids_inst oids_sched tiering-schedule "$NS" "$B"
  local oids_ctrl_b
  bucket_oids_inst oids_ctrl_b tiering-control "$NS" "$B"

  local st_len
  st_len=$(jq 'length' <<< "$oids_state")
  assert_eq rec_b_state_oids 0 "$st_len"

  local ctrl_only
  ctrl_only=$(jq -r --arg ctl ".$B" 'if . == [$ctl] then "true" else "false" end' <<< "$oids_ctrl_b")
  assert_eq rec_b_control_pool_only_control_oid true "$ctrl_only"

  local cnt_len
  cnt_len=$(jq 'length' <<< "$oids_cnt")
  assert_eq rec_b_cnt_oids 0 "$cnt_len"

  local sched_len
  sched_len=$(jq 'length' <<< "$oids_sched")
  assert_eq rec_b_sched_oids 0 "$sched_len"

  local ctl2
  control_fields_inst ctl2 "$NS" "$B"
  local ctl2_status
  ctl2_status=$(jq -r '.reshard_status' <<< "$ctl2")
  assert_eq control_status_after_purge PURGED "$ctl2_status"

  local ctl2_del_day
  ctl2_del_day=$(jq -r '.deleted_day' <<< "$ctl2")
  assert_eq control_deleted_day_unchanged "$d" "$ctl2_del_day"

  agent_json rec_c -- reconcile
  local rec_c_out="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-rec_c.out"
  local rec_c_lines
  rec_c_lines=$(jq -s --arg b "$B" '[.[] | select(.event == "reconcile_purge" and .bucket_instance == $b)] | length' "$rec_c_out")
  assert_eq rec_c_purge_lines 0 "$rec_c_lines"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}
