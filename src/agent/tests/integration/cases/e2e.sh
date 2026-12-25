#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: End-to-end integration test cases (evaluation, transitions, promotion, overwrite, tombstone).
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.4 (I-E2E-01..05).
# Key Invariant: Verifies complete transition lifecycle, CAS monotonicity, and tombstone revival.
# Boundary: Full stack integration with RGW, ingress, transitiond, and agent.

set -euo pipefail

I_E2E_01() {
  wait_fresh_day

  local id="I-E2E-01"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. PUT + 3 GET
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_run_cleanup it-unver "$k"
  for i in {1..3}; do
    run_cmd "get_obj_${i}" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get_${i}.tmp"
  done
  wait_flush

  local nowSec d
  nowSec=$(date +%s)
  d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  # 2. agent once
  agent_json "once" -- once

  # 3. inspect
  local b_id
  bucket_id b_id it-unver
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"

  local gen score last_cnt last_eval next_eval
  gen=$(jq -r .state.generation "$insp_file")
  score=$(jq -r .state.score "$insp_file")
  last_cnt=$(jq -r .state.last_cnt "$insp_file")
  last_eval=$(jq -r .state.last_eval_day "$insp_file")
  next_eval=$(jq -r .state.next_eval_day "$insp_file")

  local ok_gen=$([[ "$gen" -eq 1 ]] && echo "true" || echo "false")
  local ok_cnt=$([[ "$last_cnt" -eq 4 ]] && echo "true" || echo "false")
  local ok_score=$(float_eq "$score" "2.0" && echo "true" || echo "false")
  local ok_next=$([[ "$next_eval" -eq $(( last_eval + 2 )) ]] && echo "true" || echo "false")

  record_assertion "gen_is_1" "1" "$gen" "$ok_gen"
  record_assertion "last_cnt_is_4" "4" "$last_cnt" "$ok_cnt"
  record_assertion "score_is_2" "2.0" "$score" "$ok_score"
  record_assertion "next_eval_is_last_plus_2" "$(( last_eval + 2 ))" "$next_eval" "$ok_next"

  # 4. Entry D deleted, OID next has K
  local entry_d_deleted=false
  local sh_d
  schedule_has sh_d "tiering-v1-d60" "$d" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_d")" == "false" ]]; then
    entry_d_deleted=true
  fi
  record_assertion "entry_d_deleted" "true" "$entry_d_deleted" "$entry_d_deleted"

  local next_has_k=false
  local sh_next
  schedule_has sh_next "tiering-v1-d60" "$next_eval" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_next")" == "true" ]]; then
    next_has_k=true
  fi
  record_assertion "next_has_k" "true" "$next_has_k" "$next_has_k"

  # Save state for I-E2E-02
  echo "$k" > "${WS}/it/${RUN_ID}/e2e_key"
  echo "$k_hex" > "${WS}/it/${RUN_ID}/e2e_key_hex"
  echo "$next_eval" > "${WS}/it/${RUN_ID}/e2e_next_eval"
  echo "$gen" > "${WS}/it/${RUN_ID}/e2e_gen"
  echo "$score" > "${WS}/it/${RUN_ID}/e2e_score"
  echo "$last_eval" > "${WS}/it/${RUN_ID}/e2e_last_eval"

  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_02() {
  local id="I-E2E-02"
  local k k_hex next_eval gen_before score_before last_eval_before
  k=$(cat "${WS}/it/${RUN_ID}/e2e_key")
  k_hex=$(cat "${WS}/it/${RUN_ID}/e2e_key_hex")
  next_eval=$(cat "${WS}/it/${RUN_ID}/e2e_next_eval")
  gen_before=$(cat "${WS}/it/${RUN_ID}/e2e_gen")
  score_before=$(cat "${WS}/it/${RUN_ID}/e2e_score")
  last_eval_before=$(cat "${WS}/it/${RUN_ID}/e2e_last_eval")

  wait_day_closed "$next_eval"

  # Run agent once
  agent_json "once" -- once
  local once_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once.out"

  # Assert job log of K: path=transition, transition_outcome=COMPLETED
  local job_line
  job_line=$(jobs_where "$once_file" '.event == "job" and .key_hex == "'"$k_hex"'"')
  local path outcome
  path=$(echo "$job_line" | jq -r .path)
  outcome=$(echo "$job_line" | jq -r .transition_outcome)

  local ok_path=$([[ "$path" == "transition" ]] && echo "true" || echo "false")
  local ok_outcome=$([[ "$outcome" == "COMPLETED" ]] && echo "true" || echo "false")
  record_assertion "job_path_transition" "transition" "$path" "$ok_path"
  record_assertion "transition_outcome_completed" "COMPLETED" "$outcome" "$ok_outcome"

  # Head-object COLD
  run_cmd "head_obj" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"
  local head_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-head_obj.out"
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_file")
  local ok_class=$([[ "$class" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_cold" "COLD" "$class" "$ok_class"

  # Inspect
  local b_id
  bucket_id b_id it-unver
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"

  local gen_after score_after pending last_eval_after
  gen_after=$(jq -r .state.generation "$insp_file")
  score_after=$(jq -r .state.score "$insp_file")
  pending=$(jq -r .state.pending "$insp_file")
  last_eval_after=$(jq -r .state.last_eval_day "$insp_file")

  local ok_gen=$([[ "$gen_after" -eq $(( gen_before + 2 )) ]] && echo "true" || echo "false")
  local ok_pending=$([[ "$pending" == "null" ]] && echo "true" || echo "false")

  local k_steps=$(( last_eval_after - last_eval_before ))
  local expected_score
  expected_score=$(python3 -c "print($score_before * (0.5 ** $k_steps))")
  local ok_score=$(float_eq "$score_after" "$expected_score" && echo "true" || echo "false")

  record_assertion "gen_incremented_by_2" "$(( gen_before + 2 ))" "$gen_after" "$ok_gen"
  record_assertion "pending_is_null" "null" "$pending" "$ok_pending"
  record_assertion "score_decayed" "$expected_score" "$score_after" "$ok_score"

  echo "$gen_after" > "${WS}/it/${RUN_ID}/e2e_gen"
  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_03() {
  local id="I-E2E-03"
  local k k_hex
  k=$(cat "${WS}/it/${RUN_ID}/e2e_key")
  k_hex=$(cat "${WS}/it/${RUN_ID}/e2e_key_hex")

  # 4 GETs
  for i in {1..4}; do
    run_cmd "get_obj_${i}" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get_${i}.tmp"
  done
  wait_flush

  local nowSec d
  nowSec=$(date +%s)
  d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  # Run agent once
  agent_json "once" -- once
  local once_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once.out"

  # Assert log: path=transition, COMPLETED, target=STANDARD
  local job_line
  job_line=$(jobs_where "$once_file" '.event == "job" and .key_hex == "'"$k_hex"'"')
  local path outcome target
  path=$(echo "$job_line" | jq -r .path)
  outcome=$(echo "$job_line" | jq -r .transition_outcome)
  target=$(echo "$job_line" | jq -r .target)

  local ok_path=$([[ "$path" == "transition" ]] && echo "true" || echo "false")
  local ok_outcome=$([[ "$outcome" == "COMPLETED" ]] && echo "true" || echo "false")
  local ok_target=$([[ "$target" == "STANDARD" ]] && echo "true" || echo "false")

  record_assertion "job_path_transition" "transition" "$path" "$ok_path"
  record_assertion "transition_outcome_completed" "COMPLETED" "$outcome" "$ok_outcome"
  record_assertion "target_standard" "STANDARD" "$target" "$ok_target"

  # Head-object: StorageClass empty or STANDARD
  run_cmd "head_obj" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"
  local head_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-head_obj.out"
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_file")
  local ok_class=$([[ "$class" == "STANDARD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_standard" "STANDARD" "$class" "$ok_class"

  local raw_shared="${CURRENT_CASE_DIR}/$(printf '%02d' $(( CMD_STEP_SEQ + 1 )))-cleanup_shared.raw"
  mkdir -p "$raw_shared"
  run_cmd "cleanup_shared" -- env "ITLIB_RAW_DIR=${raw_shared}" python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  local f
  for f in "$raw_shared"/*; do
    [[ -e "$f" ]] || continue
    CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${CMD_STEP_SEQ_STR}-cleanup_shared.raw/${f##*/}")
  done
  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_04() {
  wait_fresh_day

  local id="I-E2E-04"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. Setup to COLD like 01-02
  run_cmd "put_initial" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  for i in {1..3}; do
    run_cmd "get_initial_${i}" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get_${i}.tmp"
  done
  wait_flush

  local now1 d1
  now1=$(date +%s)
  d1=$(( now1 / 60 ))
  wait_day_closed "$d1"

  agent_json "once_pass1" -- once

  local b_id
  bucket_id b_id it-unver
  agent_json "inspect_pass1" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local next1
  next1=$(jq -r .state.next_eval_day "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_pass1.out")

  wait_day_closed "$next1"
  agent_json "once_pass2" -- once

  # Assert COLD before overwrite
  run_cmd "head_cold" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"
  local class_before
  class_before=$(jq -r '.StorageClass // "STANDARD"' "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-head_cold.out")
  local ok_cold=$([[ "$class_before" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_cold_before_overwrite" "COLD" "$class_before" "$ok_cold"

  agent_json "inspect_cold" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_cold_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_cold.out"
  local gen0 cnt0
  gen0=$(jq -r .state.generation "$insp_cold_file")
  cnt0=$(jq -r .state.last_cnt "$insp_cold_file")

  # 2. PUT overwrite
  run_cmd "put_overwrite" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/hosts
  run_cmd "head_after_put" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"
  local class_after_put
  class_after_put=$(jq -r '.StorageClass // "STANDARD"' "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-head_after_put.out")
  local ok_std=$([[ "$class_after_put" == "STANDARD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_standard_after_put" "STANDARD" "$class_after_put" "$ok_std"

  wait_flush
  local now2 d2
  now2=$(date +%s)
  d2=$(( now2 / 60 ))
  wait_day_closed "$d2"

  agent_json "once_pass3" -- once

  # 3. Assertions after overwrite evaluation
  local res tot
  cnt_total res "tiering-v1-d60" "it-unver" "$k_hex"
  tot=$(jq -r .total <<<"$res")
  local ok_cnt_tot=$([[ "$tot" -eq $(( cnt0 + 1 )) ]] && echo "true" || echo "false")
  record_assertion "cnt_total_equals_cnt0_plus_1" "$(( cnt0 + 1 ))" "$tot" "$ok_cnt_tot"

  agent_json "inspect_after" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_after_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_after.out"
  local gen_after last_cnt_after
  gen_after=$(jq -r .state.generation "$insp_after_file")
  last_cnt_after=$(jq -r .state.last_cnt "$insp_after_file")

  local ok_gen_after=$([[ "$gen_after" -gt "$gen0" ]] && echo "true" || echo "false")
  local ok_last_cnt=$([[ "$last_cnt_after" -eq "$tot" ]] && echo "true" || echo "false")
  record_assertion "generation_greater_than_gen0" ">$gen0" "$gen_after" "$ok_gen_after"
  record_assertion "last_cnt_equals_tot" "$tot" "$last_cnt_after" "$ok_last_cnt"

  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_05() {
  local id="I-E2E-05"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. Establish state
  run_cmd "put_initial" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  wait_flush

  local b_id
  bucket_id b_id it-unver
  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  local nowSec_init d_init
  nowSec_init=$(date +%s)
  d_init=$(( nowSec_init / 60 ))
  wait_day_closed "$d_init"

  # 2. DELETE object
  run_cmd "delete_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  agent_json "eval_deleted" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  # Assert tombstone
  agent_json "inspect_tombstone" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_tomb_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_tombstone.out"
  local is_del last_cnt tot_tomb
  is_del=$(jq -r .state.deleted "$insp_tomb_file")
  last_cnt=$(jq -r .state.last_cnt "$insp_tomb_file")
  tot_tomb=$(jq -r .tot "$insp_tomb_file")

  local ok_del=$([[ "$is_del" == "true" ]] && echo "true" || echo "false")
  local ok_cnt=$([[ "$last_cnt" -eq "$tot_tomb" ]] && echo "true" || echo "false")
  record_assertion "tombstone_deleted_true" "true" "$is_del" "$ok_del"
  record_assertion "tombstone_last_cnt_equals_tot" "$tot_tomb" "$last_cnt" "$ok_cnt"

  # 3. PUT again + 1 GET
  run_cmd "put_revive" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  run_cmd "get_revive" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get_rev.tmp"
  wait_flush

  local nowSec d
  nowSec=$(date +%s)
  d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  agent_json "once_revive" -- once
  local once_rev_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once_revive.out"

  # Assert log: revived=true, delta=2, score_after=1
  local job_line
  job_line=$(jobs_where "$once_rev_file" '.event == "job" and .key_hex == "'"$k_hex"'"')
  local revived delta score_after
  revived=$(echo "$job_line" | jq -r .revived)
  delta=$(echo "$job_line" | jq -r .delta)
  score_after=$(echo "$job_line" | jq -r .score_after)

  local ok_revived=$([[ "$revived" == "true" ]] && echo "true" || echo "false")
  local ok_delta=$([[ "$delta" -eq 2 ]] && echo "true" || echo "false")
  local ok_score=$(float_eq "$score_after" "1.0" && echo "true" || echo "false")

  record_assertion "revived_true" "true" "$revived" "$ok_revived"
  record_assertion "revived_delta_2" "2" "$delta" "$ok_delta"
  record_assertion "score_after_is_1" "1.0" "$score_after" "$ok_score"

  write_result "$id" "$CURRENT_STATUS"
}
