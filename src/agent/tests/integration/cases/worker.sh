#!/usr/bin/env bash
# Purpose: Worker integration test cases (concurrency, crash recovery, pause/races, k0 hint moves).
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.4 (I-WK-03, I-WK-04, I-WK-05, I-WK-07, I-WK-08).
# Key Invariant: Fenced PENDING states prevent double transitions; expired leases resume safely; late CAS fails gracefully.
# Boundary: Exercises worker edge cases against live RGW and transitiond using testhooks.

set -euo pipefail

I_WK_03() {
  local id="I-WK-03"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  local big_file="${CURRENT_CASE_DIR}/big.dat"
  dd if=/dev/urandom of="$big_file" bs=16M count=16 status=none

  run_cmd "put_big" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body "$big_file"
  wait_flush
  rm -f "$big_file"

  local b_id
  bucket_id b_id it-unver

  # Run two eval in parallel
  local pid1 pid2
  start_bg eval_1 pid1 -- "${WS}/bin/rgw-tiering-agent" eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" --config "${WS}/agent.json"
  start_bg eval_2 pid2 -- "${WS}/bin/rgw-tiering-agent" eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" --config "${WS}/agent.json"

  local rc1=0 rc2=0
  wait_bg eval_1 "$pid1" rc1
  wait_bg eval_2 "$pid2" rc2

  local ok_rc1=$([[ "$rc1" -eq 0 ]] && echo "true" || echo "false")
  local ok_rc2=$([[ "$rc2" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "eval_1_rc" "0" "$rc1" "$ok_rc1"
  record_assertion "eval_2_rc" "0" "$rc2" "$ok_rc2"

  local out1="${CURRENT_CASE_DIR}/eval_1.out"
  local out2="${CURRENT_CASE_DIR}/eval_2.out"

  local log1 log2
  log1=$(cat "$out1")
  log2=$(cat "$out2")

  local trans_count=0
  local other_ok=false

  if echo "$log1" | grep -q '"path":"transition"' && echo "$log1" | grep -q '"transition_outcome":"COMPLETED"'; then
    trans_count=$(( trans_count + 1 ))
    if echo "$log2" | grep -qE '"path":"defer_pending"|"result":"conflict"'; then
      other_ok=true
    fi
  fi

  if echo "$log2" | grep -q '"path":"transition"' && echo "$log2" | grep -q '"transition_outcome":"COMPLETED"'; then
    trans_count=$(( trans_count + 1 ))
    if echo "$log1" | grep -qE '"path":"defer_pending"|"result":"conflict"'; then
      other_ok=true
    fi
  fi

  local ok_trans=$([[ "$trans_count" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "exactly_one_completed_transition" "1" "$trans_count" "$ok_trans"
  record_assertion "competing_worker_deferred_or_conflicted" "true" "$other_ok" "$other_ok"

  # Head COLD
  run_cmd "head_cold" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"
  local head_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-head_cold.out"
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_file")
  local ok_class=$([[ "$class" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_cold" "COLD" "$class" "$ok_class"

  # Pending null
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local pending
  pending=$(jq -r .state.pending "$insp_file")
  local ok_pend=$([[ "$pending" == "null" ]] && echo "true" || echo "false")
  record_assertion "pending_is_null" "null" "$pending" "$ok_pend"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_04() {
  local id="I-WK-04"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  bucket_id b_id it-unver

  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  wait_flush

  # Eval with after_cas1:exit using shortlease config
  local code=0
  RGW_TIERING_AGENT_TEST_HOOK="after_cas1:exit" run_cmd_allow_fail "eval_hook" -- "${WS}/bin/rgw-tiering-agent-testhooks" eval \
    --config "${WS}/agent-shortlease.json" \
    --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" || code=$?

  local ok_exit=$([[ "$code" -eq 86 ]] && echo "true" || echo "false")
  record_assertion "crashed_with_code_86" "86" "$code" "$ok_exit"

  # Inspect between runs
  agent_json "inspect_mid" -- "${WS}/bin/rgw-tiering-agent" inspect --config "${WS}/agent-shortlease.json" --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_mid="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_mid.out"
  local score_mid
  score_mid=$(jq -r .state.score "$insp_mid")

  # Wait 21s for lease to expire
  sleep 21

  # Second eval with regular binary
  agent_json "eval_resume" -- "${WS}/bin/rgw-tiering-agent" eval \
    --config "${WS}/agent-shortlease.json" \
    --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local eval2_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-eval_resume.out"

  local path2
  path2=$(grep '"path":' "$eval2_file" | jq -r .path || echo "")
  local ok_path=$([[ "$path2" == "resume" ]] && echo "true" || echo "false")
  record_assertion "resumed_on_second_eval" "resume" "$path2" "$ok_path"

  agent_json "inspect_final" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_final="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect_final.out"
  local score_final
  score_final=$(jq -r .state.score "$insp_final")
  local ok_score=$(float_eq "$score_mid" "$score_final" && echo "true" || echo "false")
  record_assertion "score_preserved_on_resume" "$score_mid" "$score_final" "$ok_score"

  run_cmd "head_cold" -- aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k"
  local head_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-head_cold.out"
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_file")
  local ok_class=$([[ "$class" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_cold" "COLD" "$class" "$ok_class"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_05() {
  local id="I-WK-05"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  bucket_id b_id it-unver

  run_cmd "put_initial" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup cleanup_obj -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  wait_flush

  local pause_file="${WS}/p5"
  rm -f "$pause_file" "${pause_file}.reached"
  touch "$pause_file"
  register_cleanup rm_pause -- rm -f "$pause_file" "${pause_file}.reached"

  local eval_pid
  RGW_TIERING_AGENT_TEST_HOOK="after_cas1:pause:${pause_file}" start_bg eval_paused eval_pid -- \
    "${WS}/bin/rgw-tiering-agent-testhooks" eval \
    --config "${WS}/agent.json" \
    --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  # Wait up to 60s for p5.reached
  local reached=false
  local poll_count=0
  local detect_time=""
  for (( i = 1; i <= 600; i++ )); do
    if [[ -f "${pause_file}.reached" ]]; then
      reached=true
      poll_count=$i
      detect_time=$(date -u +%Y-%m-%dT%H:%M:%SZ)
      break
    fi
    sleep 0.1
  done

  # Record wait trace into p5.wait.json
  jq -n --arg reached "$reached" --argjson polls "$poll_count" --arg ts "$detect_time" \
    '{reached: ($reached == "true"), polls: $polls, detected_at: $ts}' > "${CURRENT_CASE_DIR}/p5.wait.json"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/p5.wait.json")

  local observed_pre=false
  if [[ "$reached" == "true" ]]; then
    run_cmd "observe_p5_reached" -- stat -c '%n %Y %s' "${pause_file}.reached"
    observed_pre=true
  fi
  record_assertion "p5_reached_observed_before_put" "true" "$observed_pre" "$observed_pre"
  record_assertion "reached_hook_before_overwrite" "true" "$reached" "$reached"

  # Overwrite object while paused
  run_cmd "put_overwrite" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/hosts

  # Observe still paused after PUT
  run_cmd "observe_p5_still_paused" -- test -e "${pause_file}.reached"

  # Release pause
  rm -f "$pause_file"

  local eval_paused_rc=0
  wait_bg eval_paused "$eval_pid" eval_paused_rc 60
  local ok_eval_rc=$([[ "$eval_paused_rc" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "eval_paused_rc" "0" "$eval_paused_rc" "$ok_eval_rc"

  local eval_out="${CURRENT_CASE_DIR}/eval_paused.out"
  local outcome today
  outcome=$(python3 -c '
import sys, json
for line in open(sys.argv[1]):
    try:
        obj = json.loads(line)
        if "transition_outcome" in obj:
            print(obj["transition_outcome"])
            break
    except Exception:
        pass
' "$eval_out")
  today=$(python3 -c '
import sys, json
for line in open(sys.argv[1]):
    try:
        obj = json.loads(line)
        if "today" in obj:
            print(obj["today"])
            break
    except Exception:
        pass
' "$eval_out")

  local ok_stale=$([[ "$outcome" == "STALE" ]] && echo "true" || echo "false")
  record_assertion "transition_outcome_stale" "STALE" "$outcome" "$ok_stale"

  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local pending next_eval
  pending=$(jq -r .state.pending "$insp_file")
  next_eval=$(jq -r .state.next_eval_day "$insp_file")

  local ok_pend=$([[ "$pending" == "null" ]] && echo "true" || echo "false")
  local ok_next=$([[ "$next_eval" -eq $(( today + 1 )) ]] && echo "true" || echo "false")
  record_assertion "pending_null" "null" "$pending" "$ok_pend"
  record_assertion "next_eval_is_today_plus_1" "$(( today + 1 ))" "$next_eval" "$ok_next"

  rm -f "${pause_file}.reached"
  unregister_cleanup rm_pause
  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  unregister_cleanup cleanup_obj
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_07() {
  local id="I-WK-07"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  bucket_id b_id it-unver

  wait_fresh_day

  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  wait_flush

  agent_json "eval1" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  agent_json "eval2" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local eval2_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-eval2.out"

  local path moved today
  path=$(grep '"path":' "$eval2_file" | jq -r .path || echo "")
  moved=$(grep '"hint_moved":' "$eval2_file" | jq -r .hint_moved || echo "")
  today=$(grep '"today":' "$eval2_file" | jq -r .today || echo "0")

  local ok_path=$([[ "$path" == "k0" ]] && echo "true" || echo "false")
  local ok_moved=$([[ "$moved" == "true" ]] && echo "true" || echo "false")
  record_assertion "path_k0" "k0" "$path" "$ok_path"
  record_assertion "hint_moved_true" "true" "$moved" "$ok_moved"

  local has_sched=false
  local sh_today
  schedule_has sh_today "tiering-v1-d60" "$today" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_today")" == "true" ]]; then
    has_sched=true
  fi
  record_assertion "schedule_has_today" "true" "$has_sched" "$has_sched"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_08() {
  local id="I-WK-08"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  bucket_id b_id it-unver

  # Establish state first
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  wait_flush
  agent_json "eval_init" -- eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"

  # GET in day D
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  local nowSec d
  nowSec=$(date +%s)
  d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  # Run once with after_cas_commit:exit hook
  local code=0
  RGW_TIERING_AGENT_TEST_HOOK="after_cas_commit:exit" run_cmd_allow_fail "once_crash" -- "${WS}/bin/rgw-tiering-agent-testhooks" once --config "${WS}/agent.json" || code=$?
  local ok_crash=$([[ "$code" -eq 86 ]] && echo "true" || echo "false")
  record_assertion "crashed_with_code_86" "86" "$code" "$ok_crash"

  # Immediately run once with regular binary
  agent_json "once_second" -- once
  local once2_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-once_second.out"

  local job_line
  job_line=$(jobs_where "$once2_file" '.event == "job" and .key_hex == "'"$k_hex"'"')
  local path
  path=$(echo "$job_line" | jq -r .path)
  local ok_path=$([[ "$path" == "k0" ]] && echo "true" || echo "false")
  record_assertion "second_once_path_k0" "k0" "$path" "$ok_path"

  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local next_eval
  next_eval=$(jq -r .state.next_eval_day "$insp_file")

  local next_has_k=false
  local sh_next
  schedule_has sh_next "tiering-v1-d60" "$next_eval" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_next")" == "true" ]]; then
    next_has_k=true
  fi
  record_assertion "next_schedule_has_k" "true" "$next_has_k" "$next_has_k"

  local entry_d_deleted=false
  local sh_d
  schedule_has sh_d "tiering-v1-d60" "$d" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_d")" == "false" ]]; then
    entry_d_deleted=true
  fi
  record_assertion "entry_d_deleted" "true" "$entry_d_deleted" "$entry_d_deleted"

  run_cmd "cleanup_obj" -- aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k"
  write_result "$id" "$CURRENT_STATUS"
}
