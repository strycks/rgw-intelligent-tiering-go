#!/usr/bin/env bash
# Purpose: Worker integration test cases (concurrency, crash recovery, pause/races, k0 hint moves).
# Spec reference: PLAN_v1.md §21.6 (I-WK-03, I-WK-04, I-WK-05, I-WK-07, I-WK-08).
# Key Invariant: Fenced PENDING states prevent double transitions; expired leases resume safely; late CAS fails gracefully.
# Boundary: Exercises worker edge cases against live RGW and transitiond using testhooks.

set -euo pipefail

I_WK_03() {
  reset_assertions
  local id="I-WK-03"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # Generate 256 MiB payload
  local big_file="${evidence_dir}/big.dat"
  dd if=/dev/urandom of="$big_file" bs=16M count=16 status=none

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body "$big_file" >/dev/null 2>&1
  wait_flush
  rm -f "$big_file"

  local b_id
  b_id=$(bucket_id it-unver)

  # Run two eval in parallel
  local out1="${evidence_dir}/eval1.log"
  local out2="${evidence_dir}/eval2.log"

  agent eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "$out1" 2>&1 &
  local pid1=$!
  agent eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "$out2" 2>&1 &
  local pid2=$!

  wait "$pid1" || true
  wait "$pid2" || true

  local log1
  log1=$(cat "$out1")
  local log2
  log2=$(cat "$out2")

  local trans_count=0
  if echo "$log1" | grep -q '"path":"transition"' && echo "$log1" | grep -q '"transition_outcome":"COMPLETED"'; then
    trans_count=$(( trans_count + 1 ))
  fi
  if echo "$log2" | grep -q '"path":"transition"' && echo "$log2" | grep -q '"transition_outcome":"COMPLETED"'; then
    trans_count=$(( trans_count + 1 ))
  fi

  local ok_trans=$([[ "$trans_count" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "exactly_one_transition" "1" "$trans_count" "$ok_trans"

  local head_json="${evidence_dir}/head.json"
  aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k" > "$head_json" 2>&1
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_json")
  local ok_class=$([[ "$class" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "class_cold" "COLD" "$class" "$ok_class"

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  local pending
  pending=$(echo "$insp" | jq -r .state.pending)
  local ok_pend=$([[ "$pending" == "null" ]] && echo "true" || echo "false")
  record_assertion "pending_null" "null" "$pending" "$ok_pend"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_04() {
  reset_assertions
  local id="I-WK-04"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush

  # Eval with after_cas1:exit using shortlease config (lease_ms=20000)
  local hook="after_cas1:exit"
  local code=0
  RGW_TIERING_AGENT_TEST_HOOK="$hook" "$WS/bin/rgw-tiering-agent-testhooks" eval \
    --config "$WS/agent-shortlease.json" \
    --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "${evidence_dir}/eval1.log" 2>&1 || code=$?

  local ok_exit=$([[ "$code" -eq 86 ]] && echo "true" || echo "false")
  record_assertion "crashed_with_code_86" "86" "$code" "$ok_exit"

  # Inspect between runs
  local insp_mid
  insp_mid=$(agent inspect --config "$WS/agent-shortlease.json" --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex")
  echo "$insp_mid" > "${evidence_dir}/inspect_mid.json"
  local score_mid
  score_mid=$(echo "$insp_mid" | jq -r .state.score)

  # Wait 21s for lease to expire
  sleep 21

  # Second eval with regular binary and shortlease config
  local eval2_out="${evidence_dir}/eval2.log"
  "$WS/bin/rgw-tiering-agent" eval \
    --config "$WS/agent-shortlease.json" \
    --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "$eval2_out" 2>&1

  local path2
  path2=$(grep '"path":' "$eval2_out" | jq -r .path || echo "")
  local ok_path=$([[ "$path2" == "resume" ]] && echo "true" || echo "false")
  record_assertion "resumed_on_second_eval" "resume" "$path2" "$ok_path"

  local insp_final
  insp_final=$(inspect_json it-unver "$k_hex")
  local score_final
  score_final=$(echo "$insp_final" | jq -r .state.score)
  local ok_score=$(float_eq "$score_mid" "$score_final" && echo "true" || echo "false")
  record_assertion "score_preserved_on_resume" "$score_mid" "$score_final" "$ok_score"

  local head
  head=$(aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k")
  local class
  class=$(echo "$head" | jq -r '.StorageClass // "STANDARD"')
  local ok_class=$([[ "$class" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "class_cold" "COLD" "$class" "$ok_class"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_05() {
  reset_assertions
  local id="I-WK-05"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush

  local pause_file="${WS}/p5"
  rm -f "$pause_file" "${pause_file}.reached"
  touch "$pause_file"

  local hook="after_cas1:pause:${pause_file}"
  local eval_out="${evidence_dir}/eval_paused.log"

  RGW_TIERING_AGENT_TEST_HOOK="$hook" "$WS/bin/rgw-tiering-agent-testhooks" eval \
    --config "$WS/agent.json" \
    --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "$eval_out" 2>&1 &
  local bg_pid=$!

  # Wait for hook to reach pause
  for _ in {1..100}; do
    if [[ -f "${pause_file}.reached" ]]; then
      break
    fi
    sleep 0.1
  done

  # Overwrite PUT while paused
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1

  # Release pause
  rm -f "$pause_file"
  wait "$bg_pid" || true

  local out_outcome
  out_outcome=$(grep '"transition_outcome":' "$eval_out" | jq -r .transition_outcome || echo "")
  local ok_out=$([[ "$out_outcome" == "STALE" ]] && echo "true" || echo "false")
  record_assertion "outcome_stale" "STALE" "$out_outcome" "$ok_out"

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  local pending
  pending=$(echo "$insp" | jq -r .state.pending)
  local ok_pend=$([[ "$pending" == "null" ]] && echo "true" || echo "false")
  record_assertion "pending_null" "null" "$pending" "$ok_pend"

  rm -f "${pause_file}.reached"
  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_07() {
  reset_assertions
  local id="I-WK-07"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  # PUT + wait_flush + eval 1
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush
  agent eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "${evidence_dir}/eval1.log" 2>&1

  # GET + wait_flush + eval 2
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  wait_flush
  local eval2_out="${evidence_dir}/eval2.log"
  agent eval --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex" > "$eval2_out" 2>&1

  local path2
  path2=$(grep '"path":' "$eval2_out" | jq -r .path || echo "")
  local hint_moved
  hint_moved=$(grep '"hint_moved":' "$eval2_out" | jq -r .hint_moved || echo "false")

  local ok_path=$([[ "$path2" == "k0" ]] && echo "true" || echo "false")
  local ok_hint=$([[ "$hint_moved" == "true" ]] && echo "true" || echo "false")
  record_assertion "path_k0" "k0" "$path2" "$ok_path"
  record_assertion "hint_moved_true" "true" "$hint_moved" "$ok_hint"

  local nowSec
  nowSec=$(date +%s)
  local today=$(( nowSec / 60 ))
  local has_sched=false
  if schedule_has "$today" it-unver "$k_hex"; then
    has_sched=true
  fi
  record_assertion "schedule_has_today" "true" "$has_sched" "$has_sched"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_WK_08() {
  reset_assertions
  local id="I-WK-08"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # Create object with state
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush
  agent eval --tenant "" --bucket-instance "$(bucket_id it-unver)" --key-hex "$k_hex" >/dev/null 2>&1

  # Access in day D
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  wait_flush

  local nowSec
  nowSec=$(date +%s)
  local d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  # Run once with after_cas_commit:exit
  local hook="after_cas_commit:exit"
  local code=0
  RGW_TIERING_AGENT_TEST_HOOK="$hook" "$WS/bin/rgw-tiering-agent-testhooks" once \
    --config "$WS/agent.json" > "${evidence_dir}/once_crash.log" 2>&1 || code=$?

  local ok_code=$([[ "$code" -eq 86 ]] && echo "true" || echo "false")
  record_assertion "crashed_with_86" "86" "$code" "$ok_code"

  # Immediately run once again in same day
  local once2_out="${evidence_dir}/once_repaired.log"
  agent once > "$once2_out" 2>&1

  local path2
  path2=$(grep -F "$k_hex" "$once2_out" | grep '"path":' | jq -r .path || echo "")
  local ok_path=$([[ "$path2" == "k0" ]] && echo "true" || echo "false")
  record_assertion "path_k0_on_restart" "k0" "$path2" "$ok_path"

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  local next_day
  next_day=$(echo "$insp" | jq -r .state.next_eval_day)
  local next_has_k=false
  if schedule_has "$next_day" it-unver "$k_hex"; then
    next_has_k=true
  fi
  record_assertion "oid_next_has_k" "true" "$next_has_k" "$next_has_k"

  local d_deleted=false
  if ! schedule_has "$d" it-unver "$k_hex"; then
    d_deleted=true
  fi
  record_assertion "entry_d_deleted" "true" "$d_deleted" "$d_deleted"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}
