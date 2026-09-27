#!/usr/bin/env bash
# Purpose: End-to-end integration test cases (evaluation, transitions, promotion, overwrite, tombstone).
# Spec reference: PLAN_v1.md §21.6 (I-E2E-01..05).
# Key Invariant: Verifies complete transition lifecycle, CAS monotonicity, and tombstone revival.
# Boundary: Full stack integration with RGW, ingress, transitiond, and agent.

set -euo pipefail

I_E2E_01() {
  reset_assertions
  local id="I-E2E-01"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. PUT + 3 GET
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  for _ in {1..3}; do
    aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  done
  wait_flush

  local nowSec
  nowSec=$(date +%s)
  local d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  # 2. agent once
  agent once > "${evidence_dir}/once.log" 2>&1

  # 3. Inspect state
  local insp
  insp=$(inspect_json it-unver "$k_hex")
  echo "$insp" > "${evidence_dir}/inspect.json"

  local gen
  gen=$(echo "$insp" | jq -r .state.generation)
  local score
  score=$(echo "$insp" | jq -r .state.score)
  local last_cnt
  last_cnt=$(echo "$insp" | jq -r .state.last_cnt)
  local last_eval
  last_eval=$(echo "$insp" | jq -r .state.last_eval_day)
  local next_eval
  next_eval=$(echo "$insp" | jq -r .state.next_eval_day)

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
  if ! schedule_has "$d" it-unver "$k_hex"; then
    entry_d_deleted=true
  fi
  record_assertion "entry_d_deleted" "true" "$entry_d_deleted" "$entry_d_deleted"

  local next_has_k=false
  if schedule_has "$next_eval" it-unver "$k_hex"; then
    next_has_k=true
  fi
  record_assertion "next_has_k" "true" "$next_has_k" "$next_has_k"

  # Save state for I-E2E-02
  echo "$k" > "${WS}/e2e_key"
  echo "$k_hex" > "${WS}/e2e_key_hex"
  echo "$next_eval" > "${WS}/e2e_next_eval"
  echo "$gen" > "${WS}/e2e_gen"
  echo "$score" > "${WS}/e2e_score"
  echo "$last_eval" > "${WS}/e2e_last_eval"

  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_02() {
  reset_assertions
  local id="I-E2E-02"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k
  k=$(cat "${WS}/e2e_key")
  local k_hex
  k_hex=$(cat "${WS}/e2e_key_hex")
  local next_eval
  next_eval=$(cat "${WS}/e2e_next_eval")
  local gen_before
  gen_before=$(cat "${WS}/e2e_gen")
  local score_before
  score_before=$(cat "${WS}/e2e_score")
  local last_eval_before
  last_eval_before=$(cat "${WS}/e2e_last_eval")

  # Wait until next_eval <= closed_day
  wait_day_closed "$next_eval"

  # Run agent once
  local once_out="${evidence_dir}/once.log"
  agent once > "$once_out" 2>&1

  local head_json="${evidence_dir}/head.json"
  aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k" > "$head_json" 2>&1
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_json")
  local ok_class=$([[ "$class" == "COLD" ]] && echo "true" || echo "false")
  record_assertion "storage_class_cold" "COLD" "$class" "$ok_class"

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  echo "$insp" > "${evidence_dir}/inspect.json"

  local gen_after
  gen_after=$(echo "$insp" | jq -r .state.generation)
  local score_after
  score_after=$(echo "$insp" | jq -r .state.score)
  local pending
  pending=$(echo "$insp" | jq -r .state.pending)
  local last_eval_after
  last_eval_after=$(echo "$insp" | jq -r .state.last_eval_day)

  local ok_gen=$([[ "$gen_after" -eq $(( gen_before + 2 )) ]] && echo "true" || echo "false")
  local ok_pending=$([[ "$pending" == "null" ]] && echo "true" || echo "false")

  local k_steps=$(( last_eval_after - last_eval_before ))
  local expected_score
  expected_score=$(python3 -c "print($score_before * (0.5 ** $k_steps))")
  local ok_score=$(float_eq "$score_after" "$expected_score" && echo "true" || echo "false")

  record_assertion "gen_incremented_by_2" "$(( gen_before + 2 ))" "$gen_after" "$ok_gen"
  record_assertion "pending_is_null" "null" "$pending" "$ok_pending"
  record_assertion "score_decayed" "$expected_score" "$score_after" "$ok_score"

  echo "$gen_after" > "${WS}/e2e_gen"
  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_03() {
  reset_assertions
  local id="I-E2E-03"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k
  k=$(cat "${WS}/e2e_key")
  local k_hex
  k_hex=$(cat "${WS}/e2e_key_hex")

  # 4 GET requests
  for _ in {1..4}; do
    aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  done
  wait_flush

  local nowSec
  nowSec=$(date +%s)
  local d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  agent once > "${evidence_dir}/once.log" 2>&1

  local head_json="${evidence_dir}/head.json"
  aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k" > "$head_json" 2>&1
  local class
  class=$(jq -r '.StorageClass // "STANDARD"' "$head_json")
  local ok_class=$([[ "$class" == "STANDARD" ]] && echo "true" || echo "false")
  record_assertion "promoted_to_standard" "STANDARD" "$class" "$ok_class"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_04() {
  reset_assertions
  local id="I-E2E-04"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # Setup object to COLD (PUT, wait close, once transition)
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush
  local nowSec
  nowSec=$(date +%s)
  local d=$(( nowSec / 60 ))
  wait_day_closed "$d"
  agent once >/dev/null 2>&1

  # Wait for transition day
  local insp1
  insp1=$(inspect_json it-unver "$k_hex")
  local next1
  next1=$(echo "$insp1" | jq -r .state.next_eval_day)
  wait_day_closed "$next1"
  agent once >/dev/null 2>&1

  local head1
  head1=$(aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k")
  local class1
  class1=$(echo "$head1" | jq -r '.StorageClass // "STANDARD"')

  local insp2
  insp2=$(inspect_json it-unver "$k_hex")
  local gen_before
  gen_before=$(echo "$insp2" | jq -r .state.generation)

  # Overwrite PUT
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush

  local head2
  head2=$(aws --endpoint-url "$endpoint" s3api head-object --bucket it-unver --key "$k")
  local class2
  class2=$(echo "$head2" | jq -r '.StorageClass // "STANDARD"')
  local ok_class2=$([[ "$class2" == "STANDARD" ]] && echo "true" || echo "false")
  record_assertion "head_standard_after_overwrite" "STANDARD" "$class2" "$ok_class2"

  nowSec=$(date +%s)
  d=$(( nowSec / 60 ))
  wait_day_closed "$d"
  agent once >/dev/null 2>&1

  local insp3
  insp3=$(inspect_json it-unver "$k_hex")
  local gen_after
  gen_after=$(echo "$insp3" | jq -r .state.generation)
  local tot
  tot=$(echo "$insp3" | jq -r .tot)
  local last_cnt
  last_cnt=$(echo "$insp3" | jq -r .state.last_cnt)

  local ok_gen=$([[ "$gen_after" -gt "$gen_before" ]] && echo "true" || echo "false")
  local ok_cnt=$([[ "$last_cnt" -eq "$tot" ]] && echo "true" || echo "false")

  record_assertion "generation_monotonic" ">$gen_before" "$gen_after" "$ok_gen"
  record_assertion "last_cnt_equals_tot" "$tot" "$last_cnt" "$ok_cnt"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_E2E_05() {
  reset_assertions
  local id="I-E2E-05"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. Create object and give it state
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush
  agent eval --tenant "" --bucket-instance "$(bucket_id it-unver)" --key-hex "$k_hex" >/dev/null 2>&1
  local nowSec
  nowSec=$(date +%s)
  local d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  # 2. DELETE object and run eval
  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1
  agent eval --tenant "" --bucket-instance "$(bucket_id it-unver)" --key-hex "$k_hex" > "${evidence_dir}/eval_del.log" 2>&1

  local insp_tomb
  insp_tomb=$(inspect_json it-unver "$k_hex")
  local deleted
  deleted=$(echo "$insp_tomb" | jq -r .state.deleted)
  local tomb_cnt
  tomb_cnt=$(echo "$insp_tomb" | jq -r .state.last_cnt)
  local tomb_tot
  tomb_tot=$(echo "$insp_tomb" | jq -r .tot)

  local ok_del=$([[ "$deleted" == "true" ]] && echo "true" || echo "false")
  local ok_cnt=$([[ "$tomb_cnt" -eq "$tomb_tot" ]] && echo "true" || echo "false")
  record_assertion "tombstone_deleted_true" "true" "$deleted" "$ok_del"
  record_assertion "tombstone_last_cnt_tot" "$tomb_tot" "$tomb_cnt" "$ok_cnt"

  # 3. PUT again + 1 GET
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  wait_flush

  local nowSec
  nowSec=$(date +%s)
  local d=$(( nowSec / 60 ))
  wait_day_closed "$d"

  local once_out
  once_out=$(agent once)
  echo "$once_out" > "${evidence_dir}/once_revived.log"

  local insp_rev
  insp_rev=$(inspect_json it-unver "$k_hex")
  local rev_deleted
  rev_deleted=$(echo "$insp_rev" | jq -r .state.deleted)
  local rev_score
  rev_score=$(echo "$insp_rev" | jq -r .state.score)

  local ok_rev_del=$([[ "$rev_deleted" == "false" ]] && echo "true" || echo "false")
  local ok_rev_score=$(float_eq "$rev_score" "1.0" && echo "true" || echo "false")

  record_assertion "revived_deleted_false" "false" "$rev_deleted" "$ok_rev_del"
  record_assertion "revived_score_one" "1.0" "$rev_score" "$ok_rev_score"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}
