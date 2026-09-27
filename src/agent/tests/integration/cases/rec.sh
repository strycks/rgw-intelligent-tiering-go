#!/usr/bin/env bash
# Purpose: Reconciler integration test cases (repairing missing schedule hints).
# Spec reference: PLAN_v1.md §21.6 (I-REC-01).
# Key Invariant: Reconciler discovers un-indexed counter deltas and restores schedule hints without modifying counters.
# Boundary: Exercises reconcile subcommand against live counter and schedule pools.

set -euo pipefail

I_REC_01() {
  reset_assertions
  local id="I-REC-01"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")
  local b_id
  b_id=$(bucket_id it-unver)

  # 1. PUT + GET object
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  wait_flush

  local nowSec
  nowSec=$(date +%s)
  local today=$(( nowSec / 60 ))
  local tmp_key
  tmp_key=$(mktemp "${WS}/tmp_rec_key.XXXXXX")
  python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.argv[1]))' "$k_hex" > "$tmp_key"

  for o in $("$rados_bin" -c "$conf" -p tiering-schedule -N "tiering-v1-d60" ls 2>/dev/null | grep -E "^${today}\.\..*${b_id}\."); do
    "$rados_bin" -c "$conf" -p tiering-schedule -N "tiering-v1-d60" rmomapkey "$o" --omap-key-file "$tmp_key" >/dev/null 2>&1 || true
  done
  rm -f "$tmp_key"

  local has_before=false
  if schedule_has "$today" it-unver "$k_hex"; then
    has_before=true
  fi
  record_assertion "hint_removed_manually" "false" "$has_before" $([[ "$has_before" == "false" ]] && echo "true" || echo "false")

  # 3. Run reconciler
  agent reconcile > "${evidence_dir}/reconcile.log" 2>&1

  # 4. Check hint restored in today OID
  local has_after=false
  if schedule_has "$today" it-unver "$k_hex"; then
    has_after=true
  fi
  record_assertion "hint_restored_by_reconciler" "true" "$has_after" "$has_after"

  # 5. Close day and run once
  wait_day_closed "$today"
  agent once > "${evidence_dir}/once.log" 2>&1

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  local tot
  tot=$(echo "$insp" | jq -r .tot)
  local last_cnt
  last_cnt=$(echo "$insp" | jq -r .state.last_cnt)
  local ok_cnt=$([[ "$tot" -eq "$last_cnt" ]] && echo "true" || echo "false")
  record_assertion "state_caught_up" "$tot" "$last_cnt" "$ok_cnt"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}
