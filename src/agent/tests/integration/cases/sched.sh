#!/usr/bin/env bash
# Purpose: Scheduler integration test cases (open day gating, multi-day catchup, daemon lifecycle).
# Spec reference: PLAN_v1.md §21.6 (I-SCH-01..04).
# Key Invariant: Enqueues strictly ascending days; open days never scanned or deleted without flag; clean SIGTERM shutdown.
# Boundary: Exercises scheduler scanning against live RADOS schedule pool.

set -euo pipefail

I_SCH_01() {
  reset_assertions
  local id="I-SCH-01"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  wait_fresh_day

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  wait_flush

  local nowSec
  nowSec=$(date +%s)
  local today=$(( nowSec / 60 ))

  # Run agent once (without --include-open-day)
  agent once > "${evidence_dir}/once.log" 2>&1

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  local st
  st=$(echo "$insp" | jq -r .state)
  local ok_state=$([[ "$st" == "null" ]] && echo "true" || echo "false")
  record_assertion "state_is_null" "null" "$st" "$ok_state"

  local has_entry=false
  if schedule_has "$today" it-unver "$k_hex"; then
    has_entry=true
  fi
  record_assertion "entry_today_remains" "true" "$has_entry" "$has_entry"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}

I_SCH_02() {
  reset_assertions
  local id="I-SCH-02"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # Access across 3 days
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  wait_flush
  local now1
  now1=$(date +%s)
  local d1=$(( now1 / 60 ))
  wait_day_closed "$d1"

  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get1.tmp" >/dev/null 2>&1
  wait_flush
  local now2
  now2=$(date +%s)
  local d2=$(( now2 / 60 ))
  wait_day_closed "$d2"

  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get2.tmp" >/dev/null 2>&1
  wait_flush
  local now3
  now3=$(date +%s)
  local d3=$(( now3 / 60 ))
  wait_day_closed "$d3"

  local once_out="${evidence_dir}/once.log"
  agent once > "$once_out" 2>&1

  # Check logs: 1 recalc + 2 k0 in ascending day order
  local days
  days=$(grep -F "$k_hex" "$once_out" | grep '"day":' | jq -r .day || true)
  local sorted_days
  sorted_days=$(echo "$days" | sort -n)

  local ok_order=$([[ "$days" == "$sorted_days" && -n "$days" ]] && echo "true" || echo "false")
  record_assertion "ascending_day_order" "true" "$ok_order" "$ok_order"

  # Entries for d1, d2, d3 removed
  local remaining=0
  for d in "$d1" "$d2" "$d3"; do
    if schedule_has "$d" it-unver "$k_hex"; then
      remaining=$(( remaining + 1 ))
    fi
  done
  local ok_rem=$([[ "$remaining" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "all_three_day_entries_removed" "0" "$remaining" "$ok_rem"

  local insp
  insp=$(inspect_json it-unver "$k_hex")
  local tot
  tot=$(echo "$insp" | jq -r .tot)
  local last_cnt
  last_cnt=$(echo "$insp" | jq -r .state.last_cnt)
  local ok_cnt=$([[ "$tot" -eq "$last_cnt" ]] && echo "true" || echo "false")
  record_assertion "last_cnt_equals_tot" "$tot" "$last_cnt" "$ok_cnt"

  echo "$k" > "${WS}/last_sch_key"
  write_result "$id" "$CURRENT_STATUS"
}

I_SCH_03() {
  reset_assertions
  local id="I-SCH-03"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local b_id
  b_id=$(bucket_id it-unver)

  local nowSec
  nowSec=$(date +%s)
  local closed_day=$(( (nowSec - 10) / 60 - 1 ))

  # Check that no schedule OID for bucket it-unver has D <= closed_day
  local oids
  oids=$("$rados_bin" -c "$conf" -p tiering-schedule -N "tiering-v1-d60" ls 2>/dev/null || true)

  local stale_count=0
  while read -r oid; do
    if [[ -z "$oid" ]]; then
      continue
    fi
    if [[ "$oid" =~ ^([0-9]+)\.\.(.+)\.0\.0$ ]]; then
      local d="${BASH_REMATCH[1]}"
      local b="${BASH_REMATCH[2]}"
      if [[ "$b" == "$b_id" && "$d" -le "$closed_day" ]]; then
        stale_count=$(( stale_count + 1 ))
      fi
    fi
  done <<< "$oids"

  local ok_stale=$([[ "$stale_count" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "no_stale_schedule_oids" "0" "$stale_count" "$ok_stale"

  local k
  k=$(cat "${WS}/last_sch_key" 2>/dev/null || echo "")
  if [[ -n "$k" ]]; then
    aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  fi

  write_result "$id" "$CURRENT_STATUS"
}

I_SCH_04() {
  reset_assertions
  local id="I-SCH-04"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local k1="case-${id}-1-${RANDOM}"
  local k2="case-${id}-2-${RANDOM}"
  local k3="case-${id}-3-${RANDOM}"

  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k1" --body /etc/issue >/dev/null 2>&1
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k2" --body /etc/issue >/dev/null 2>&1
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k3" --body /etc/issue >/dev/null 2>&1

  local daemon_out="${evidence_dir}/agent_run.log"
  "$WS/bin/rgw-tiering-agent" run --config "$WS/agent.json" > "$daemon_out" 2>&1 &
  local agent_pid=$!

  # Loop 180s, GET every 30s
  for _ in {1..6}; do
    sleep 30
    aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k1" "${evidence_dir}/g1.tmp" >/dev/null 2>&1 || true
    aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k2" "${evidence_dir}/g2.tmp" >/dev/null 2>&1 || true
    aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k3" "${evidence_dir}/g3.tmp" >/dev/null 2>&1 || true
  done

  # Graceful SIGTERM
  kill -TERM "$agent_pid" 2>/dev/null || true
  local code=0
  wait "$agent_pid" || code=$?

  local ok_code=$([[ "$code" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "agent_exit_zero" "0" "$code" "$ok_code"

  local has_startup=false
  local has_metrics=false
  local has_shutdown=false
  if grep -q '"event":"startup"' "$daemon_out"; then has_startup=true; fi
  if grep -q '"event":"metrics"' "$daemon_out"; then has_metrics=true; fi
  if grep -q '"event":"shutdown"' "$daemon_out"; then has_shutdown=true; fi

  record_assertion "daemon_has_startup" "true" "$has_startup" "$has_startup"
  record_assertion "daemon_has_metrics" "true" "$has_metrics" "$has_metrics"
  record_assertion "daemon_has_shutdown" "true" "$has_shutdown" "$has_shutdown"

  # Check no unexpected drops
  local bad_drops
  bad_drops=$(grep '"result":"dropped"' "$daemon_out" | grep -v 'discover_' | wc -l)
  local ok_drops=$([[ "$bad_drops" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "no_unexpected_drops" "0" "$bad_drops" "$ok_drops"

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k1" >/dev/null 2>&1 || true
  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k2" >/dev/null 2>&1 || true
  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k3" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}
