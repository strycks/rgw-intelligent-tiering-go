#!/usr/bin/env bash
# Purpose: Mode subcommand and namespace isolation integration test cases.
# Spec reference: PLAN_v1.md §21.6 (I-MODE-01, I-MODE-02).
# Key Invariant: Mode change switches effective namespace; old namespace remains completely immutable.
# Boundary: Communicates with state/cnt/schedule pools and controls ingress process.

set -euo pipefail

I_MODE_01() {
  reset_assertions
  local id="I-MODE-01"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  # 1. mode get
  local mode_json
  mode_json=$(agent mode get)
  echo "$mode_json" > "${evidence_dir}/mode_get.json"

  local ds
  ds=$(echo "$mode_json" | jq -r .day_seconds)
  local ns
  ns=$(echo "$mode_json" | jq -r .namespace)

  if [[ "$ds" -eq 60 && "$ns" == "tiering-v1-d60" ]]; then
    record_assertion "mode_get_values" "60,tiering-v1-d60" "${ds},${ns}" "true"
  else
    record_assertion "mode_get_values" "60,tiering-v1-d60" "${ds},${ns}" "false"
  fi

  # 2. Check namespace tiering-v1 is empty in state_pool, counter_pool, schedule_pool
  local pools=("tiering-state" "tiering-cnt" "tiering-schedule")
  local all_empty=true
  for p in "${pools[@]}"; do
    local cnt_oids
    cnt_oids=$("$rados_bin" -c "$conf" -p "$p" -N "tiering-v1" ls 2>/dev/null | wc -l)
    if [[ "$cnt_oids" -ne 0 ]]; then
      all_empty=false
    fi
  done

  if [[ "$all_empty" == "true" ]]; then
    record_assertion "base_namespace_empty" "0" "0" "true"
  else
    record_assertion "base_namespace_empty" "0" ">0" "false"
  fi

  write_result "$id" "$CURRENT_STATUS"
}

I_MODE_02() {
  reset_assertions
  local id="I-MODE-02"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  # 1. Snapshot d60 namespace in tiering-cnt
  local snap_before="${evidence_dir}/d60_snap_before.txt"
  "$rados_bin" -c "$conf" -p tiering-cnt -N "tiering-v1-d60" ls 2>/dev/null | sort > "$snap_before" || true

  # 2. mode set 86400
  agent mode set --day-seconds 86400 > "${evidence_dir}/mode_set_86400.json"

  # Restart ingress to pick up 86400
  pkill -f "rgw-tiering-ingress" || true
  sleep 1
  "$WS/bin/rgw-tiering-ingress" --config "$WS/ingress.json" > "${evidence_dir}/ingress_86400.log" 2>&1 &
  sleep 2

  local k="case-${id}-${RANDOM}"
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue >/dev/null 2>&1
  aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${evidence_dir}/get.tmp" >/dev/null 2>&1
  wait_flush

  # Check cnt in tiering-v1-d86400
  local oids_d86400
  oids_d86400=$("$rados_bin" -c "$conf" -p tiering-cnt -N "tiering-v1-d86400" ls 2>/dev/null | wc -l)

  # Check d60 snapshot
  local snap_after="${evidence_dir}/d60_snap_after.txt"
  "$rados_bin" -c "$conf" -p tiering-cnt -N "tiering-v1-d60" ls 2>/dev/null | sort > "$snap_after" || true

  local snap_diff
  snap_diff=$(diff "$snap_before" "$snap_after" | wc -l)

  if [[ "$oids_d86400" -gt 0 && "$snap_diff" -eq 0 ]]; then
    record_assertion "namespace_isolation_on_mode_switch" "isolated" "isolated" "true"
  else
    record_assertion "namespace_isolation_on_mode_switch" "isolated" "corrupted" "false"
  fi

  # Restore mode to 60 and restart ingress
  agent mode set --day-seconds 60 >/dev/null 2>&1
  pkill -f "rgw-tiering-ingress" || true
  sleep 1
  "$WS/bin/rgw-tiering-ingress" --config "$WS/ingress.json" >/dev/null 2>&1 &
  sleep 2

  aws --endpoint-url "$endpoint" s3api delete-object --bucket it-unver --key "$k" >/dev/null 2>&1 || true
  write_result "$id" "$CURRENT_STATUS"
}
