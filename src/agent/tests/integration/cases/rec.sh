#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Reconciler integration test cases (repairing missing schedule hints).
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.4 (I-REC-01).
# Key Invariant: Reconciler discovers un-indexed counter deltas and restores schedule hints without modifying counters.
# Boundary: Exercises reconcile subcommand against live counter and schedule pools.

set -euo pipefail

I_REC_01() {
  local id="I-REC-01"
  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # 1. PUT + GET object
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  local nowSec today
  nowSec=$(date +%s)
  today=$(( nowSec / 60 ))

  local b_id
  bucket_id b_id it-unver

  local id_info
  identity id_info "tiering-v1-d60" "it-unver" "$k_hex"
  local shard shard_ver
  shard=$(jq -r .shard <<<"$id_info")
  shard_ver=$(jq -r .shard_version <<<"$id_info")

  local sched_oid="${today}..${b_id}.${shard_ver}.${shard}"

  # 2. rados rmomapkey hint ingress (key via file)
  local tmp_key="${CURRENT_CASE_DIR}/k.bin"
  python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.argv[1]))' "$k_hex" > "$tmp_key"

  run_cmd "rmomapkey" -- "$rados_bin" -c "$conf" -p tiering-schedule -N "tiering-v1-d60" rmomapkey "$sched_oid" --omap-key-file "$tmp_key"
  rm -f "$tmp_key"

  local has_before=false
  local sh_before
  schedule_has sh_before "tiering-v1-d60" "$today" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_before")" == "true" ]]; then
    has_before=true
  fi
  local ok_has_before=$([[ "$has_before" == "false" ]] && echo "true" || echo "false")
  record_assertion "hint_removed_manually" "false" "$has_before" "$ok_has_before"

  # 3. Run reconciler
  agent_json "reconcile" -- reconcile
  local rec_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-reconcile.out"

  # Assert reconcile_hint line with key_hex and inserted=true
  local hint_line
  hint_line=$(jobs_where "$rec_file" '.event == "reconcile_hint" and .key_hex == "'"$k_hex"'"')
  local inserted
  inserted=$(echo "$hint_line" | jq -r .inserted)
  local ok_inserted=$([[ "$inserted" == "true" ]] && echo "true" || echo "false")
  record_assertion "reconcile_hint_inserted_true" "true" "$inserted" "$ok_inserted"

  # Check hint present in today OID
  local has_after=false
  local sh_after
  schedule_has sh_after "tiering-v1-d60" "$today" "it-unver" "$k_hex"
  if [[ "$(jq -r .key_present <<<"$sh_after")" == "true" ]]; then
    has_after=true
  fi
  record_assertion "hint_present_in_today_oid" "true" "$has_after" "$has_after"

  # 4. Close day and run once
  wait_day_closed "$today"
  agent_json "once" -- once

  # 5. Inspect last_cnt = tot
  agent_json "inspect" -- inspect --tenant "" --bucket-instance "$b_id" --key-hex "$k_hex"
  local insp_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-inspect.out"
  local tot last_cnt
  tot=$(jq -r .tot "$insp_file")
  last_cnt=$(jq -r .state.last_cnt "$insp_file")

  local ok_cnt=$([[ "$tot" -eq "$last_cnt" ]] && echo "true" || echo "false")
  record_assertion "last_cnt_equals_tot" "$tot" "$last_cnt" "$ok_cnt"

  write_result "$id" "$CURRENT_STATUS"
}
