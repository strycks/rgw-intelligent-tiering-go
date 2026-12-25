#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Mode subcommand and namespace isolation integration test cases.
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.4 (I-MODE-01, I-MODE-02).
# Key Invariant: Mode change switches effective namespace; old namespace remains completely immutable.
# Boundary: Communicates with state/cnt/schedule pools and controls ingress process.

set -euo pipefail

I_MODE_01() {
  local id="I-MODE-01"

  # 1. mode get
  agent_json "mode_get" -- mode get
  local out_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-mode_get.out"

  local ds ns
  ds=$(jq -r .day_seconds "$out_file")
  ns=$(jq -r .namespace "$out_file")

  local ok_ds=$([[ "$ds" -eq 60 ]] && echo "true" || echo "false")
  local ok_ns=$([[ "$ns" == "tiering-v1-d60" ]] && echo "true" || echo "false")
  record_assertion "day_seconds_is_60" "60" "$ds" "$ok_ds"
  record_assertion "namespace_is_tiering_v1_d60" "tiering-v1-d60" "$ns" "$ok_ns"

  # 2. Check namespace tiering-v1 is empty in state, cnt, schedule pools
  local pools=("tiering-state" "tiering-cnt" "tiering-schedule")
  local all_empty=true
  for p in "${pools[@]}"; do
    run_cmd "ls_pool_${p}" -- "$IT_OMAP_BIN" ls --pool "$p" --ns "tiering-v1" --conf "$conf"
    local ls_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-ls_pool_${p}.out"
    local cnt_oids
    cnt_oids=$(jq '.oids | length' "$ls_file")
    if [[ "$cnt_oids" -ne 0 ]]; then
      all_empty=false
    fi
  done

  record_assertion "base_namespace_empty_all_three_pools" "true" "$all_empty" "$all_empty"

  # 3. Check namespace tiering-v1 is empty in control pool
  run_cmd "ls_pool_tiering_control" -- "$IT_OMAP_BIN" ls --pool "tiering-control" --ns "tiering-v1" --conf "$conf"
  local ls_ctrl_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-ls_pool_tiering_control.out"
  local cnt_ctrl_oids
  cnt_ctrl_oids=$(jq '.oids | length' "$ls_ctrl_file")
  local ctrl_empty="false"
  [[ "$cnt_ctrl_oids" -eq 0 ]] && ctrl_empty="true"
  record_assertion "base_namespace_empty_control_pool" "true" "$ctrl_empty" "$ctrl_empty"

  write_result "$id" "$CURRENT_STATUS"
}

I_MODE_02() {
  local id="I-MODE-02"

  local k="case-${id}-${RANDOM}"
  local k_hex
  k_hex=$(key_hex "$k")

  # Put object first under mode 60
  run_cmd "put_obj" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
  register_cleanup purge_obj -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"
  wait_flush

  # 1. Snapshot A: dump all 4 pools on tiering-v1-d60
  local snapA="${CURRENT_CASE_DIR}/snapA.txt"
  : > "$snapA"
  for p in "tiering-state" "tiering-control" "tiering-cnt" "tiering-schedule"; do
    run_cmd "dump_d60_snapA_${p}" -- "$IT_OMAP_BIN" dump --pool "$p" --ns "tiering-v1-d60" --conf "$conf"
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-dump_d60_snapA_${p}.out" >> "$snapA"
  done

  # 2. Check cnt_total on d86400 before
  local res_before cnt_before ctrl_before
  cnt_total res_before "tiering-v1-d86400" "it-unver" "$k_hex" --allow-absent-control
  cnt_before=$(jq -r .total <<<"$res_before")
  ctrl_before=$(jq -r .control <<<"$res_before")
  record_assertion "baseline_control_state" "absent|present" "$ctrl_before" "true"

  local base_raw="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-cnt_total.raw"
  local raw_ok
  capture raw_ok "baseline_raw_check" -- python3 -c '
import glob, json, os, sys
raw_dir, state = sys.argv[1], sys.argv[2]
outs = sorted(glob.glob(os.path.join(raw_dir, "*-it-omap-get.out")))
if state != "absent":
    print("true"); sys.exit(0)
docs = [json.load(open(p)) for p in outs]
ok = len(docs) == 6 and all(d.get("object_exists") is False and d.get("key_present") is False for d in docs)
print("true" if ok else "false")
' "$base_raw" "$ctrl_before"
  record_assertion "baseline_raw_reads_consistent" "true" "$raw_ok" "$([[ "$raw_ok" == "true" ]] && echo true || echo false)"

  # 3. mode set 86400
  agent_json "mode_set_86400" -- mode set --day-seconds 86400
  register_cleanup restore_mode -- restore_mode_60

  # 4. Restart ingress
  restart_ingress "86400" 86400

  # 5. GET only under mode 86400
  run_cmd "get_obj" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get.tmp"
  wait_flush

  # 6. Check cnt_total on d86400 after
  local res_after cnt_after
  cnt_total res_after "tiering-v1-d86400" "it-unver" "$k_hex"
  cnt_after=$(jq -r .total <<<"$res_after")

  local delta=$(( cnt_after - cnt_before ))

  # 7. Snapshot B: dump all 4 pools on tiering-v1-d60
  local snapB="${CURRENT_CASE_DIR}/snapB.txt"
  : > "$snapB"
  for p in "tiering-state" "tiering-control" "tiering-cnt" "tiering-schedule"; do
    run_cmd "dump_d60_snapB_${p}" -- "$IT_OMAP_BIN" dump --pool "$p" --ns "tiering-v1-d60" --conf "$conf"
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-dump_d60_snapB_${p}.out" >> "$snapB"
  done

  # 8. Restore mode to 60 and restart ingress
  agent_json "mode_set_60" -- mode set --day-seconds 60
  restart_ingress "60_restored" 60
  unregister_cleanup restore_mode

  # Assertions
  local ok_snap="false"
  if cmp -s "$snapA" "$snapB"; then
    ok_snap="true"
  fi
  record_assertion "snapshot_A_equals_B" "true" "$ok_snap" "$ok_snap"

  local ok_delta=$([[ "$delta" -eq 1 ]] && echo "true" || echo "false")
  record_assertion "cnt_total_d86400_incremented_by_1" "1" "$delta" "$ok_delta"

  write_result "$id" "$CURRENT_STATUS"
}
