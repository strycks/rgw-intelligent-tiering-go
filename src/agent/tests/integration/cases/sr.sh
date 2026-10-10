#!/usr/bin/env bash
# Purpose: Integration test cases for scheduler due OID cache and reconcile page merge (I-SR-01, I-SR-02).
# Spec reference: docs/PLANS/sched-recon/PLAN_v1.md §9.1.
# Key Invariant: Scheduler caches due OIDs between listings (SRI1); Reconciler multi-way merges counter/state pages (SRI3).
# Boundary: Exercises scheduler run mode caching and reconciler multi-page streaming against live Ceph cluster.

set -euo pipefail

I_SR_01() {
  init_case "I-SR-01"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local ds close_grace_ms shutdown_grace_ms
  ds=$(jq -r '.day_seconds // 60' "${WS}/agent.json")
  close_grace_ms=$(jq -r '.close_grace_ms // 10000' "${WS}/agent.json")
  shutdown_grace_ms=$(jq -r '.shutdown_grace_ms // 10000' "${WS}/agent.json")
  local grace_s=$(( close_grace_ms / 1000 ))

  local D
  D=$(current_day "$ds")

  local B
  bucket_id B it-unver

  local A="case-I-SR-01-a-${RANDOM}"
  local A_hex
  A_hex=$(key_hex "$A")

  # 1. PUT + GET object A into it-unver; wait_flush
  run_cmd put_a -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$A" --body /etc/issue
  register_cleanup purge_a -- python3 "$ITLIB_PY" s3_purge_key it-unver "$A"
  run_cmd get_a -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$A" "${CURRENT_CASE_DIR}/get_a.tmp"
  wait_flush

  # 2. Secondary config: copy of agent.json with scheduler_tick_ms = 2000, metrics_interval_ms = 2000
  local cfg_sr01="${CURRENT_CASE_DIR}/agent_sr01.json"
  jq '.scheduler_tick_ms = 2000 | .metrics_interval_ms = 2000' "${WS}/agent.json" > "$cfg_sr01"

  local t_start_ms
  t_start_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local agent_pid
  start_bg agent_run agent_pid -- "${WS}/bin/rgw-tiering-agent" run --config "$cfg_sr01"
  local run_stdout="${CURRENT_CASE_DIR}/agent_run.out"

  # (1) Poll <= 150 s until stdout has a job log for A with day = D
  local log1=""
  local deadline1=$(( $(date +%s) + 150 ))
  while [[ $(date +%s) -lt $deadline1 ]]; do
    if [[ -f "$run_stdout" ]]; then
      log1=$(python3 -c '
import sys, json
target_k = sys.argv[1]
target_d = int(sys.argv[2])
found = None
with open(sys.argv[3]) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            doc = json.loads(line)
            if doc.get("event") == "job" and doc.get("key") == target_k and doc.get("day") == target_d:
                found = doc
                break
        except: pass
if found:
    print(json.dumps(found))
' "$A" "$D" "$run_stdout")
      if [[ -n "$log1" ]]; then
        break
      fi
    fi
    sleep 1
  done

  local res1=""
  if [[ -n "$log1" ]]; then
    res1=$(jq -r '.result // ""' <<< "$log1")
  fi
  local ok_res1=$([[ "$res1" == "committed" ]] && echo "true" || echo "false")
  record_assertion "a_first_job_committed" "committed" "$res1" "$ok_res1"

  # (2) Poll <= 60 s (every 2 s) until the day D schedule OID of A's shard is gone from the pool
  local ident
  ident=$(python3 "$ITLIB_PY" identity "$NS" "$B" "$A_hex")
  local shard shard_ver
  shard=$(jq -r '.shard' <<< "$ident")
  shard_ver=$(jq -r '.shard_version' <<< "$ident")
  local sched_oid="${D}..${B}.${shard_ver}.${shard}"

  local oid_removed=false
  local deadline_oid=$(( $(date +%s) + 60 ))
  while [[ $(date +%s) -lt $deadline_oid ]]; do
    set +e
    local stat_err
    stat_err=$("$rados_bin" -c "$conf" -p tiering-schedule -N "$NS" stat "$sched_oid" 2>&1)
    local stat_rc=$?
    set -e
    if [[ $stat_rc -ne 0 && "$stat_err" == *"No such file or directory"* ]]; then
      oid_removed=true
      break
    fi
    sleep 2
  done
  local ok_oid_rem=$([[ "$oid_removed" == "true" ]] && echo "true" || echo "false")
  record_assertion "oid_removed_before_insert" "true" "$oid_removed" "$ok_oid_rem"

  # (3) Write t_ins_ms; rados setomapval key A into the day D schedule OID (value 1; cleanup rados_rmomapkey_absent_ok)
  local t_ins_ms
  t_ins_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')
  run_cmd set_late_sched -- "$rados_bin" -c "$conf" -p tiering-schedule -N "$NS" setomapval "$sched_oid" "$A" "1"
  register_cleanup rm_late_sched -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-schedule "$NS" "$sched_oid" "$A"

  # boundary(n) = (n * ds + close_grace_ms/1000) * 1000
  local b_d2=$(( ((D + 2) * ds + grace_s) * 1000 ))
  local ok_ins_before=$([[ $t_ins_ms -lt $b_d2 ]] && echo "true" || echo "false")
  record_assertion "insert_before_relist" "<${b_d2}" "$t_ins_ms" "$ok_ins_before"

  # (4) Poll <= 180 s until there is a second job log for A with day = D
  local log2=""
  local deadline2=$(( $(date +%s) + 180 ))
  while [[ $(date +%s) -lt $deadline2 ]]; do
    if [[ -f "$run_stdout" ]]; then
      log2=$(python3 -c '
import sys, json
target_k = sys.argv[1]
target_d = int(sys.argv[2])
matches = []
with open(sys.argv[3]) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            doc = json.loads(line)
            if doc.get("event") == "job" and doc.get("key") == target_k and doc.get("day") == target_d:
                matches.append(doc)
        except: pass
if len(matches) >= 2:
    print(json.dumps(matches[1]))
' "$A" "$D" "$run_stdout")
      if [[ -n "$log2" ]]; then
        break
      fi
    fi
    sleep 2
  done

  local ts2_ms=0
  local res2=""
  if [[ -n "$log2" ]]; then
    res2=$(jq -r '.result // ""' <<< "$log2")
    ts2_ms=$(python3 -c '
import sys, json
from datetime import datetime

raw = sys.argv[1]
doc = json.loads(raw)
s = doc["ts"].replace("Z", "+00:00")
if "." in s:
    main_part, rest = s.split(".", 1)
    idx = max(rest.find("+"), rest.find("-"))
    if idx != -1:
        frac = rest[:idx][:6]
        tz = rest[idx:]
    else:
        frac = rest[:6]
        tz = ""
    s = f"{main_part}.{frac.ljust(6, \"0\")}{tz}"
dt = datetime.fromisoformat(s)
print(int(dt.timestamp() * 1000))
' "$log2")
  fi

  local ok_after_relist=$([[ $ts2_ms -ge $b_d2 ]] && echo "true" || echo "false")
  record_assertion "late_job_after_relist" ">=${b_d2}" "$ts2_ms" "$ok_after_relist"

  local ok_res2=$([[ "$res2" == "committed" ]] && echo "true" || echo "false")
  record_assertion "late_job_committed" "committed" "$res2" "$ok_res2"

  # (5) kill -TERM, wait_bg within shutdown_grace_ms/1000 + 30 s; write t_end_ms
  run_cmd sigterm -- kill -TERM "$agent_pid"
  local wait_timeout=$(( shutdown_grace_ms / 1000 + 30 ))
  local run_rc=0
  wait_bg agent_run "$agent_pid" run_rc "$wait_timeout"
  local t_end_ms
  t_end_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local ok_exit=$([[ "$run_rc" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "agent_exit_zero" "0" "$run_rc" "$ok_exit"

  # Assertion: listings_bounded and passes_exceed_listings from the last metrics line
  local last_metrics
  last_metrics=$(python3 -c '
import sys, json
last_m = None
with open(sys.argv[1]) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            doc = json.loads(line)
            if doc.get("event") == "metrics":
                last_m = doc
        except: pass
if last_m:
    print(json.dumps(last_m))
' "$run_stdout")

  local listings=0 passes=0
  if [[ -n "$last_metrics" ]]; then
    listings=$(jq -r '.schedule_oid_listings // 0' <<< "$last_metrics")
    passes=$(jq -r '.passes // 0' <<< "$last_metrics")
  fi

  local ok_listings
  ok_listings=$(python3 -c '
import sys, math
t_start = int(sys.argv[1])
t_end = int(sys.argv[2])
grace_s = float(sys.argv[3])
ds = float(sys.argv[4])
listings = int(sys.argv[5])

def closed_day(t_ms):
    return math.floor((t_ms / 1000.0 - grace_s) / ds) - 1

c_start = closed_day(t_start)
c_end = closed_day(t_end)
max_l = c_end - c_start + 2

if 1 <= listings <= max_l:
    print("true")
else:
    print("false")
' "$t_start_ms" "$t_end_ms" "$grace_s" "$ds" "$listings")
  record_assertion "listings_bounded" "1..max" "$listings" "$ok_listings"

  local ok_passes=$([[ $passes -gt $listings ]] && echo "true" || echo "false")
  record_assertion "passes_exceed_listings" ">${listings}" "$passes" "$ok_passes"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_SR_02() {
  init_case "I-SR-02"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local ds
  ds=$(jq -r '.day_seconds // 60' "${WS}/agent.json")

  local B_INST
  bucket_id B_INST it-unver

  local A="case-I-SR-02-a-${RANDOM}"
  local B="case-I-SR-02-b-${RANDOM}"
  local A_hex B_hex
  A_hex=$(key_hex "$A")
  B_hex=$(key_hex "$B")

  # 1. PUT + GET objects A and B into it-unver; wait_flush
  run_cmd put_a -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$A" --body /etc/issue
  register_cleanup purge_a -- python3 "$ITLIB_PY" s3_purge_key it-unver "$A"
  run_cmd get_a -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$A" "${CURRENT_CASE_DIR}/get_a.tmp"

  run_cmd put_b -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$B" --body /etc/issue
  register_cleanup purge_b -- python3 "$ITLIB_PY" s3_purge_key it-unver "$B"
  run_cmd get_b -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$B" "${CURRENT_CASE_DIR}/get_b.tmp"
  wait_flush

  local D
  D=$(current_day "$ds")
  wait_day_closed "$D"
  agent_json once_d -- once

  # 2. Write ingress 2 counter of key A = 5 and ingress 3 counter of key C = 3
  local C="case-I-SR-02-c-${RANDOM}"
  local C_hex
  C_hex=$(key_hex "$C")

  local ident_a ident_c
  ident_a=$(python3 "$ITLIB_PY" identity "$NS" "$B_INST" "$A_hex")
  ident_c=$(python3 "$ITLIB_PY" identity "$NS" "$B_INST" "$C_hex")

  local shard_a shard_ver_a shard_c shard_ver_c
  shard_a=$(jq -r '.shard' <<< "$ident_a")
  shard_ver_a=$(jq -r '.shard_version' <<< "$ident_a")
  shard_c=$(jq -r '.shard' <<< "$ident_c")
  shard_ver_c=$(jq -r '.shard_version' <<< "$ident_c")

  local cnt_oid_a=".${B_INST}.${shard_ver_a}.2.${shard_a}"
  local cnt_oid_c=".${B_INST}.${shard_ver_c}.3.${shard_c}"

  run_cmd set_cnt_a -- "$rados_bin" -c "$conf" -p tiering-cnt -N "$NS" setomapval "$cnt_oid_a" "$A" "5"
  register_cleanup rm_cnt_a -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-cnt "$NS" "$cnt_oid_a" "$A"

  run_cmd set_cnt_c -- "$rados_bin" -c "$conf" -p tiering-cnt -N "$NS" setomapval "$cnt_oid_c" "$C" "3"
  register_cleanup rm_cnt_c -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-cnt "$NS" "$cnt_oid_c" "$C"

  # 3. Secondary config: ingress_ids_file = real ID + 2 + 3, schedule_page_size = 1
  local real_ids_file
  real_ids_file=$(jq -r '.ingress_ids_file' "${WS}/agent.json")
  local extra_ids_file="${CURRENT_CASE_DIR}/ingress_ids.txt"
  printf "%s\n2\n3\n" "$(cat "$real_ids_file")" | sort -u > "$extra_ids_file"

  local cfg_sr02="${CURRENT_CASE_DIR}/agent_sr02.json"
  jq --arg f "$extra_ids_file" '.ingress_ids_file = $f | .schedule_page_size = 1' "${WS}/agent.json" > "$cfg_sr02"

  local today
  today=$(current_day "$ds")
  local sched_oid_a="${today}..${B_INST}.${shard_ver_a}.${shard_a}"
  local sched_oid_c="${today}..${B_INST}.${shard_ver_c}.${shard_c}"
  register_cleanup rm_sched_a -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-schedule "$NS" "$sched_oid_a" "$A"
  register_cleanup rm_sched_c -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-schedule "$NS" "$sched_oid_c" "$C"

  # 4. reconcile with the secondary config
  agent_json recon -- reconcile --config "$cfg_sr02"
  local rec_rc=$?
  local rec_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-recon.out"

  local ok_rec_rc=$([[ "$rec_rc" -eq 0 ]] && echo "true" || echo "false")
  record_assertion "reconcile_rc" "0" "$rec_rc" "$ok_rec_rc"

  # hint_a_inserted
  local hint_a
  hint_a=$(jobs_where "$rec_file" '.event == "reconcile_hint" and .key_hex == "'"$A_hex"'"')
  local ins_a
  ins_a=$(jq -r '.inserted // ""' <<< "$hint_a")
  local ok_ins_a=$([[ "$ins_a" == "true" ]] && echo "true" || echo "false")
  record_assertion "hint_a_inserted" "true" "$ins_a" "$ok_ins_a"

  # hint_c_inserted
  local hint_c
  hint_c=$(jobs_where "$rec_file" '.event == "reconcile_hint" and .key_hex == "'"$C_hex"'"')
  local ins_c
  ins_c=$(jq -r '.inserted // ""' <<< "$hint_c")
  local ok_ins_c=$([[ "$ins_c" == "true" ]] && echo "true" || echo "false")
  record_assertion "hint_c_inserted" "true" "$ins_c" "$ok_ins_c"

  # no_hint_b
  local hint_b
  hint_b=$(jobs_where "$rec_file" '.event == "reconcile_hint" and .key_hex == "'"$B_hex"'"')
  local ok_no_b=$([[ -z "$hint_b" ]] && echo "true" || echo "false")
  record_assertion "no_hint_b" "empty" "$hint_b" "$ok_no_b"

  # a_in_today_oid, c_in_today_oid
  local sh_a sh_c
  schedule_has sh_a "$NS" "$today" "it-unver" "$A_hex"
  schedule_has sh_c "$NS" "$today" "it-unver" "$C_hex"
  local pres_a pres_c
  pres_a=$(jq -r '.key_present' <<< "$sh_a")
  pres_c=$(jq -r '.key_present' <<< "$sh_c")
  local ok_pres_a=$([[ "$pres_a" == "true" ]] && echo "true" || echo "false")
  local ok_pres_c=$([[ "$pres_c" == "true" ]] && echo "true" || echo "false")
  record_assertion "a_in_today_oid" "true" "$pres_a" "$ok_pres_a"
  record_assertion "c_in_today_oid" "true" "$pres_c" "$ok_pres_c"

  # pages_read (the reconcile_summary line has counter_pages >= 2 and state_pages >= 1)
  local summary_line
  summary_line=$(jobs_where "$rec_file" '.event == "reconcile_summary"')
  local cp=0 sp=0
  if [[ -n "$summary_line" ]]; then
    cp=$(jq -r '.counter_pages // 0' <<< "$summary_line")
    sp=$(jq -r '.state_pages // 0' <<< "$summary_line")
  fi
  local ok_pages=$([[ $cp -ge 2 && $sp -ge 1 ]] && echo "true" || echo "false")
  record_assertion "pages_read" "cp>=2,sp>=1" "cp=${cp},sp=${sp}" "$ok_pages"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}
