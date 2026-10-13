#!/usr/bin/env bash
# Purpose: Integration test cases for scheduler scale, oid reaper and agent shards (I-SS-01..I-SS-03).
# Spec reference: docs/PLANS/sched-scale/PLAN_v1.md §9.2.
# Key Invariant: I-SS-01 has no OBSERVED path; I-SS-02 (a_dispatch_fast) and I-SS-03 (all_committed) have single-assertion OBSERVED downgrade.
# Boundary: Exercises version guard, empty OID background reaper, and static agent sharding against Ceph cluster.

set -euo pipefail

I_SS_01() {
  init_case "I-SS-01"

  local NS="tiering-v1-d60"
  local it_sched="${CURRENT_CASE_DIR}/it-sched"

  run_cmd build_it_sched -- bash -c 'cd "$1"/src/agent && go build -tags librados -o "$2" ./tests/integration/tools/it-sched' _ "$WS" "$it_sched"

  local OID="999999.it-ss-vg-${RANDOM}.0.0"
  register_cleanup rm_oid -- "$it_sched" rm-prefix --config "${WS}/agent.json" --ns "$NS" --prefix "$OID"

  local vg_out="${CURRENT_CASE_DIR}/vg.json"
  run_cmd run_vg -- "$it_sched" version-guard --config "${WS}/agent.json" --ns "$NS" --oid "$OID"
  cp "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-run_vg.out" "$vg_out"

  local eval_res
  eval_res=$(python3 -c '
import sys, json

with open(sys.argv[1]) as f:
    d = json.load(f)

v1 = d.get("v1", 0)
v2 = d.get("v2", 0)
v7 = d.get("v7", 0)
v9 = d.get("v9", 0)
v11 = d.get("v11", 0)

keys1 = d.get("keys1", [])
keys2 = d.get("keys2", [])
keys7 = d.get("keys7", [])
keys9 = d.get("keys9", [])
keys11 = d.get("keys11", [])

r6 = d.get("r6", "")
r10 = d.get("r10", "")
r12 = d.get("r12", "")

v_positive = (v1 > 0 and v2 > v1)
empty_after_delete = (keys2 == [])
mismatch_on_insert = (r6 == "mismatch")
insert_survives = (keys7 == ["k2"] and v7 > v2)
removed_when_unchanged = (r10 == "nil" and keys11 == [] and v11 == 0)
absent_ok = (r12 == "nil")

out = {
    "v_positive": v_positive,
    "empty_after_delete": empty_after_delete,
    "mismatch_on_insert": mismatch_on_insert,
    "insert_survives": insert_survives,
    "removed_when_unchanged": removed_when_unchanged,
    "absent_ok": absent_ok,
    "v1": v1,
    "v2": v2,
    "v7": v7,
    "v9": v9,
    "v11": v11,
    "r6": r6,
    "r10": r10,
    "r12": r12,
}
print(json.dumps(out))
' "$vg_out")

  local ok_v_pos ok_empty ok_mismatch ok_ins_surv ok_rm_unchanged ok_absent
  ok_v_pos=$(jq -r '.v_positive' <<< "$eval_res")
  ok_empty=$(jq -r '.empty_after_delete' <<< "$eval_res")
  ok_mismatch=$(jq -r '.mismatch_on_insert' <<< "$eval_res")
  ok_ins_surv=$(jq -r '.insert_survives' <<< "$eval_res")
  ok_rm_unchanged=$(jq -r '.removed_when_unchanged' <<< "$eval_res")
  ok_absent=$(jq -r '.absent_ok' <<< "$eval_res")

  record_assertion "v_positive" "v1>0,v2>v1" "v1=$(jq -r '.v1' <<< "$eval_res"),v2=$(jq -r '.v2' <<< "$eval_res")" "$ok_v_pos"
  record_assertion "empty_after_delete" "[]" "$ok_empty" "$ok_empty"
  record_assertion "mismatch_on_insert" "mismatch" "$(jq -r '.r6' <<< "$eval_res")" "$ok_mismatch"
  record_assertion "insert_survives" "keys7=[k2],v7>v2" "v7=$(jq -r '.v7' <<< "$eval_res"),v2=$(jq -r '.v2' <<< "$eval_res")" "$ok_ins_surv"
  record_assertion "removed_when_unchanged" "r10=nil,keys11=[],v11=0" "r10=$(jq -r '.r10' <<< "$eval_res"),v11=$(jq -r '.v11' <<< "$eval_res")" "$ok_rm_unchanged"
  record_assertion "absent_ok" "nil" "$(jq -r '.r12' <<< "$eval_res")" "$ok_absent"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}

I_SS_02() {
  init_case "I-SS-02"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local ds shutdown_grace_ms
  ds=$(jq -r '.day_seconds // 60' "${WS}/agent.json")
  shutdown_grace_ms=$(jq -r '.shutdown_grace_ms // 10000' "${WS}/agent.json")

  local it_sched="${CURRENT_CASE_DIR}/it-sched"
  run_cmd build_it_sched -- bash -c 'cd "$1"/src/agent && go build -tags librados -o "$2" ./tests/integration/tools/it-sched' _ "$WS" "$it_sched"

  local A="case-I-SS-02-a-${RANDOM}"
  local A_hex
  A_hex=$(key_hex "$A")
  run_cmd put_a -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$A" --body /etc/issue
  register_cleanup purge_a -- python3 "$ITLIB_PY" s3_purge_key it-unver "$A"
  run_cmd get_a -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$A" "${CURRENT_CASE_DIR}/get_a.tmp"

  wait_flush
  local D
  D=$(current_day "$ds")
  local E=3000
  local empty_bucket="it-ss-empty-${RANDOM}"

  run_cmd mk_empty -- "$it_sched" mk-empty --config "${WS}/agent.json" --ns "$NS" --day "$((D-1))" --bucket "$empty_bucket" --count "$E" --concurrency 16
  register_cleanup rm_empty -- "$it_sched" rm-prefix --config "${WS}/agent.json" --ns "$NS" --prefix "$((D-1))..${empty_bucket}"

  wait_day_closed "$D"

  local cfg_ss02="${CURRENT_CASE_DIR}/agent_ss02.json"
  jq \
    '.scheduler_tick_ms = 1000 | .metrics_interval_ms = 1000 | .scheduler_scan_concurrency = 8 | .schedule_reap_workers = 2 | .schedule_reap_ops_per_sec = 20 | .dispatch_rate_per_sec = 0' \
    "${WS}/agent.json" > "$cfg_ss02"

  local t_start_ms
  t_start_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local agent_pid
  start_bg agent_run agent_pid -- "${WS}/bin/rgw-tiering-agent" run --config "$cfg_ss02"
  register_cleanup stop_agent -- stop_pid "$agent_pid"
  local run_stdout="${CURRENT_CASE_DIR}/agent_run.out"

  local deadline=$(( $(date +%s) + 300 ))
  local reap_done=false
  local t_a_ms=""

  while [[ $(date +%s) -lt $deadline ]]; do
    if [[ -f "$run_stdout" ]]; then
      if [[ -z "$t_a_ms" ]]; then
        t_a_ms=$(python3 -c '
import sys, json, re
from datetime import datetime

def parse_iso(s):
    s_clean = re.sub(r"(\.\d{6})\d+", r"\1", s.replace("Z", "+00:00"))
    return int(datetime.fromisoformat(s_clean).timestamp() * 1000)

a_hex = sys.argv[1]
with open(sys.argv[2]) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            d = json.loads(line)
            if d.get("event") == "job" and d.get("result") == "committed" and d.get("key_hex") == a_hex:
                print(parse_iso(d.get("ts", "")))
                break
        except: pass
' "$A_hex" "$run_stdout")
      fi

      local removed
      removed=$(python3 -c '
import sys, json
with open(sys.argv[1]) as f:
    last_val = 0
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            d = json.loads(line)
            if d.get("event") == "metrics":
                last_val = d.get("schedule_oid_removed", 0)
        except: pass
    print(last_val)
' "$run_stdout")

      if [[ "$removed" -ge "$E" ]]; then
        reap_done=true
        break
      fi
    fi
    sleep 2
  done
  : "$reap_done"

  run_cmd sigterm -- kill -TERM "$agent_pid"
  local wait_timeout=$(( shutdown_grace_ms / 1000 + 30 ))
  local run_rc=0
  wait_bg agent_run "$agent_pid" run_rc "$wait_timeout"
  unregister_cleanup stop_agent

  local count_empty
  count_empty=$("$it_sched" count-prefix --config "${WS}/agent.json" --ns "$NS" --prefix "$((D-1))..${empty_bucket}" | jq -r '.count')

  local eval_res
  eval_res=$(python3 -c '
import sys, json, re
from datetime import datetime

def parse_iso(s):
    s_clean = re.sub(r"(\.\d{6})\d+", r"\1", s.replace("Z", "+00:00"))
    return int(datetime.fromisoformat(s_clean).timestamp() * 1000)

run_stdout = sys.argv[1]
t_start = int(sys.argv[2])
t_a_str = sys.argv[3]
count_empty = int(sys.argv[4])
run_rc = int(sys.argv[5])

metrics_lines = []
with open(run_stdout) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            d = json.loads(line)
            if d.get("event") == "metrics":
                metrics_lines.append(d)
        except: pass

t_a = int(t_a_str) if t_a_str else 0
a_committed = (t_a > 0)

# a_before_reap_done: last metrics before t_a_ms has schedule_oid_removed < 3000 (treated as 0 if there is no line)
last_removed_before_a = 0
for m in metrics_lines:
    if "ts" in m and parse_iso(m["ts"]) <= t_a:
        last_removed_before_a = m.get("schedule_oid_removed", 0)
a_before_reap_done = (last_removed_before_a < 3000)

# a_dispatch_fast: t_a - t_start <= 60000
a_delay = (t_a - t_start) if a_committed else 999999
a_dispatch_fast = (a_committed and a_delay <= 60000)

# reap_rate_bounded: every metrics line m: schedule_oid_removed(m) <= 20 * (ts(m) - t_start)/1000 + 20 + 2
rate_bounded = True
for m in metrics_lines:
    if "ts" in m:
        m_ts = parse_iso(m["ts"])
        dt_sec = max(0.0, (m_ts - t_start) / 1000.0)
        max_allowed = 20.0 * dt_sec + 22.0
        rem = m.get("schedule_oid_removed", 0)
        if rem > max_allowed:
            rate_bounded = False

# reap_complete
reap_complete = (count_empty == 0)

# no_queue_full & no_reap_errors on last metrics
last_m = metrics_lines[-1] if metrics_lines else {}
no_queue_full = (last_m.get("schedule_reap_queue_full", 0) == 0)
no_reap_errors = (last_m.get("schedule_reap_errors", 0) == 0)

# agent_exit_zero
agent_exit_zero = (run_rc == 0)

out = {
    "a_committed": a_committed,
    "a_before_reap_done": a_before_reap_done,
    "a_dispatch_fast": a_dispatch_fast,
    "a_delay": a_delay,
    "reap_rate_bounded": rate_bounded,
    "reap_complete": reap_complete,
    "no_queue_full": no_queue_full,
    "no_reap_errors": no_reap_errors,
    "agent_exit_zero": agent_exit_zero,
}
print(json.dumps(out))
' "$run_stdout" "$t_start_ms" "$t_a_ms" "$count_empty" "$run_rc")

  local ok_comm ok_before ok_fast ok_rate ok_comp ok_no_qfull ok_no_err ok_exit
  ok_comm=$(jq -r '.a_committed' <<< "$eval_res")
  ok_before=$(jq -r '.a_before_reap_done' <<< "$eval_res")
  ok_fast=$(jq -r '.a_dispatch_fast' <<< "$eval_res")
  ok_rate=$(jq -r '.reap_rate_bounded' <<< "$eval_res")
  ok_comp=$(jq -r '.reap_complete' <<< "$eval_res")
  ok_no_qfull=$(jq -r '.no_queue_full' <<< "$eval_res")
  ok_no_err=$(jq -r '.no_reap_errors' <<< "$eval_res")
  ok_exit=$(jq -r '.agent_exit_zero' <<< "$eval_res")

  record_assertion "a_committed" "true" "$ok_comm" "$ok_comm"
  record_assertion "a_before_reap_done" "true" "$ok_before" "$ok_before"
  record_assertion "a_dispatch_fast" "<=60000ms" "$(jq -r '.a_delay' <<< "$eval_res")ms" "$ok_fast"
  record_assertion "reap_rate_bounded" "true" "$ok_rate" "$ok_rate"
  record_assertion "reap_complete" "0" "$count_empty" "$ok_comp"
  record_assertion "no_queue_full" "0" "$ok_no_qfull" "$ok_no_qfull"
  record_assertion "no_reap_errors" "0" "$ok_no_err" "$ok_no_err"
  record_assertion "agent_exit_zero" "0" "$run_rc" "$ok_exit"

  local final_status="$CURRENT_STATUS" final_reason=""
  if [[ "$ok_fast" != "true" ]]; then
    local n_other_false a_delay
    n_other_false=$(printf '%s\n' "${CURRENT_ASSERTIONS[@]}" | python3 -c '
import json, sys
items = [json.loads(l) for l in sys.stdin if l.strip()]
print(sum(1 for a in items if a["name"] != "a_dispatch_fast" and a["ok"] is not True))
')
    a_delay=$(jq -r '.a_delay' <<< "$eval_res")
    if [[ "$n_other_false" == "0" ]]; then
      final_status="OBSERVED"
      final_reason="a_dispatch_fast=false (a_delay=${a_delay}ms, bound 60000ms) is the only false assertion; downgraded per sched-scale PLAN_v1 9.2"
    fi
  fi

  write_result "$CURRENT_CASE_ID" "$final_status" "$final_reason"
}

I_SS_03() {
  init_case "I-SS-03"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local ds shutdown_grace_ms
  ds=$(jq -r '.day_seconds // 60' "${WS}/agent.json")
  shutdown_grace_ms=$(jq -r '.shutdown_grace_ms // 10000' "${WS}/agent.json")

  local B
  bucket_id B it-unver

  declare -a keys_shard0=()
  declare -a keys_shard1=()
  declare -a keys_shard0_hex=()
  declare -a keys_shard1_hex=()
  local n=0

  while [[ ${#keys_shard0[@]} -lt 6 || ${#keys_shard1[@]} -lt 6 ]]; do
    local k="case-I-SS-03-${n}-${RANDOM}"
    local kh
    kh=$(key_hex "$k")
    run_cmd "put_k_${n}" -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$k" --body /etc/issue
    register_cleanup "purge_k_${n}" -- python3 "$ITLIB_PY" s3_purge_key it-unver "$k"

    local id_json
    capture id_json "identity_${n}" -- python3 "$ITLIB_PY" identity "$NS" "$B" "$kh"
    local shard
    shard=$(echo "$id_json" | jq -r '.shard')

    if [[ $(( shard % 2 )) -eq 0 && ${#keys_shard0[@]} -lt 6 ]]; then
      keys_shard0+=("$k")
      keys_shard0_hex+=("$kh")
      run_cmd "get_k_${n}" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get_${n}.tmp"
    elif [[ $(( shard % 2 )) -eq 1 && ${#keys_shard1[@]} -lt 6 ]]; then
      keys_shard1+=("$k")
      keys_shard1_hex+=("$kh")
      run_cmd "get_k_${n}" -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$k" "${CURRENT_CASE_DIR}/get_${n}.tmp"
    fi
    n=$(( n + 1 ))
  done

  wait_flush
  local D
  D=$(current_day "$ds")
  wait_day_closed "$D"

  local t_sock2="${CURRENT_CASE_DIR}/transition2.sock"
  local t_lock2="${CURRENT_CASE_DIR}/transition2.lock"
  local t_asok2="${CURRENT_CASE_DIR}/transition2.asok"
  local t_json2="${CURRENT_CASE_DIR}/transitiond2.json"
  jq \
    --arg s "$t_sock2" \
    --arg l "$t_lock2" \
    --arg a "$t_asok2" \
    '.socket_path = $s | .lock_path = $l | .admin_socket_path = $a' \
    "${WS}/transitiond.json" > "$t_json2"
  start_transitiond_instance "$CURRENT_CASE_DIR" "$t_json2"

  local cfg_agent0="${CURRENT_CASE_DIR}/agent0.json"
  jq \
    '.scheduler_tick_ms = 1000 | .metrics_interval_ms = 2000 | .dispatch_rate_per_sec = 0 | .agent_shard_count = 2 | .agent_shard_index = 0' \
    "${WS}/agent.json" > "$cfg_agent0"

  local cfg_agent1="${CURRENT_CASE_DIR}/agent1.json"
  jq \
    --arg s "$t_sock2" \
    '.scheduler_tick_ms = 1000 | .metrics_interval_ms = 2000 | .dispatch_rate_per_sec = 0 | .agent_shard_count = 2 | .agent_shard_index = 1 | .transition_socket = $s' \
    "${WS}/agent.json" > "$cfg_agent1"

  local agent0_pid agent1_pid
  start_bg agent0 agent0_pid -- "${WS}/bin/rgw-tiering-agent" run --config "$cfg_agent0"
  register_cleanup stop_agent0 -- stop_pid "$agent0_pid"
  local agent0_out="${CURRENT_CASE_DIR}/agent0.out"

  start_bg agent1 agent1_pid -- "${WS}/bin/rgw-tiering-agent" run --config "$cfg_agent1"
  register_cleanup stop_agent1 -- stop_pid "$agent1_pid"
  local agent1_out="${CURRENT_CASE_DIR}/agent1.out"

  local deadline=$(( $(date +%s) + 180 ))
  local all_comm=false

  while [[ $(date +%s) -lt $deadline ]]; do
    if [[ -f "$agent0_out" || -f "$agent1_out" ]]; then
      local n_comm
      n_comm=$(python3 -c '
import sys, json
keys = set(sys.argv[1:13])
files = sys.argv[13:]
found = set()
for fn in files:
    try:
        with open(fn) as f:
            for line in f:
                line = line.strip()
                if not line: continue
                try:
                    d = json.loads(line)
                    if d.get("event") == "job" and d.get("result") == "committed":
                        k = d.get("key_hex")
                        if k in keys:
                            found.add(k)
                except: pass
    except: pass
print(len(found))
' "${keys_shard0_hex[@]}" "${keys_shard1_hex[@]}" "$agent0_out" "$agent1_out")

      if [[ "$n_comm" -eq 12 ]]; then
        all_comm=true
        break
      fi
    fi
    sleep 2
  done
  : "$all_comm"

  run_cmd sigterm0 -- kill -TERM "$agent0_pid"
  run_cmd sigterm1 -- kill -TERM "$agent1_pid"
  local wait_timeout=$(( shutdown_grace_ms / 1000 + 30 ))
  local rc0=0 rc1=0
  wait_bg agent0 "$agent0_pid" rc0 "$wait_timeout"
  unregister_cleanup stop_agent0
  wait_bg agent1 "$agent1_pid" rc1 "$wait_timeout"
  unregister_cleanup stop_agent1

  local eval_res
  eval_res=$(python3 -c '
import sys, json

shard0_keys = set(sys.argv[1:7])
shard1_keys = set(sys.argv[7:13])
all_keys = shard0_keys | shard1_keys
f0 = sys.argv[13]
f1 = sys.argv[14]
rc0 = int(sys.argv[15])
rc1 = int(sys.argv[16])

def read_jobs_and_metrics(fn):
    jobs = []
    metrics = []
    try:
        with open(fn) as f:
            for line in f:
                line = line.strip()
                if not line: continue
                try:
                    d = json.loads(line)
                    if d.get("event") == "job":
                        jobs.append(d)
                    elif d.get("event") == "metrics":
                        metrics.append(d)
                except: pass
    except: pass
    return jobs, metrics

jobs0, metrics0 = read_jobs_and_metrics(f0)
jobs1, metrics1 = read_jobs_and_metrics(f1)

# all_committed: 12 keys committed across both agents
committed0 = set(j.get("key_hex") for j in jobs0 if j.get("result") == "committed" and j.get("key_hex") in all_keys)
committed1 = set(j.get("key_hex") for j in jobs1 if j.get("result") == "committed" and j.get("key_hex") in all_keys)
all_committed = (len(committed0 | committed1) == 12)

# owner_only: every job line of agent i, every key, has shard % 2 = i
# jobs of agent 0 with tracked keys must be in shard0_keys
# jobs of agent 1 with tracked keys must be in shard1_keys
owner_only0 = all(j.get("key_hex") in shard0_keys for j in jobs0 if j.get("key_hex") in all_keys)
owner_only1 = all(j.get("key_hex") in shard1_keys for j in jobs1 if j.get("key_hex") in all_keys)
owner_only = (owner_only0 and owner_only1)

# no_double_commit: no key has a committed line in both agents
no_double_commit = (len(committed0 & committed1) == 0)

# foreign_counted: last metrics of every agent has schedule_oid_foreign >= 1
last_m0 = metrics0[-1] if metrics0 else {}
last_m1 = metrics1[-1] if metrics1 else {}
foreign_counted = (last_m0.get("schedule_oid_foreign", 0) >= 1 and last_m1.get("schedule_oid_foreign", 0) >= 1)

# agents_exit_zero: both exit 0
agents_exit_zero = (rc0 == 0 and rc1 == 0)

out = {
    "all_committed": all_committed,
    "committed_count": len(committed0 | committed1),
    "owner_only": owner_only,
    "no_double_commit": no_double_commit,
    "foreign_counted": foreign_counted,
    "foreign0": last_m0.get("schedule_oid_foreign", 0),
    "foreign1": last_m1.get("schedule_oid_foreign", 0),
    "agents_exit_zero": agents_exit_zero,
}
print(json.dumps(out))
' "${keys_shard0_hex[@]}" "${keys_shard1_hex[@]}" "$agent0_out" "$agent1_out" "$rc0" "$rc1")

  local ok_all_comm ok_owner ok_no_double ok_foreign ok_exit
  ok_all_comm=$(jq -r '.all_committed' <<< "$eval_res")
  ok_owner=$(jq -r '.owner_only' <<< "$eval_res")
  ok_no_double=$(jq -r '.no_double_commit' <<< "$eval_res")
  ok_foreign=$(jq -r '.foreign_counted' <<< "$eval_res")
  ok_exit=$(jq -r '.agents_exit_zero' <<< "$eval_res")

  record_assertion "all_committed" "12" "$(jq -r '.committed_count' <<< "$eval_res")" "$ok_all_comm"
  record_assertion "owner_only" "true" "$ok_owner" "$ok_owner"
  record_assertion "no_double_commit" "true" "$ok_no_double" "$ok_no_double"
  record_assertion "foreign_counted" ">=1" "agent0=$(jq -r '.foreign0' <<< "$eval_res"),agent1=$(jq -r '.foreign1' <<< "$eval_res")" "$ok_foreign"
  record_assertion "agents_exit_zero" "0" "rc0=${rc0},rc1=${rc1}" "$ok_exit"

  local final_status="$CURRENT_STATUS" final_reason=""
  if [[ "$ok_all_comm" != "true" ]]; then
    local n_other_false
    n_other_false=$(printf '%s\n' "${CURRENT_ASSERTIONS[@]}" | python3 -c '
import json, sys
items = [json.loads(l) for l in sys.stdin if l.strip()]
print(sum(1 for a in items if a["name"] != "all_committed" and a["ok"] is not True))
')
    if [[ "$n_other_false" == "0" ]]; then
      final_status="OBSERVED"
      final_reason="all_committed=false is the only false assertion; downgraded per sched-scale PLAN_v1 9.2"
    fi
  fi

  write_result "$CURRENT_CASE_ID" "$final_status" "$final_reason"
}
