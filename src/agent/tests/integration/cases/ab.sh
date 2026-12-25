#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Integration test cases for dispatch guard, breaker, holdoff and drop logging (I-AB-01, I-AB-02).
# Spec reference: docs/PLANS/agent-backoff/PLAN_v1.md §9.2; docs/PLANS/agent-backoff/FIX_v1.md §3.7
# Key Invariant: I-AB-01 is OBSERVED only when recovery_bounded is its sole false assertion; I-AB-02 has no OBSERVED path.
# Boundary: Exercises agent run mode dispatch guards against live cluster and transitiond.

set -euo pipefail

I_AB_01() {
  init_case "I-AB-01"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local ds shutdown_grace_ms
  ds=$(jq -r '.day_seconds // 60' "${WS}/agent.json")
  shutdown_grace_ms=$(jq -r '.shutdown_grace_ms // 10000' "${WS}/agent.json")

  local A="case-I-AB-01-a-${RANDOM}"
  local B_key="case-I-AB-01-b-${RANDOM}"
  local C_key="case-I-AB-01-c-${RANDOM}"
  local A_hex B_hex C_hex
  A_hex=$(key_hex "$A")
  B_hex=$(key_hex "$B_key")
  C_hex=$(key_hex "$C_key")

  run_cmd put_a -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$A" --body /etc/issue
  register_cleanup purge_a -- python3 "$ITLIB_PY" s3_purge_key it-unver "$A"
  run_cmd get_a -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$A" "${CURRENT_CASE_DIR}/get_a.tmp"

  run_cmd put_b -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$B_key" --body /etc/issue
  register_cleanup purge_b -- python3 "$ITLIB_PY" s3_purge_key it-unver "$B_key"
  run_cmd get_b -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$B_key" "${CURRENT_CASE_DIR}/get_b.tmp"

  run_cmd put_c -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$C_key" --body /etc/issue
  register_cleanup purge_c -- python3 "$ITLIB_PY" s3_purge_key it-unver "$C_key"
  run_cmd get_c -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$C_key" "${CURRENT_CASE_DIR}/get_c.tmp"

  wait_flush
  local D
  D=$(current_day "$ds")
  wait_day_closed "$D"

  local t_sock="${CURRENT_CASE_DIR}/transition.sock"
  local cfg_ab01="${CURRENT_CASE_DIR}/agent_ab01.json"
  jq \
    --arg s "$t_sock" \
    '.transition_socket = $s | .scheduler_tick_ms = 1000 | .metrics_interval_ms = 1000 | .transitiond_breaker_failures = 3 | .transitiond_breaker_open_base_ms = 20000 | .transitiond_breaker_open_max_ms = 20000 | .holdoff_max_entries = 0 | .dispatch_rate_per_sec = 0' \
    "${WS}/agent.json" > "$cfg_ab01"

  local t_start_ms
  t_start_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local agent_pid
  start_bg agent_run agent_pid -- "${WS}/bin/rgw-tiering-agent" run --config "$cfg_ab01"
  register_cleanup stop_agent -- stop_pid "$agent_pid"
  local run_stdout="${CURRENT_CASE_DIR}/agent_run.out"

  sleep 45

  local t_p1_ms
  t_p1_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local t_lock="${CURRENT_CASE_DIR}/transition.lock"
  local t_asok="${CURRENT_CASE_DIR}/transition.asok"
  local t_json="${CURRENT_CASE_DIR}/transitiond.json"
  jq \
    --arg s "$t_sock" \
    --arg l "$t_lock" \
    --arg a "$t_asok" \
    '.socket_path = $s | .lock_path = $l | .admin_socket_path = $a' \
    "${WS}/transitiond.json" > "$t_json"

  start_transitiond_instance "$CURRENT_CASE_DIR" "$t_json"
  local t_t_ms
  t_t_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local committed_all=false
  local deadline_rec=$(( $(date +%s) + 120 ))
  while [[ $(date +%s) -lt $deadline_rec ]]; do
    if [[ -f "$run_stdout" ]]; then
      local n_comm
      n_comm=$(python3 -c '
import sys, json
keys = {sys.argv[1], sys.argv[2], sys.argv[3]}
found = set()
with open(sys.argv[4]) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            doc = json.loads(line)
            if doc.get("event") == "job" and doc.get("result") == "committed" and doc.get("key_hex") in keys:
                found.add(doc.get("key_hex"))
        except: pass
print(len(found))
' "$A_hex" "$B_hex" "$C_hex" "$run_stdout")
      if [[ "$n_comm" -eq 3 ]]; then
        committed_all=true
        break
      fi
    fi
    sleep 2
  done

  run_cmd sigterm -- kill -TERM "$agent_pid"
  local wait_timeout=$(( shutdown_grace_ms / 1000 + 30 ))
  local run_rc=0
  wait_bg agent_run "$agent_pid" run_rc "$wait_timeout"
  unregister_cleanup stop_agent

  local w
  w=$(jq -r '.worker_count // 1' "$cfg_ab01")

  # Assertions evaluation
  local eval_res
  eval_res=$(python3 -c '
import sys, json, math, re
from datetime import datetime

def parse_iso(s):
    s_clean = re.sub(r"(\.\d{6})\d+", r"\1", s.replace("Z", "+00:00"))
    dt = datetime.fromisoformat(s_clean)
    return int(dt.timestamp() * 1000)

run_stdout = sys.argv[1]
t_start = int(sys.argv[2])
t_p1 = int(sys.argv[3])
t_t = int(sys.argv[4])
w = int(sys.argv[5])
keys = {sys.argv[6], sys.argv[7], sys.argv[8]}

metrics_lines = []
job_lines = []
with open(run_stdout) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            doc = json.loads(line)
            ev = doc.get("event")
            if ev == "metrics":
                metrics_lines.append(doc)
            elif ev == "job":
                job_lines.append(doc)
        except: pass

# 1. breaker_opened: last metrics before t_p1 has breaker_opens >= 1
last_m_p1 = None
for m in metrics_lines:
    if "ts" in m and parse_iso(m["ts"]) <= t_p1:
        last_m_p1 = m

breaker_opened = False
discover_calls_bounded = False
calls = 0
if last_m_p1 is not None:
    breaker_opened = last_m_p1.get("breaker_opens", 0) >= 1
    calls = last_m_p1.get("discover_rpc_calls", 0)
    max_calls = (3 + w) + math.floor((t_p1 - t_start) / 10000.0) * w
    discover_calls_bounded = (3 <= calls <= max_calls)

# 3. breaker_rejects_logged: has >= 1 job line with drop_reason = discover_breaker_open,
# each such line has discover_outcome = "" and drop_detail = ""
reject_count = 0
reject_valid = True
for j in job_lines:
    if j.get("drop_reason") == "discover_breaker_open":
        reject_count += 1
        if j.get("discover_outcome", "") != "" or j.get("drop_detail", "") != "":
            reject_valid = False
breaker_rejects_logged = (reject_count >= 1 and reject_valid)

# 4. rpc_detail_present: every discover_rpc job line has a non-empty drop_detail
rpc_count = 0
rpc_detail_valid = True
for j in job_lines:
    if j.get("drop_reason") == "discover_rpc":
        rpc_count += 1
        if not j.get("drop_detail"):
            rpc_detail_valid = False
rpc_detail_present = (rpc_count >= 1 and rpc_detail_valid)

# 5. recovered_all & 6. recovery_bounded
committed_ts = []
for j in job_lines:
    if j.get("result") == "committed" and j.get("key_hex") in keys:
        if "ts" in j:
            committed_ts.append(parse_iso(j["ts"]))

recovered_all = (len(set(j.get("key_hex") for j in job_lines if j.get("result") == "committed" and j.get("key_hex") in keys)) == 3)
max_ts = max(committed_ts) if committed_ts else 0
rec_delay = max_ts - t_t if max_ts > 0 else 999999
recovery_bounded = (recovered_all and rec_delay <= 35000)

# 8. breaker_closed_at_end: last metrics has breaker_open = 0
last_m = metrics_lines[-1] if metrics_lines else {}
breaker_closed_at_end = (last_m.get("breaker_open", 1) == 0)

out = {
    "breaker_opened": breaker_opened,
    "discover_calls_bounded": discover_calls_bounded,
    "calls": calls,
    "breaker_rejects_logged": breaker_rejects_logged,
    "rpc_detail_present": rpc_detail_present,
    "recovered_all": recovered_all,
    "recovery_bounded": recovery_bounded,
    "rec_delay": rec_delay,
    "breaker_closed_at_end": breaker_closed_at_end,
}
print(json.dumps(out))
' "$run_stdout" "$t_start_ms" "$t_p1_ms" "$t_t_ms" "$w" "$A_hex" "$B_hex" "$C_hex")

  local ok_b_opened ok_calls_bound ok_rej_logged ok_rpc_detail ok_rec_all ok_rec_bound ok_exit ok_b_closed
  ok_b_opened=$(jq -r '.breaker_opened' <<< "$eval_res")
  ok_calls_bound=$(jq -r '.discover_calls_bounded' <<< "$eval_res")
  ok_rej_logged=$(jq -r '.breaker_rejects_logged' <<< "$eval_res")
  ok_rpc_detail=$(jq -r '.rpc_detail_present' <<< "$eval_res")
  ok_rec_all=$(jq -r '.recovered_all' <<< "$eval_res")
  ok_rec_bound=$(jq -r '.recovery_bounded' <<< "$eval_res")
  ok_exit=$([[ "$run_rc" -eq 0 ]] && echo "true" || echo "false")
  ok_b_closed=$(jq -r '.breaker_closed_at_end' <<< "$eval_res")

  record_assertion "breaker_opened" "true" "$ok_b_opened" "$ok_b_opened"
  record_assertion "discover_calls_bounded" "true" "$(jq -r '.calls' <<< "$eval_res")" "$ok_calls_bound"
  record_assertion "breaker_rejects_logged" "true" "$ok_rej_logged" "$ok_rej_logged"
  record_assertion "rpc_detail_present" "true" "$ok_rpc_detail" "$ok_rpc_detail"
  record_assertion "recovered_all" "true" "$ok_rec_all" "$ok_rec_all"
  record_assertion "recovery_bounded" "<=35000ms" "$(jq -r '.rec_delay' <<< "$eval_res")ms" "$ok_rec_bound"
  record_assertion "agent_exit_zero" "0" "$run_rc" "$ok_exit"
  record_assertion "breaker_closed_at_end" "true" "$ok_b_closed" "$ok_b_closed"

  local final_status="$CURRENT_STATUS" final_reason=""
  if [[ "$ok_rec_bound" != "true" ]]; then
    local n_other_false rec_delay
    n_other_false=$(printf '%s\n' "${CURRENT_ASSERTIONS[@]}" | python3 -c '
import json, sys
items = [json.loads(l) for l in sys.stdin if l.strip()]
print(sum(1 for a in items if a["name"] != "recovery_bounded" and a["ok"] is not True))
')
    rec_delay=$(jq -r '.rec_delay' <<< "$eval_res")
    if [[ "$n_other_false" == "0" ]]; then
      final_status="OBSERVED"
      final_reason="recovery_bounded=false (rec_delay=${rec_delay}ms, bound 35000ms) is the only false assertion; downgraded per agent-backoff FIX_v1 3.7"
    fi
  fi
  write_result "$CURRENT_CASE_ID" "$final_status" "$final_reason"
}

I_AB_02() {
  init_case "I-AB-02"
  wait_fresh_day

  local NS="tiering-v1-d60"
  local ds shutdown_grace_ms
  ds=$(jq -r '.day_seconds // 60' "${WS}/agent.json")
  shutdown_grace_ms=$(jq -r '.shutdown_grace_ms // 10000' "${WS}/agent.json")

  local B
  bucket_id B it-unver

  local A="case-I-AB-02-a-${RANDOM}"
  local A_hex
  A_hex=$(key_hex "$A")

  run_cmd put_a -- aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "$A" --body /etc/issue
  register_cleanup purge_a -- python3 "$ITLIB_PY" s3_purge_key it-unver "$A"
  run_cmd get_a -- aws --endpoint-url "$endpoint" s3api get-object --bucket it-unver --key "$A" "${CURRENT_CASE_DIR}/get_a.tmp"
  wait_flush

  local D
  D=$(current_day "$ds")

  local ident
  identity ident "$NS" it-unver "$A_hex"
  local shard shard_ver
  shard=$(jq -r '.shard' <<< "$ident")
  shard_ver=$(jq -r '.shard_version' <<< "$ident")
  local state_oid=".${B}.${shard_ver}.${shard}"
  local sched_oid="${D}..${B}.${shard_ver}.${shard}"

  run_cmd set_corrupt_state -- "$rados_bin" -c "$conf" -p tiering-state -N "$NS" setomapval "$state_oid" "$A" "x"
  register_cleanup rm_corrupt_state -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-state "$NS" "$state_oid" "$A"
  register_cleanup rm_sched_a -- python3 "$ITLIB_PY" rados_rmomapkey_absent_ok "$rados_bin" "$conf" tiering-schedule "$NS" "$sched_oid" "$A"

  wait_day_closed "$D"

  local cfg_ab02="${CURRENT_CASE_DIR}/agent_ab02.json"
  jq \
    '.scheduler_tick_ms = 1000 | .metrics_interval_ms = 2000 | .holdoff_base_ms = 5000 | .holdoff_max_ms = 20000 | .drop_log_interval_ms = 5000 | .drop_log_full_per_interval = 1 | .dispatch_rate_per_sec = 0' \
    "${WS}/agent.json" > "$cfg_ab02"

  local t_start_ms
  t_start_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local agent_pid
  start_bg agent_run agent_pid -- "${WS}/bin/rgw-tiering-agent" run --config "$cfg_ab02"
  register_cleanup stop_agent -- stop_pid "$agent_pid"
  local run_stdout="${CURRENT_CASE_DIR}/agent_run.out"

  sleep 60

  run_cmd sigterm -- kill -TERM "$agent_pid"
  local wait_timeout=$(( shutdown_grace_ms / 1000 + 30 ))
  local run_rc=0
  wait_bg agent_run "$agent_pid" run_rc "$wait_timeout"
  unregister_cleanup stop_agent
  local t_end_ms
  t_end_ms=$(python3 -c 'import time; print(int(time.time() * 1000))')

  local st_raw
  state_raw_inst st_raw "$NS" "$B" "$A_hex"

  local eval_res
  eval_res=$(python3 -c '
import sys, json

run_stdout = sys.argv[1]
t_start = int(sys.argv[2])
t_end = int(sys.argv[3])
a_hex = sys.argv[4]

def bound(W):
    t = 0
    k = 1
    count = 0
    while t <= W:
        count += 1
        step = 0.5 * min(20000, 5000 * (2 ** (k - 1)))
        t += step
        k += 1
    return count

summaries = []
job_lines = []
metrics_lines = []
with open(run_stdout) as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            doc = json.loads(line)
            ev = doc.get("event")
            if ev == "drop_summary" and doc.get("drop_reason") == "state_corrupt":
                summaries.append(doc)
            elif ev == "job":
                job_lines.append(doc)
            elif ev == "metrics":
                metrics_lines.append(doc)
        except: pass

# 1. drops_bounded: N = sum(logged + suppressed); 1 <= N <= bound(t_end - t_start)
N = sum(s.get("logged", 0) + s.get("suppressed", 0) for s in summaries)
w = t_end - t_start
max_bound = bound(w)
drops_bounded = (1 <= N <= max_bound)

# 2. logged_matches_lines: sum(logged) == count of job lines drop_reason=state_corrupt
sum_logged = sum(s.get("logged", 0) for s in summaries)
corrupt_job_lines = [j for j in job_lines if j.get("drop_reason") == "state_corrupt"]
logged_matches_lines = (sum_logged == len(corrupt_job_lines))

# 3. logged_per_interval: every drop_summary has logged <= 1
logged_per_interval = all(s.get("logged", 0) <= 1 for s in summaries) if summaries else False

# 4. only_key_a: every job state_corrupt has key_hex == a_hex
only_key_a = all(j.get("key_hex") == a_hex for j in corrupt_job_lines) if corrupt_job_lines else False

# 5. holdoff_seen: some metrics line has holdoff_entries >= 1
holdoff_seen = any(m.get("holdoff_entries", 0) >= 1 for m in metrics_lines)

out = {
    "drops_bounded": drops_bounded,
    "N": N,
    "max_bound": max_bound,
    "logged_matches_lines": logged_matches_lines,
    "sum_logged": sum_logged,
    "job_count": len(corrupt_job_lines),
    "logged_per_interval": logged_per_interval,
    "only_key_a": only_key_a,
    "holdoff_seen": holdoff_seen,
}
print(json.dumps(out))
' "$run_stdout" "$t_start_ms" "$t_end_ms" "$A_hex")

  local ok_drops_bound ok_log_matches ok_log_per_int ok_only_a ok_holdoff ok_state_unchanged ok_exit
  ok_drops_bound=$(jq -r '.drops_bounded' <<< "$eval_res")
  ok_log_matches=$(jq -r '.logged_matches_lines' <<< "$eval_res")
  ok_log_per_int=$(jq -r '.logged_per_interval' <<< "$eval_res")
  ok_only_a=$(jq -r '.only_key_a' <<< "$eval_res")
  ok_holdoff=$(jq -r '.holdoff_seen' <<< "$eval_res")

  local key_pres val_hex
  key_pres=$(jq -r '.key_present // false' <<< "$st_raw")
  val_hex=$(jq -r '.value_hex // ""' <<< "$st_raw")
  local ok_state=$([[ "$key_pres" == "true" && "$val_hex" == "78" ]] && echo "true" || echo "false")
  ok_exit=$([[ "$run_rc" -eq 0 ]] && echo "true" || echo "false")

  record_assertion "drops_bounded" "1..max" "$(jq -r '.N' <<< "$eval_res") (max=$(jq -r '.max_bound' <<< "$eval_res"))" "$ok_drops_bound"
  record_assertion "logged_matches_lines" "true" "$(jq -r '.sum_logged' <<< "$eval_res")==$(jq -r '.job_count' <<< "$eval_res")" "$ok_log_matches"
  record_assertion "logged_per_interval" "true" "$ok_log_per_int" "$ok_log_per_int"
  record_assertion "only_key_a" "true" "$ok_only_a" "$ok_only_a"
  record_assertion "holdoff_seen" "true" "$ok_holdoff" "$ok_holdoff"
  record_assertion "state_unchanged" "present=true,val=78" "present=${key_pres},val=${val_hex}" "$ok_state"
  record_assertion "agent_exit_zero" "0" "$run_rc" "$ok_exit"

  write_result "$CURRENT_CASE_ID" "$CURRENT_STATUS"
}
