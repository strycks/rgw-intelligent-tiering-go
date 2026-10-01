#!/usr/bin/env bash
# Purpose: Shared library helper functions for rgw-tiering-agent integration tests.
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.3.
# Key Invariant: Exact key/OID calculations, atomic evidence logging, and strict error handling.
# Boundary: Sourced by run.sh, setup.sh, selftest.sh, and test cases.

set -euo pipefail

: "${WS:?WS environment variable must be set}"
: "${CEPH_BUILD:=/work/rgw-tier-helper/ceph-build}"

LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export ITLIB_PY="${LIB_DIR}/itlib.py"
export IT_OMAP_BIN="${IT_OMAP_BIN:-${WS}/bin/it-omap}"

if [[ -f "${WS}/run/vstart-test.env" ]]; then
  # shellcheck source=/dev/null
  source "${WS}/run/vstart-test.env"
elif [[ -f "/work/rgw-tier-helper/runtime/vstart-test.env" ]]; then
  # shellcheck source=/dev/null
  source "/work/rgw-tier-helper/runtime/vstart-test.env"
fi

conf="${CEPH_BUILD}/ceph.conf"
rgw_admin="${CEPH_BUILD}/bin/radosgw-admin"
rados_bin="${CEPH_BUILD}/bin/rados"
endpoint="${RGW_ENDPOINT:-http://127.0.0.1:8000}"
export CEPH_CONF="$conf"
export RGW_ADMIN="${RGW_ADMIN:-${CEPH_BUILD}/bin/radosgw-admin}"

# Case-level tracking variables
CURRENT_CASE_ID=""
CURRENT_CASE_DIR=""
CMD_STEP_SEQ=0
CMD_STEP_SEQ_STR="00"
declare -a CURRENT_ASSERTIONS=()
declare -a CURRENT_EVIDENCE=()
CURRENT_STATUS="PASS"

init_case() {
  local id="$1"
  CURRENT_CASE_ID="$id"
  CURRENT_CASE_DIR="${WS}/it/${RUN_ID}/results/${id}"
  mkdir -p "$CURRENT_CASE_DIR"
  CMD_STEP_SEQ=0
  CMD_STEP_SEQ_STR="00"
  CURRENT_ASSERTIONS=()
  CURRENT_EVIDENCE=()
  CURRENT_STATUS="PASS"
}

reset_assertions() {
  CURRENT_ASSERTIONS=()
  CURRENT_STATUS="PASS"
}

record_assertion() {
  local name="$1"
  local expected="$2"
  local actual="$3"
  local ok="$4"

  if [[ "$ok" != "true" ]]; then
    CURRENT_STATUS="FAIL"
  fi

  local json_assert
  json_assert=$(python3 -c '
import sys, json
print(json.dumps({
    "name": sys.argv[1],
    "expected": str(sys.argv[2]),
    "actual": str(sys.argv[3]),
    "ok": sys.argv[4] == "true"
}))' "$name" "$expected" "$actual" "$ok")

  CURRENT_ASSERTIONS+=("$json_assert")
}

assert_eq() {
  local name="$1" expected="$2" actual="$3"
  local ok=false
  [[ "$actual" == "$expected" ]] && ok=true
  record_assertion "$name" "$expected" "$actual" "$ok"
}

float_eq() {
  python3 -c '
import sys
a = float(sys.argv[1])
b = float(sys.argv[2])
diff = abs(a - b)
sys.exit(0 if diff <= 1e-12 else 1)
' "$1" "$2"
}

run_cmd() {
  local name="$1"
  shift
  if [[ "${1:-}" == "--" ]]; then
    shift
  fi

  CMD_STEP_SEQ=$((CMD_STEP_SEQ + 1))
  local seq
  printf -v seq "%02d" "$CMD_STEP_SEQ"
  CMD_STEP_SEQ_STR="$seq"

  local cmd_file="${CURRENT_CASE_DIR}/${seq}-${name}.cmd"
  local out_file="${CURRENT_CASE_DIR}/${seq}-${name}.out"
  local err_file="${CURRENT_CASE_DIR}/${seq}-${name}.err"
  local rc_file="${CURRENT_CASE_DIR}/${seq}-${name}.rc"

  printf '%q ' "$@" > "$cmd_file"
  echo >> "$cmd_file"

  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.cmd")
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.out")
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.err")
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.rc")

  local rc=0
  set +e
  "$@" > "$out_file" 2> "$err_file"
  rc=$?
  set -e
  echo "$rc" > "$rc_file"

  if [[ $rc -ne 0 ]]; then
    return $rc
  fi
  return 0
}

run_cmd_allow_fail() {
  local name="$1"
  shift
  if [[ "${1:-}" == "--" ]]; then
    shift
  fi

  CMD_STEP_SEQ=$((CMD_STEP_SEQ + 1))
  local seq
  printf -v seq "%02d" "$CMD_STEP_SEQ"
  CMD_STEP_SEQ_STR="$seq"

  local cmd_file="${CURRENT_CASE_DIR}/${seq}-${name}.cmd"
  local out_file="${CURRENT_CASE_DIR}/${seq}-${name}.out"
  local err_file="${CURRENT_CASE_DIR}/${seq}-${name}.err"
  local rc_file="${CURRENT_CASE_DIR}/${seq}-${name}.rc"

  printf '%q ' "$@" > "$cmd_file"
  echo >> "$cmd_file"

  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.cmd")
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.out")
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.err")
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${seq}-${name}.rc")

  local rc=0
  set +e
  "$@" > "$out_file" 2> "$err_file"
  rc=$?
  set -e
  echo "$rc" > "$rc_file"

  return $rc
}

agent_json() {
  local name="$1"
  shift
  if [[ "${1:-}" == "--" ]]; then
    shift
  fi

  local cmd=()
  if [[ "${1:-}" == /* ]]; then
    cmd=("$@")
  else
    if [[ " $* " =~ " --config " ]]; then
      cmd=("${WS}/bin/rgw-tiering-agent" "$@")
    else
      cmd=("${WS}/bin/rgw-tiering-agent" "$@" --config "${WS}/agent.json")
    fi
  fi

  run_cmd "$name" -- "${cmd[@]}"
  local out_file="${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-${name}.out"

  python3 -c '
import sys, json
with open(sys.argv[1], "r") as f:
    for i, line in enumerate(f, 1):
        line = line.strip()
        if not line:
            continue
        try:
            json.loads(line)
        except Exception as e:
            sys.stderr.write(f"Line {i} in {sys.argv[1]} is not valid JSON: {line!r} ({e})\n")
            sys.exit(1)
' "$out_file"
}

jobs_where() {
  local file="$1"
  local filter="$2"
  jq -c "select($filter)" "$file"
}

# capture <var> <name> -- cmd...: runs cmd through run_cmd (evidence NN-name.{cmd,out,err,rc}) in the current
# shell, then assigns its stdout to <var>. A non-zero rc is returned unchanged (errexit makes the case ERROR).
capture() {
  local __var="$1" __name="$2"; shift 2
  [[ "${1:-}" == "--" ]] && shift
  run_cmd "$__name" -- "$@" || return $?
  printf -v "$__var" '%s' "$(<"${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-${__name}.out")"
}

bucket_id() {
  local __var="$1" __bucket="$2"
  capture "$__var" "bucket_id" -- python3 "$ITLIB_PY" bucket_id "$__bucket"
}

key_hex() {
  python3 -c '
import sys
name = sys.argv[1].encode("utf-8")
if len(sys.argv) > 2 and sys.argv[2]:
    ver = sys.argv[2].encode("utf-8")
    k = name + b"\xff" + ver
else:
    k = name
print(k.hex())
' "$@"
}

identity() {
  local __var="$1" __ns="$2" __bucket="$3" __k_hex="$4" __tenant="${5:-}"
  local __b_inst
  bucket_id __b_inst "$__bucket"
  capture "$__var" "identity" -- python3 "$ITLIB_PY" identity "$__ns" "$__b_inst" "$__k_hex" "$__tenant"
}

cnt_total() {
  local __var="$1" __ns="$2" __bucket="$3" __k_hex="$4"; shift 4
  local __b_inst
  bucket_id __b_inst "$__bucket"
  capture "$__var" "cnt_total" -- python3 "$ITLIB_PY" cnt_total "$__ns" "$__b_inst" "$__k_hex" "$@"
}

schedule_has() {
  local __var="$1" __ns="$2" __d="$3" __bucket="$4" __k_hex="$5" __tenant="${6:-}"
  local __b_inst
  bucket_id __b_inst "$__bucket"
  capture "$__var" "schedule_has" -- python3 "$ITLIB_PY" schedule_has "$__ns" "$__d" "$__b_inst" "$__k_hex" "$__tenant"
}

schedule_days() {
  local __var="$1" __ns="$2" __bucket="$3" __k_hex="$4" __tenant="${5:-}"
  local __b_inst
  bucket_id __b_inst "$__bucket"
  capture "$__var" "schedule_days" -- python3 "$ITLIB_PY" schedule_days "$__ns" "$__b_inst" "$__k_hex" "$__tenant"
}

bucket_oids() {
  local __var="$1" __ns="$2" __pool="$3" __bucket="$4" __tenant="${5:-}"
  local __b_inst
  bucket_id __b_inst "$__bucket"
  capture "$__var" "bucket_oids" -- python3 "$ITLIB_PY" bucket_oids "$__pool" "$__ns" "$__b_inst" "$__tenant"
}

state_raw_inst() {
  local __var="$1" __ns="$2" __b_inst="$3" __k_hex="$4" __tenant="${5:-}"
  capture "$__var" "state_raw_inst" -- python3 "$ITLIB_PY" state_raw "$__ns" "$__b_inst" "$__k_hex" "$__tenant"
}

cnt_raw_inst() {
  local __var="$1" __ns="$2" __b_inst="$3" __k_hex="$4" __ingress_id="$5" __tenant="${6:-}"
  capture "$__var" "cnt_raw_inst" -- python3 "$ITLIB_PY" cnt_raw "$__ns" "$__b_inst" "$__k_hex" "$__ingress_id" "$__tenant"
}

schedule_has_inst() {
  local __var="$1" __ns="$2" __d="$3" __b_inst="$4" __k_hex="$5" __tenant="${6:-}"
  capture "$__var" "schedule_has_inst" -- python3 "$ITLIB_PY" schedule_get "$__ns" "$__d" "$__b_inst" "$__k_hex" "$__tenant"
}

schedule_days_inst() {
  local __var="$1" __ns="$2" __b_inst="$3" __k_hex="$4" __tenant="${5:-}"
  capture "$__var" "schedule_days_inst" -- python3 "$ITLIB_PY" schedule_days_strict "$__ns" "$__b_inst" "$__k_hex" "$__tenant"
}

control_fields_inst() {
  local __var="$1" __ns="$2" __b_inst="$3" __tenant="${4:-}"
  capture "$__var" "control_fields_inst" -- python3 "$ITLIB_PY" control_fields "$__ns" "$__b_inst" "$__tenant"
}

bucket_oids_inst() {
  local __var="$1" __pool="$2" __ns="$3" __b_inst="$4" __tenant="${5:-}"
  capture "$__var" "bucket_oids_inst" -- python3 "$ITLIB_PY" bucket_oids "$__pool" "$__ns" "$__b_inst" "$__tenant"
}

wait_day_closed() {
  local d="$1"
  local ds="${2:-60}"
  local close_grace_ms="${3:-15000}"
  local grace_sec=$(( (close_grace_ms + 999) / 1000 ))
  local target=$(( (d + 1) * ds + grace_sec + 1 ))
  while true; do
    local now
    now=$(date +%s)
    if [[ $now -ge $target ]]; then
      break
    fi
    sleep 1
  done
}

wait_fresh_day() {
  local ds="${1:-60}"
  local now
  now=$(date +%s)
  local target=$(( ((now / ds) + 1) * ds + 12 ))
  local sleep_s=$(( target - now ))
  if [[ $sleep_s -gt 0 ]]; then
    sleep "$sleep_s"
  fi
}

wait_flush() {
  sleep 5
}

write_result() {
  local id="$1"
  local status="${2:-$CURRENT_STATUS}"
  local reason="${3:-}"
  local out_file="${WS}/it/${RUN_ID}/results/${id}.json"
  mkdir -p "$(dirname "$out_file")"

  local ev_json="[]"
  if [[ ${#CURRENT_EVIDENCE[@]} -gt 0 ]]; then
    ev_json=$(python3 -c '
import sys, json
evs = []
seen = set()
for a in sys.argv[1:]:
    if a not in seen:
        seen.add(a)
        evs.append(a)
print(json.dumps(evs))
' "${CURRENT_EVIDENCE[@]}")
  fi

  local asserts_json="[]"
  if [[ ${#CURRENT_ASSERTIONS[@]} -gt 0 ]]; then
    asserts_json=$(python3 -c '
import sys, json
items = [json.loads(a) for a in sys.argv[1:]]
print(json.dumps(items))
' "${CURRENT_ASSERTIONS[@]}")
  fi

  python3 -c '
import sys, json
data = {
    "id": sys.argv[1],
    "status": sys.argv[2],
    "assertions": json.loads(sys.argv[3]),
    "evidence": json.loads(sys.argv[4]),
}
reason = sys.argv[5]
if reason:
    if sys.argv[2] == "NOT_RUN":
        data["reason"] = reason
    elif sys.argv[2] == "ERROR":
        data["error_reason"] = reason
    else:
        data["reason"] = reason

with open(sys.argv[6], "w") as f:
    json.dump(data, f, indent=2)
' "$id" "$status" "$asserts_json" "$ev_json" "$reason" "$out_file"
}

current_day() {
  local ds="${1:-60}"
  echo $(( $(date +%s) / ds ))
}

key_jobs_summary() {
  # Summarises every job log line of key K in a once/eval output file (non-job lines are ignored).
  local file="$1" k_hex="$2"
  jq -cs --arg k "$k_hex" '
    [ .[] | select(type == "object" and .event == "job" and .key_hex == $k) ] as $j
    | ($j | map(select(.path == "gc"))) as $gc
    | {
        total: ($j | length),
        first: (if ($j | length) > 0 then $j[0] else null end),
        first_path: (if ($j | length) > 0 then $j[0].path else "none" end),
        gc_count: ($gc | length),
        gc: (if ($gc | length) == 1 then $gc[0] else null end),
        other_not_no_data: ($j | map(select(.path != "gc" and (.path != "no_data" or .result != "committed"))) | length),
        revived_count: ($j | map(select(.revived == true)) | length)
      }' "$file"
}

gc_drain() {
  # Runs `once` up to max_passes times until no schedule entry of K remains on a day <= last_day.
  # Every pass output is appended to <label>.log; the schedule days after each pass go to <label>.drain.jsonl.
  local label="$1" b_inst="$2" k_hex="$3" last_day="$4" max_passes="${5:-4}"
  local combined="${CURRENT_CASE_DIR}/${label}.log"
  local trace="${CURRENT_CASE_DIR}/${label}.drain.jsonl"
  : > "$combined"
  : > "$trace"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${label}.log" "results/${CURRENT_CASE_ID}/${label}.drain.jsonl")
  DRAIN_PASSES=0
  DRAIN_REMAINING=-1
  local i days remaining
  for (( i = 1; i <= max_passes; i++ )); do
    agent_json "${label}_pass_${i}" -- once
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-${label}_pass_${i}.out" >> "$combined"
    schedule_days_inst days "tiering-v1-d60" "$b_inst" "$k_hex"
    remaining=$(jq --argjson L "$last_day" '[.[] | select(. <= $L)] | length' <<< "$days")
    jq -cn --argjson pass "$i" --argjson days "$days" --argjson remaining "$remaining"       '{pass: $pass, days_after: $days, closed_remaining: $remaining}' >> "$trace"
    DRAIN_PASSES=$i
    DRAIN_REMAINING=$remaining
    if [[ "$remaining" -eq 0 ]]; then
      break
    fi
  done
}
