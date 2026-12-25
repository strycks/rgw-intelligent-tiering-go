#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Shared library helper functions for rgw-tiering-agent integration tests.
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.3.
# Key Invariant: Exact key/OID calculations, atomic evidence logging, and strict error handling.
# Boundary: Sourced by run.sh, setup.sh, selftest.sh, and test cases.

set -euo pipefail

: "${WS:?WS environment variable must be set}"
: "${CEPH_BUILD:=/work/rgw-tier-helper/ceph-build}"

LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${LIB_DIR}/evlib.sh"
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
export RGW_ENDPOINT="$endpoint"
export CEPH_CONF="$conf"
export RGW_ADMIN="${RGW_ADMIN:-${CEPH_BUILD}/bin/radosgw-admin}"

# Case-level tracking variables
CURRENT_CASE_ID=""
CURRENT_CASE_DIR=""
CMD_STEP_SEQ=0
CMD_STEP_SEQ_STR="00"
declare -a CURRENT_ASSERTIONS=()
declare -a CURRENT_EVIDENCE=()
declare -a CLEANUP=()
CURRENT_STATUS="PASS"

# Cleanup items run through ev_step on the left of '||', where bash ignores errexit even inside functions and
# subshells. A shell function used as a cleanup item must check every step with '|| return $?'.
# Allowed cleanup commands (FIX_v3 K6): python3 (itlib.py helpers), rm, stop_pid, restore_mode_60.
register_cleanup() {
  local name="$1"
  shift
  [[ "${1:-}" == "--" ]] && shift
  local encoded
  encoded=$(printf '%q ' "$@")
  CLEANUP+=("${name}:::${encoded}")
}

unregister_cleanup() {
  local name="$1"
  local new_cleanup=()
  for item in "${CLEANUP[@]}"; do
    if [[ "$item" != "${name}:::"* ]]; then
      new_cleanup+=("$item")
    fi
  done
  CLEANUP=("${new_cleanup[@]}")
}

# register_run_cleanup <bucket> <key>: records a fixture shared across cases; run.sh purges it after the last case.
register_run_cleanup() {
  printf '%s\t%s\n' "$1" "$2" >> "${WS}/it/${RUN_ID}/run_cleanup.tsv" || return $?
}

case_cleanup() {
  local orig_rc=$?
  local cleanup_rc=0
  local total=${#CLEANUP[@]}
  if [[ $total -gt 0 && -n "${CURRENT_CASE_DIR:-}" ]]; then
    local cleanup_dir="${CURRENT_CASE_DIR}/cleanup"
    mkdir -p "$cleanup_dir"
    local seq=1
    for (( i = total - 1; i >= 0; i-- )); do
      local item="${CLEANUP[i]}"
      local name="${item%%:::*}"
      local cmd_str="${item#*:::}"
      local step_name
      printf -v step_name '%02d-%s' "$seq" "$name"
      seq=$(( seq + 1 ))
      local -a cmd_arr=()
      eval "cmd_arr=($cmd_str)"
      local item_rc=0
      if [[ "${cmd_arr[0]:-}" == "python3" ]]; then
        local raw_dir="${cleanup_dir}/${step_name}.raw"
        mkdir -p "$raw_dir"
        ev_step "$cleanup_dir" "$step_name" --allow-fail -- env "ITLIB_RAW_DIR=${raw_dir}" "${cmd_arr[@]}" || item_rc=$?
      else
        ev_step "$cleanup_dir" "$step_name" --allow-fail -- "${cmd_arr[@]}" || item_rc=$?
      fi
      if [[ -f "${cleanup_dir}/${step_name}.rc" ]]; then
        local recorded_rc
        recorded_rc=$(<"${cleanup_dir}/${step_name}.rc")
        if [[ "$recorded_rc" -ne 0 ]]; then
          cleanup_rc=1
        fi
      elif [[ $item_rc -ne 0 ]]; then
        cleanup_rc=1
      fi
    done
  fi
  if [[ -n "${CURRENT_CASE_DIR:-}" ]]; then
    echo "$cleanup_rc" > "${CURRENT_CASE_DIR}/cleanup.rc"
  fi
  if [[ $cleanup_rc -ne 0 ]]; then
    if [[ $orig_rc -eq 0 ]]; then
      exit 99
    fi
    return 1
  fi
  return 0
}

stop_pid() {
  local pid="$1" expected_exe="$2"
  [[ -d "/proc/$pid" ]] || return 0
  local exe=""
  exe=$(readlink "/proc/$pid/exe" 2>/dev/null) || exe=""
  if [[ -z "$exe" ]]; then
    [[ -d "/proc/$pid" ]] || return 0
    echo "stop_pid: cannot read exe of live pid $pid" >&2
    return 1
  fi
  exe="${exe% (deleted)}"
  local resolved_expected=""
  resolved_expected=$(readlink -f "$expected_exe" 2>/dev/null) || resolved_expected=""
  if [[ "$exe" != "$expected_exe" && ( -z "$resolved_expected" || "$exe" != "$resolved_expected" ) ]]; then
    echo "stop_pid: pid $pid exe '$exe' != expected '$expected_exe'" >&2
    return 1
  fi
  echo "stop_pid: terminating pid $pid ($expected_exe) with SIGTERM" >&2
  kill -TERM "$pid" 2>/dev/null || true
  local count=0
  while [[ -d "/proc/$pid" ]] && (( count < 50 )); do sleep 0.2; count=$(( count + 1 )); done
  if [[ -d "/proc/$pid" ]]; then
    echo "stop_pid: killing pid $pid ($expected_exe) with SIGKILL" >&2
    kill -KILL "$pid" 2>/dev/null || true
    count=0
    while [[ -d "/proc/$pid" ]] && (( count < 25 )); do sleep 0.2; count=$(( count + 1 )); done
  fi
  if [[ -d "/proc/$pid" ]]; then
    echo "stop_pid: pid $pid still alive after SIGKILL" >&2
    return 1
  fi
  return 0
}

start_bg() {
  local name="$1"; shift
  local pidvar="$1"; shift
  local keep=0
  if [[ "$pidvar" == "--keep" ]]; then
    keep=1
    pidvar="$1"; shift
  fi
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --keep)
        keep=1
        shift
        ;;
      --)
        shift
        break
        ;;
      *)
        break
        ;;
    esac
  done
  [[ "${1:-}" == "--" ]] && shift

  mkdir -p "$CURRENT_CASE_DIR" || return $?
  printf '%q ' "$@" > "${CURRENT_CASE_DIR}/${name}.cmd" || return $?
  printf '\n' >> "${CURRENT_CASE_DIR}/${name}.cmd" || return $?

  "$@" > "${CURRENT_CASE_DIR}/${name}.out" 2> "${CURRENT_CASE_DIR}/${name}.err" &
  local bg_pid=$!
  printf -v "$pidvar" '%s' "$bg_pid"
  echo "$bg_pid" > "${CURRENT_CASE_DIR}/${name}.pid" || return $?

  if [[ $keep -eq 0 ]]; then
    local exe="$1"
    local idx=1
    while [[ "$exe" == "env" || "$exe" == *"="* ]]; do
      idx=$(( idx + 1 ))
      exe="${!idx}"
    done
    if [[ "$exe" != /* ]]; then
      exe="$(type -P "$exe" 2>/dev/null || echo "$exe")"
    fi
    register_cleanup "stop_${name}" -- stop_pid "$bg_pid" "$exe"
  fi
}

# restore_mode_60: cleanup item of I-MODE-02; every step propagates its rc (see register_cleanup).
restore_mode_60() {
  "${WS}/bin/rgw-tiering-agent" mode set --day-seconds 60 --config "${WS}/agent.json" || return $?
  restart_ingress cleanup 60 || return $?
}

# restart_ingress <log-name> <expected-day-seconds>: stops the recorded ingress (exe-checked), starts a new one
# and verifies from its startup line that it runs in tiering-v1-d<expected>. Never starts a new ingress when the
# old one could not be stopped.
restart_ingress() {
  local log_name="$1" expected_ds="$2"
  local old_pid=""
  if [[ -f "${WS}/run/ingress.pid" ]]; then
    read -r old_pid < "${WS}/run/ingress.pid" || return $?
  fi
  if [[ -n "$old_pid" ]]; then
    stop_pid "$old_pid" "${WS}/bin/rgw-tiering-ingress" || return $?
  fi
  rm -f "${WS}/run/access.sock" "${WS}/run/ingress.lock" "${WS}/run/ingress.ds" || return $?
  local new_pid=""
  start_bg "ingress_${log_name}" new_pid --keep -- "${WS}/bin/rgw-tiering-ingress" --config "${WS}/ingress.json" || return $?
  printf '%s\n' "$new_pid" > "${WS}/run/ingress.pid" || return $?
  local i
  for (( i = 0; i < 30; i++ )); do
    [[ -S "${WS}/run/access.sock" ]] && break
    if ! kill -0 "$new_pid" 2>/dev/null; then
      echo "restart_ingress: ingress pid $new_pid exited" >&2
      return 1
    fi
    sleep 0.5
  done
  if [[ ! -S "${WS}/run/access.sock" ]]; then
    echo "restart_ingress: access.sock not ready" >&2
    return 1
  fi
  local want="DaySeconds: ${expected_ds}, Namespace: tiering-v1-d${expected_ds})"
  if ! grep -F -- "$want" "${CURRENT_CASE_DIR}/ingress_${log_name}.err"; then
    echo "restart_ingress: startup line with '${want}' not found" >&2
    return 1
  fi
  printf '%s\n' "$expected_ds" > "${WS}/run/ingress.ds" || return $?
}

wait_bg() {
  local name="$1" pid="$2" rcvar="$3"
  local timeout_s="${4:-600}"
  local iters=$(( timeout_s * 5 ))
  local count=0
  while kill -0 "$pid" 2>/dev/null; do
    if (( count >= iters )); then
      echo "wait_bg: timed out waiting for pid $pid ($name) after ${timeout_s}s" >&2
      return 124
    fi
    sleep 0.2
    count=$(( count + 1 ))
  done
  local rc=0
  wait "$pid" 2>/dev/null || rc=$?
  printf '%s\n' "$rc" > "${CURRENT_CASE_DIR}/${name}.rc"
  printf -v "$rcvar" '%s' "$rc"
  unregister_cleanup "stop_${name}"
  CURRENT_EVIDENCE+=(
    "results/${CURRENT_CASE_ID}/${name}.cmd"
    "results/${CURRENT_CASE_ID}/${name}.out"
    "results/${CURRENT_CASE_ID}/${name}.err"
    "results/${CURRENT_CASE_ID}/${name}.rc"
    "results/${CURRENT_CASE_ID}/${name}.pid"
  )
  return 0
}

init_case() {
  local id="$1"
  CURRENT_CASE_ID="$id"
  CURRENT_CASE_DIR="${WS}/it/${RUN_ID}/results/${id}"
  mkdir -p "$CURRENT_CASE_DIR"
  CMD_STEP_SEQ=0
  CMD_STEP_SEQ_STR="00"
  CURRENT_ASSERTIONS=()
  CURRENT_EVIDENCE=()
  CLEANUP=()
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
  local errexit_set=0
  [[ $- == *e* ]] && errexit_set=1
  set +e
  "$@" > "$out_file" 2> "$err_file"
  rc=$?
  [[ $errexit_set -eq 1 ]] && set -e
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
  local errexit_set=0
  [[ $- == *e* ]] && errexit_set=1
  set +e
  "$@" > "$out_file" 2> "$err_file"
  rc=$?
  [[ $errexit_set -eq 1 ]] && set -e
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

# capture <var> <name> -- cmd...: runs cmd through run_cmd with ITLIB_RAW_DIR set to NN-name.raw/ (raw reads made by
# itlib.py), adds every raw file to the case evidence, then assigns stdout to <var>. A non-zero rc is returned.
capture() {
  local __var="$1" __name="$2"; shift 2
  [[ "${1:-}" == "--" ]] && shift
  local __seq
  printf -v __seq '%02d' $(( CMD_STEP_SEQ + 1 ))
  local __raw="${CURRENT_CASE_DIR}/${__seq}-${__name}.raw"
  mkdir -p "$__raw" || return $?
  local __rc=0
  run_cmd "$__name" -- env "ITLIB_RAW_DIR=${__raw}" "$@" || __rc=$?
  local __f
  for __f in "$__raw"/*; do
    [[ -e "$__f" ]] || continue
    CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${__seq}-${__name}.raw/${__f##*/}")
  done
  [[ $__rc -eq 0 ]] || return "$__rc"
  printf -v "$__var" '%s' "$(<"${CURRENT_CASE_DIR}/${__seq}-${__name}.out")"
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
    ev_json=$(printf '%s\n' "${CURRENT_EVIDENCE[@]}" | python3 -c '
import sys, json
evs = []
seen = set()
for line in sys.stdin:
    a = line.rstrip("\r\n")
    if a and a not in seen:
        seen.add(a)
        evs.append(a)
print(json.dumps(evs))
')
  fi

  local asserts_json="[]"
  if [[ ${#CURRENT_ASSERTIONS[@]} -gt 0 ]]; then
    asserts_json=$(printf '%s\n' "${CURRENT_ASSERTIONS[@]}" | python3 -c '
import sys, json
items = [json.loads(line) for line in sys.stdin if line.strip()]
print(json.dumps(items))
')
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
  local cfg_file="${6:-${WS}/agent.json}"
  local combined="${CURRENT_CASE_DIR}/${label}.log"
  local trace="${CURRENT_CASE_DIR}/${label}.drain.jsonl"
  : > "$combined"
  : > "$trace"
  CURRENT_EVIDENCE+=("results/${CURRENT_CASE_ID}/${label}.log" "results/${CURRENT_CASE_ID}/${label}.drain.jsonl")
  DRAIN_PASSES=0
  DRAIN_REMAINING=-1
  local i days remaining
  for (( i = 1; i <= max_passes; i++ )); do
    agent_json "${label}_pass_${i}" -- once --config "$cfg_file"
    cat "${CURRENT_CASE_DIR}/${CMD_STEP_SEQ_STR}-${label}_pass_${i}.out" >> "$combined"
    schedule_days_inst days "tiering-v1-d60" "$b_inst" "$k_hex"
    remaining=$(jq --argjson L "$last_day" '[.[] | select(. <= $L)] | length' <<< "$days")
    jq -cn --argjson pass "$i" --argjson days "$days" --argjson remaining "$remaining" \
      '{pass: $pass, days_after: $days, closed_remaining: $remaining}' >> "$trace"
    DRAIN_PASSES=$i
    DRAIN_REMAINING=$remaining
    if [[ "$remaining" -eq 0 ]]; then
      break
    fi
  done
  : "$DRAIN_PASSES" "$DRAIN_REMAINING"
}

start_transitiond_instance() {
  local dir="$1" json="$2"
  local t_bin="${CEPH_BUILD}/bin/rgw-tier-transitiond"
  if [[ ! -x "$t_bin" && -x "${WS}/bin/rgw-tier-transitiond" ]]; then
    t_bin="${WS}/bin/rgw-tier-transitiond"
  fi
  if [[ -L "$t_bin" ]]; then
    t_bin="$(readlink -f "$t_bin")"
  fi
  if [[ ! -x "$t_bin" ]]; then
    echo "transitiond binary not found at $t_bin" >&2
    return 1
  fi
  local sock
  sock=$(jq -r '.socket_path' "$json")
  rm -f "$sock"
  local pid_file="${dir}/transitiond.pid"
  local log_file="${dir}/transitiond.log"
  nohup "$t_bin" --config "$json" > "$log_file" 2>&1 &
  local pid=$!
  echo "$pid" > "$pid_file"
  register_cleanup "stop_transitiond_${pid}" -- stop_pid "$pid" "$t_bin"

  local i
  for (( i = 0; i < 60; i++ )); do
    if [[ -S "$sock" ]]; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "transitiond process $pid exited prematurely, log:" >&2
      cat "$log_file" >&2
      return 1
    fi
    sleep 0.5
  done
  echo "transitiond socket $sock did not appear within 30s" >&2
  return 1
}
