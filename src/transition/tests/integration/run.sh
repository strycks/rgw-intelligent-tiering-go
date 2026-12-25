#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# run.sh — Main test runner for rgw-tier-transition integration test harness.
#
# Responsibility: Dispatches integration test cases, enforces CLI validation,
# isolates runs via RUN_ID, and produces execution manifest.json per FIX_v4 §6.
# Inputs/Outputs: CLI arguments -> test case execution -> $IT_WS/evidence/<RUN_ID>/manifest.json.
# Ownership: Main integration test harness runner.
# What it does NOT do: Does not deploy or stop Ceph clusters.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export IT_RUNNER_PID=$$

# Source shared library
source "$SCRIPT_DIR/lib.sh"

# 1. Parse arguments: --list | [CASE_ID...]
if [ "${1:-}" = "--list" ]; then
  if [ "${IT_SELFTEST:-0}" = "1" ]; then
    source "$SCRIPT_DIR/selftest_cases.sh"
    for c in "${SELFTEST_CASES[@]}"; do
      echo "$c"
    done
  else
    REGISTRY_FILE="${IT_REGISTRY_FILE:-$SCRIPT_DIR/registry.txt}"
    if [ ! -f "$REGISTRY_FILE" ]; then
      echo "ERROR: registry file '$REGISTRY_FILE' not found" >&2
      exit 2
    fi
    cat "$REGISTRY_FILE"
  fi
  exit 0
fi

# 2. Select registry
ALL_CASES=()
if [ "${IT_SELFTEST:-0}" = "1" ]; then
  source "$SCRIPT_DIR/selftest_cases.sh"
  ALL_CASES=("${SELFTEST_CASES[@]}")
else
  REGISTRY_FILE="${IT_REGISTRY_FILE:-$SCRIPT_DIR/registry.txt}"
  if [ ! -f "$REGISTRY_FILE" ]; then
    echo "ERROR: registry file '$REGISTRY_FILE' not found" >&2
    exit 2
  fi
  mapfile -t ALL_CASES < "$REGISTRY_FILE"

  # Source all case modules
  for case_file in "$SCRIPT_DIR/cases/"*.sh; do
    [ -f "$case_file" ] && source "$case_file"
  done
fi

SELECTED_CASES=("$@")
if [ ${#SELECTED_CASES[@]} -eq 0 ]; then
  SELECTED_CASES=("${ALL_CASES[@]}")
fi

# 3. Validate IDs (before check_env, before mkdir, before creating RUN_ID)
declare -A seen_args
declare -A valid_cases_map
for ac in "${ALL_CASES[@]}"; do
  valid_cases_map["$ac"]=1
done

for c in "${SELECTED_CASES[@]}"; do
  if [ "$c" = "F17" ]; then
    echo "ERROR: F17 is an alias for T1; specify 'T1' instead" >&2
    exit 2
  fi
  if [ -n "${seen_args[$c]:-}" ]; then
    echo "ERROR: duplicate case ID '$c' specified" >&2
    exit 2
  fi
  seen_args["$c"]=1

  if [ -z "${valid_cases_map[$c]:-}" ]; then
    echo "ERROR: unknown test case ID '$c'" >&2
    exit 2
  fi
done

# 4. check_env (IT_SELFTEST=1: only bash/jq/python3/flock; no Ceph/S3 env, no aws/curl)
check_env

if [ "${IT_SELFTEST:-0}" != "1" ] && [ -z "${IT_SOURCE_REV:-}" ]; then
  echo "ERROR: IT_SOURCE_REV is required (format: <commit> dirty=<0|1> diff_sha256=<hash>)" >&2
  exit 2
fi

# 5. RUN_ID, mkdir evidence/run dirs, setup runner trap
export RUN_ID="${RUN_ID:-$(date +%Y%m%d_%H%M%S)_$RANDOM}"
export EVIDENCE_DIR="$IT_WS/evidence/$RUN_ID"
mkdir -p "$EVIDENCE_DIR" "$IT_WS/run/$RUN_ID"

STARTED_AT="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
RUNNER_INTERRUPTED=0
CURRENT_RUNNING_CASE=""
CURRENT_CASE_PID=""
CURRENT_TIMER_PID=""
EXEC_RESULTS_FILE="$EVIDENCE_DIR/.results_raw.jsonl"
: > "$EXEC_RESULTS_FILE"

declare -A executed_cases_map

compute_binaries_json() {
  local d_sha="missing"
  local th_sha="missing"
  local cli_sha="missing"
  local ramp_sha="missing"
  local help_sha="missing"
  local v2_sha="missing"
  local v2_th_sha="missing"

  [ -n "${DAEMON_BIN:-}" ] && [ -f "$DAEMON_BIN" ] && d_sha="$(sha256sum "$DAEMON_BIN" | cut -d' ' -f1)"
  [ -n "${DAEMON_TESTHOOKS_BIN:-}" ] && [ -f "$DAEMON_TESTHOOKS_BIN" ] && th_sha="$(sha256sum "$DAEMON_TESTHOOKS_BIN" | cut -d' ' -f1)"
  [ -n "${CLI_BIN:-}" ] && [ -f "$CLI_BIN" ] && cli_sha="$(sha256sum "$CLI_BIN" | cut -d' ' -f1)"
  [ -n "${RAMP_BIN:-}" ] && [ -f "$RAMP_BIN" ] && ramp_sha="$(sha256sum "$RAMP_BIN" | cut -d' ' -f1)"
  [ -n "${HELPER_BIN:-}" ] && [ -f "$HELPER_BIN" ] && help_sha="$(sha256sum "$HELPER_BIN" | cut -d' ' -f1)"

  local ws_dir="${IT_WS:-/tmp}"
  [ -f "$ws_dir/rgw-tier-transitiond.v2" ] && v2_sha="$(sha256sum "$ws_dir/rgw-tier-transitiond.v2" | cut -d' ' -f1)"
  [ -f "$ws_dir/rgw-tier-transitiond-testhooks.v2" ] && v2_th_sha="$(sha256sum "$ws_dir/rgw-tier-transitiond-testhooks.v2" | cut -d' ' -f1)"

  local obj
  obj="$(jq -n \
    --arg d "$d_sha" \
    --arg th "$th_sha" \
    --arg cli "$cli_sha" \
    --arg ramp "$ramp_sha" \
    --arg help "$help_sha" \
    '{
      "rgw-tier-transitiond": $d,
      "rgw-tier-transitiond-testhooks": $th,
      "rgw-tier-transition-cli": $cli,
      "rgw-tier-transition-ramp": $ramp,
      "rgw-tier-helper-smoke": $help
    }')"

  if [ "$v2_sha" != "missing" ]; then
    obj="$(echo "$obj" | jq --arg s "$v2_sha" '.["rgw-tier-transitiond.v2"] = $s')"
  fi
  if [ "$v2_th_sha" != "missing" ]; then
    obj="$(echo "$obj" | jq --arg s "$v2_th_sha" '.["rgw-tier-transitiond-testhooks.v2"] = $s')"
  fi
  echo "$obj"
}

compute_harness_json() {
  local obj
  obj="$(jq -n '{}')"
  for f in run.sh lib.sh log_poll.py report.sh registry.txt vstart_bluestore.sh; do
    if [ -f "$SCRIPT_DIR/$f" ]; then
      local h
      h="$(sha256sum "$SCRIPT_DIR/$f" | cut -d' ' -f1)"
      obj="$(echo "$obj" | jq --arg k "$f" --arg v "$h" '.[$k] = $v')"
    fi
  done
  for f in "$SCRIPT_DIR/cases/"*.sh; do
    if [ -f "$f" ]; then
      local b
      b="cases/$(basename "$f")"
      local h
      h="$(sha256sum "$f" | cut -d' ' -f1)"
      obj="$(echo "$obj" | jq --arg k "$b" --arg v "$h" '.[$k] = $v')"
    fi
  done
  echo "$obj"
}

write_manifest() {
  local exit_code="$1"
  local ended_at
  ended_at="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"

  local results_json="[]"
  if [ -f "$EXEC_RESULTS_FILE" ]; then
    results_json="$(jq -s '.' "$EXEC_RESULTS_FILE" 2>/dev/null || echo "[]")"
  fi

  local not_executed_json="[]"
  for sc in "${SELECTED_CASES[@]}"; do
    if [ -z "${executed_cases_map[$sc]:-}" ]; then
      not_executed_json="$(echo "$not_executed_json" | jq --arg c "$sc" '. + [$c]')"
    fi
  done

  local p_cnt=0 f_cnt=0 e_cnt=0 i_cnt=0 n_cnt=0
  if [ "$results_json" != "[]" ]; then
    p_cnt="$(echo "$results_json" | jq '[.[] | select(.status == "PASS")] | length')"
    f_cnt="$(echo "$results_json" | jq '[.[] | select(.status == "FAIL")] | length')"
    e_cnt="$(echo "$results_json" | jq '[.[] | select(.status == "ERROR")] | length')"
    i_cnt="$(echo "$results_json" | jq '[.[] | select(.status == "INCONCLUSIVE")] | length')"
    n_cnt="$(echo "$results_json" | jq '[.[] | select(.status == "NOT_RUN")] | length')"
  fi

  local summary_json
  summary_json="$(jq -n \
    --argjson total "${#SELECTED_CASES[@]}" \
    --argjson passed "$p_cnt" \
    --argjson failed "$f_cnt" \
    --argjson error "$e_cnt" \
    --argjson inconclusive "$i_cnt" \
    --argjson not_run "$n_cnt" \
    '{total: $total, passed: $passed, failed: $failed, error: $error, inconclusive: $inconclusive, not_run: $not_run}')"

  local binaries_json
  binaries_json="$(compute_binaries_json)"
  local harness_json
  harness_json="$(compute_harness_json)"

  local manifest_timeout="${IT_MANIFEST_CMD_TIMEOUT_S:-30}"
  local ceph_ver="unknown"
  if [ -n "${CEPH_BIN:-}" ] && [ -x "$CEPH_BIN/ceph" ]; then
    local cv_rc=0
    ceph_ver="$(timeout "$manifest_timeout" "$CEPH_BIN/ceph" --version 2>/dev/null)" || cv_rc=$?
    if [ $cv_rc -ne 0 ] || [ -z "$ceph_ver" ]; then
      ceph_ver="unknown($cv_rc)"
    fi
  fi

  local objectstore="unknown"
  if [ -n "${CEPH_BIN:-}" ] && [ -x "$CEPH_BIN/ceph" ] && [ -n "${CEPH_CONF:-}" ]; then
    local os_rc=0
    local os_out=""
    os_out="$(timeout "$manifest_timeout" "$CEPH_BIN/ceph" -c "$CEPH_CONF" osd metadata 0 2>/dev/null)" || os_rc=$?
    if [ $os_rc -eq 0 ]; then
      objectstore="$(echo "$os_out" | jq -r .osd_objectstore 2>/dev/null || echo "unknown")"
    else
      objectstore="unknown($os_rc)"
    fi
  fi

  local scratch_device="none"
  if timeout 10 findmnt /scratch >/dev/null 2>&1; then
    scratch_device="$(timeout 10 findmnt -n -o SOURCE,FSTYPE /scratch 2>/dev/null || echo "/scratch")"
  elif [ -b "/dev/sdX" ]; then
    scratch_device="$(timeout 10 lsblk -n -o NAME,SIZE,FSTYPE,MOUNTPOINT /dev/sdX 2>/dev/null | tr -s ' ' || echo "/dev/sdX")"
  fi

  local manifest_file="$EVIDENCE_DIR/manifest.json"
  jq -n \
    --arg run_id "$RUN_ID" \
    --arg started_at "$STARTED_AT" \
    --arg ended_at "$ended_at" \
    --arg source_revision "${IT_SOURCE_REV:-unknown}" \
    --arg ceph_version "$ceph_ver" \
    --arg objectstore "$objectstore" \
    --arg scratch_device "$scratch_device" \
    --argjson runner_exit_code "$exit_code" \
    --argjson results "$results_json" \
    --argjson not_executed "$not_executed_json" \
    --argjson summary "$summary_json" \
    --argjson binaries "$binaries_json" \
    --argjson harness "$harness_json" \
    '{
      run_id: $run_id,
      started_at: $started_at,
      ended_at: $ended_at,
      source_revision: $source_revision,
      ceph_version: $ceph_version,
      objectstore: $objectstore,
      scratch_device: $scratch_device,
      runner_exit_code: $runner_exit_code,
      summary: $summary,
      results: $results,
      not_executed: $not_executed,
      binaries: $binaries,
      harness: $harness
    }' > "$manifest_file"
}

runner_handle_signal() {
  local sig="$1"
  RUNNER_INTERRUPTED=1
  trap - INT TERM EXIT
  echo -e "\nRunner received $sig; stopping..." >&2

  if [ -n "$CURRENT_RUNNING_CASE" ] && [ -n "$CURRENT_CASE_PID" ]; then
    local cid="$CURRENT_RUNNING_CASE"
    local cdir="$EVIDENCE_DIR/$cid"
    mkdir -p "$cdir"

    kill -TERM "$CURRENT_CASE_PID" 2>/dev/null || true
    sleep 0.2
    kill -KILL "$CURRENT_CASE_PID" 2>/dev/null || true
    wait "$CURRENT_CASE_PID" 2>/dev/null || true

    if [ -n "${CURRENT_TIMER_PID:-}" ]; then
      pkill -P "$CURRENT_TIMER_PID" 2>/dev/null || true
      kill -KILL "$CURRENT_TIMER_PID" 2>/dev/null || true
      wait "$CURRENT_TIMER_PID" 2>/dev/null || true
      CURRENT_TIMER_PID=""
    fi

    local clean_rc=0
    cleanup_case "$cid" || clean_rc=$?

    local err_reason="signal"
    if [ $clean_rc -ne 0 ]; then
      err_reason="cleanup_failed"
    fi
    echo "ERROR" > "$cdir/status"
    echo "$err_reason" > "$cdir/error_reason"
    echo "Interrupted by $sig" >> "$cdir/error.txt"

    local ended
    ended="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
    jq -n \
      --arg id "$cid" \
      --arg status "ERROR" \
      --arg error_reason "$err_reason" \
      --arg started "$STARTED_AT" \
      --arg ended "$ended" \
      --arg ev "cases/$cid" \
      '{id: $id, status: $status, error_reason: $error_reason, started_at: $started, ended_at: $ended, evidence_dir: $ev}' >> "$EXEC_RESULTS_FILE"
    executed_cases_map["$cid"]=1
  fi

  write_manifest 1
  exit 1
}

runner_exit_handler() {
  local exit_code=$?
  trap - EXIT
  write_manifest "$exit_code"
  exit "$exit_code"
}

trap 'runner_handle_signal SIGINT' INT
trap 'runner_handle_signal SIGTERM' TERM
trap 'runner_exit_handler' EXIT

passed_count=0
failed_count=0
error_count=0
inconclusive_count=0
not_run_count=0

# 6. Execute selected cases
for c in "${SELECTED_CASES[@]}"; do
  CURRENT_RUNNING_CASE="$c"
  case_start_time="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
  echo "=== [RUNNER] Running case: $c ==="

  cdir="$EVIDENCE_DIR/$c"
  mkdir -p "$cdir"
  rd="${IT_WS:-/tmp}/run/${RUN_ID:-default}/cases/$c"
  mkdir -p "$rd"

  # Run case in background subshell with setsid per FIX_v5 §6.3
  case_begin "$c"
  setsid bash -c '
    set -Eeuo pipefail
    cid="$1"
    cdir="$2"
    rd="$3"
    sdir="$4"
    source "$sdir/lib.sh"
    if [ "${IT_SELFTEST:-0}" = "1" ]; then
      source "$sdir/selftest_cases.sh"
    else
      for cf in "$sdir/cases/"*.sh; do
        [ -f "$cf" ] && source "$cf"
      done
    fi
    echo "$$" > "$rd/pgid"
    trap '\''code=$?; echo "exit=$code cmd=$BASH_COMMAND line=$LINENO" > "'"$cdir/error.txt"'"; exit $code'\'' ERR
    trap '\''exit 143'\'' TERM
    trap '\''exit 130'\'' INT
    "case_$cid"
    case_end
  ' _ "$c" "$cdir" "$rd" "$SCRIPT_DIR" &
  CURRENT_CASE_PID=$!
  echo "$CURRENT_CASE_PID" > "$rd/pgid"

  # Timeout handler
  timeout_s="${IT_CASE_TIMEOUT_S:-3600}"
  (
    sleep "$timeout_s"
    if kill -0 "$CURRENT_CASE_PID" 2>/dev/null; then
      echo "timeout" > "$cdir/timeout.flag"
      kill -TERM -"$CURRENT_CASE_PID" 2>/dev/null || true
      sleep 2
      kill -KILL -"$CURRENT_CASE_PID" 2>/dev/null || true
    fi
  ) </dev/null >/dev/null 2>&1 &
  timer_pid=$!
  CURRENT_TIMER_PID=$timer_pid

  sub_rc=0
  wait "$CURRENT_CASE_PID" || sub_rc=$?

  pkill -P "$timer_pid" 2>/dev/null || true
  kill -KILL "$timer_pid" 2>/dev/null || true
  wait "$timer_pid" 2>/dev/null || true
  CURRENT_TIMER_PID=""

  case_end_time="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
  CURRENT_CASE_PID=""
  executed_cases_map["$c"]=1

  # Status evaluation per §6.2
  case_status="ERROR"
  error_reason=""

  if [ -f "$cdir/timeout.flag" ]; then
    case_status="ERROR"
    error_reason="timeout"
    echo "ERROR" > "$cdir/status"
  elif [ $sub_rc -ne 0 ]; then
    case_status="ERROR"
    if [ -f "$cdir/error_reason" ] && [ -s "$cdir/error_reason" ]; then
      error_reason="$(cat "$cdir/error_reason")"
    elif [ -f "$cdir/error.txt" ]; then
      error_reason="$(head -n1 "$cdir/error.txt")"
    else
      error_reason="exit_$sub_rc"
    fi
    echo "ERROR" > "$cdir/status"
    echo "$error_reason" > "$cdir/error_reason"
  else
    if [ -f "$cdir/status" ]; then
      case_status="$(cat "$cdir/status")"
      if [ "$case_status" = "UNSET" ] || [ -z "$case_status" ]; then
        case_status="ERROR"
        error_reason="no_status"
        echo "ERROR" > "$cdir/status"
        echo "no_status" > "$cdir/error_reason"
      elif [ "$case_status" = "ERROR" ]; then
        if [ -f "$cdir/error_reason" ]; then
          error_reason="$(cat "$cdir/error_reason")"
        else
          error_reason="no_status"
          echo "no_status" > "$cdir/error_reason"
        fi
      fi
    else
      case_status="ERROR"
      error_reason="no_status"
      echo "ERROR" > "$cdir/status"
      echo "no_status" > "$cdir/error_reason"
    fi
  fi

  # Run cleanup
  clean_rc=0
  cleanup_case "$c" || clean_rc=$?
  if [ $clean_rc -ne 0 ]; then
    case_status="ERROR"
    error_reason="cleanup_failed"
    echo "ERROR" > "$cdir/status"
  fi

  # Update counts
  case "$case_status" in
    PASS) passed_count=$((passed_count + 1)) ;;
    FAIL) failed_count=$((failed_count + 1)) ;;
    ERROR) error_count=$((error_count + 1)) ;;
    INCONCLUSIVE) inconclusive_count=$((inconclusive_count + 1)) ;;
    NOT_RUN) not_run_count=$((not_run_count + 1)) ;;
    *) error_count=$((error_count + 1)) ;;
  esac

  echo "=== [RUNNER] Case $c finished -> $case_status ${error_reason:+(reason: $error_reason)} ==="

  # Record raw result
  jq -n \
    --arg id "$c" \
    --arg status "$case_status" \
    --arg error_reason "$error_reason" \
    --arg started "$case_start_time" \
    --arg ended "$case_end_time" \
    --arg ev "cases/$c" \
    '{id: $id, status: $status, error_reason: $error_reason, started_at: $started, ended_at: $ended, evidence_dir: $ev}' >> "$EXEC_RESULTS_FILE"
done

CURRENT_RUNNING_CASE=""

# 7. Manifest and Summary
final_exit=0
if [ $failed_count -gt 0 ] || [ $error_count -gt 0 ]; then
  final_exit=1
elif [ $inconclusive_count -gt 0 ] || [ $not_run_count -gt 0 ]; then
  final_exit=3
fi

write_manifest "$final_exit"

echo "=========================================================="
echo " Integration Harness Execution Summary"
echo " Run ID       : $RUN_ID"
echo " Total Cases  : ${#SELECTED_CASES[@]}"
echo " PASS         : $passed_count"
echo " FAIL         : $failed_count"
echo " ERROR        : $error_count"
echo " INCONCLUSIVE : $inconclusive_count"
echo " NOT_RUN      : $not_run_count"
echo " Exit Code    : $final_exit"
echo " Manifest     : $EVIDENCE_DIR/manifest.json"
echo "=========================================================="

exit "$final_exit"
