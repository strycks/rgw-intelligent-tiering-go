#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# lib.sh — Common helpers for rgw-tier-transition integration test harness.
#
# Responsibility: Provides daemon lifecycle, resource tracking, S3 operations,
# assertions, hook controls, and deterministic cleanup per FIX_v4 §6.
# Inputs/Outputs: Environment variables -> test artifacts under $IT_WS/evidence/<RUN_ID>/<case>/.
# Ownership: Shared library for run.sh, selftest.sh, and case modules.
# What it does NOT do: Does not run test cases directly or start Ceph clusters.

set -euo pipefail

# Invariant comment: AWS credentials must not be logged or committed.
export AWS_DEFAULT_REGION="us-east-1"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Global counters per case execution
PASS_COUNT=0
FAIL_COUNT=0
INCONCLUSIVE_REASON=""
NOT_RUN_REASON=""
CASE_STATUS="UNSET"
CURRENT_DAEMON_INVOCATION="main"

# Per-case run directory
case_run_dir() {
  local rd="${IT_WS:-/tmp}/run/${RUN_ID:-default}/cases/${CASE_ID:-unnamed}"
  mkdir -p "$rd"
  echo "$rd"
}

# Per-case atomic sequence generator per FIX_v5 §6.4
next_seq() {
  local rd
  rd="$(case_run_dir)"
  local seq_file="$rd/seq"
  local lock_file="$rd/seq.lock"
  (
    flock -x 200
    local n=1
    if [ -f "$seq_file" ]; then
      n="$(cat "$seq_file" 2>/dev/null || echo 0)"
      n=$((n + 1))
    fi
    echo "$n" > "$seq_file"
    printf "%04d\n" "$n"
  ) 200>"$lock_file"
}

# Resource registration per case
register_daemon_pid() {
  local pid="$1"
  echo "$pid" >> "$(case_run_dir)/daemon_pids"
}

unregister_daemon_pid() {
  local pid="$1"
  local f="$(case_run_dir)/daemon_pids"
  if [ -f "$f" ]; then
    sed -i "/^$pid$/d" "$f" 2>/dev/null || true
  fi
}

register_bg_pid() {
  local pid="$1"
  echo "$pid" >> "$(case_run_dir)/bg_pids"
}

unregister_bg_pid() {
  local pid="$1"
  local f="$(case_run_dir)/bg_pids"
  if [ -f "$f" ]; then
    sed -i "/^$pid$/d" "$f" 2>/dev/null || true
  fi
}

register_stopped_pid() {
  local pid="$1"
  echo "$pid" >> "$(case_run_dir)/stopped_pids"
}

unregister_stopped_pid() {
  local pid="$1"
  local f="$(case_run_dir)/stopped_pids"
  if [ -f "$f" ]; then
    sed -i "/^$pid$/d" "$f" 2>/dev/null || true
  fi
}

register_armed_hook() {
  local dir="$1"
  local name="$2"
  echo "$dir $name" >> "$(case_run_dir)/armed_hooks"
}

register_owned_bucket() {
  local b="$1"
  echo "$b" >> "$(case_run_dir)/owned_buckets"
}

unregister_owned_bucket() {
  local b="$1"
  local f="$(case_run_dir)/owned_buckets"
  if [ -f "$f" ]; then
    sed -i "/^$b$/d" "$f" 2>/dev/null || true
  fi
}

# Environment validation per FIX_v4 §6.1
check_env() {
  export COLD_CLASS="${COLD_CLASS:-COLD}"
  export PLACEMENT_ID="${PLACEMENT_ID:-default-placement}"
  export COLD_POOL="${COLD_POOL:-default.rgw.buckets.cold}"
  export IT_SOURCE_REV="${IT_SOURCE_REV:-unknown}"
  export HELPER_BIN="${HELPER_BIN:-}"

  if [ "${IT_SELFTEST:-0}" = "1" ]; then
    for cmd in bash jq python3 flock; do
      if ! command -v "$cmd" >/dev/null 2>&1; then
        echo "ERROR: required command '$cmd' is missing for selftest" >&2
        exit 2
      fi
    done
    export IT_WS="${IT_WS:-/tmp/it_selftest_ws}"
    return 0
  fi

  for cmd in bash jq aws python3 flock curl; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
      echo "ERROR: required command '$cmd' is not installed or not in PATH" >&2
      exit 2
    fi
  done

  local required_vars=(
    IT_WS
    CEPH_BIN
    CEPH_CONF
    DAEMON_KEYRING
    DAEMON_ID
    DAEMON_BIN
    DAEMON_TESTHOOKS_BIN
    CLI_BIN
    RAMP_BIN
    S3_ENDPOINT
    AWS_ACCESS_KEY_ID
    AWS_SECRET_ACCESS_KEY
  )
  for v in "${required_vars[@]}"; do
    if [ -z "${!v:-}" ]; then
      echo "ERROR: required environment variable '$v' is not set" >&2
      exit 2
    fi
  done
}

# Command helpers with atomic sequence and evidence recording per FIX_v5 §6.4
s3() {
  local seq_str
  seq_str="$(next_seq)"
  local op="${1:-op}"

  local args=()
  local tmp_body=""
  for arg in "$@"; do
    if [ "$arg" = "/dev/stdin" ]; then
      tmp_body="$(mktemp "${IT_WS:-/tmp}/s3body.XXXXXX")"
      cat > "$tmp_body"
      args+=("$tmp_body")
    else
      args+=("$arg")
    fi
  done

  local safe_op
  safe_op="$(echo "$op" | tr ' /' '--' | tr -cd 'a-zA-Z0-9_-')"
  [ -z "$safe_op" ] && safe_op="op"

  local cmd_record="aws --endpoint-url ${S3_ENDPOINT:-http://localhost:8000} s3api ${args[*]}"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local s3_dir="$base_dir/s3"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$s3_dir" "$cmd_dir"

  local cmd_file="$cmd_dir/${seq_str}-${safe_op}.cmd"
  local out_file="$cmd_dir/${seq_str}-${safe_op}.out"
  local err_file="$cmd_dir/${seq_str}-${safe_op}.err"
  local rc_file="$cmd_dir/${seq_str}-${safe_op}.rc"

  echo "$cmd_record" > "$cmd_file"

  local rc=0
  if [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_STUB_AWS:-0}" != "1" ] && ! command -v aws >/dev/null 2>&1; then
    : > "$out_file"
    : > "$err_file"
    echo 0 > "$rc_file"
  else
    if [ -n "${S3_TIMEOUT:-}" ]; then
      timeout "$S3_TIMEOUT" aws --endpoint-url "${S3_ENDPOINT:-http://localhost:8000}" s3api "${args[@]}" > "$out_file" 2> "$err_file" || rc=$?
    else
      aws --endpoint-url "${S3_ENDPOINT:-http://localhost:8000}" s3api "${args[@]}" > "$out_file" 2> "$err_file" || rc=$?
    fi
    echo "$rc" > "$rc_file"
  fi

  cp "$cmd_file" "$s3_dir/${seq_str}-${safe_op}.cmd" 2>/dev/null || true
  cp "$out_file" "$s3_dir/${seq_str}-${safe_op}.out" 2>/dev/null || true
  cp "$out_file" "$s3_dir/${seq_str}-${safe_op}.json" 2>/dev/null || true
  cp "$err_file" "$s3_dir/${seq_str}-${safe_op}.err" 2>/dev/null || true
  echo "$rc" > "$s3_dir/${seq_str}-${safe_op}.rc"

  if [ -n "$tmp_body" ]; then
    rm -f "$tmp_body"
  fi

  if [ -f "$base_dir/commands.txt" ] || [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$seq_str [rc=$rc] $cmd_record" >> "$base_dir/commands.txt"
  fi

  if [ -f "$out_file" ]; then
    cat "$out_file"
  fi
  if [ -f "$err_file" ] && [ -s "$err_file" ]; then
    cat "$err_file" >&2
  fi
  return "$rc"
}

record_cmd() {
  local op="$1"
  shift
  if [ "${1:-}" = "--" ]; then
    shift
  fi

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$cmd_dir"

  local seq_str
  seq_str="$(next_seq)"
  local safe_op
  safe_op="$(echo "$op" | tr ' /' '--' | tr -cd 'a-zA-Z0-9_-')"
  [ -z "$safe_op" ] && safe_op="cmd"

  local cmd_file="$cmd_dir/${seq_str}-${safe_op}.cmd"
  local out_file="$cmd_dir/${seq_str}-${safe_op}.out"
  local err_file="$cmd_dir/${seq_str}-${safe_op}.err"
  local rc_file="$cmd_dir/${seq_str}-${safe_op}.rc"

  local cmd_record="$*"
  echo "$cmd_record" > "$cmd_file"

  local rc=0
  "$@" > "$out_file" 2> "$err_file" || rc=$?
  echo "$rc" > "$rc_file"

  if [ -f "$base_dir/commands.txt" ] || [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$seq_str [rc=$rc] $cmd_record" >> "$base_dir/commands.txt"
  fi

  return "$rc"
}

radmin() {
  local seq_str
  seq_str="$(next_seq)"
  local op="radmin"
  if [ "$#" -ge 2 ]; then
    op="${1}-${2}"
  elif [ "$#" -ge 1 ]; then
    op="${1}"
  fi
  local safe_op
  safe_op="$(echo "$op" | tr ' /' '--' | tr -cd 'a-zA-Z0-9_-')"
  [ -z "$safe_op" ] && safe_op="radmin"

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$cmd_dir"

  local cmd_file="$cmd_dir/${seq_str}-${safe_op}.cmd"
  local out_file="$cmd_dir/${seq_str}-${safe_op}.out"
  local err_file="$cmd_dir/${seq_str}-${safe_op}.err"
  local rc_file="$cmd_dir/${seq_str}-${safe_op}.rc"

  local bin="${CEPH_BIN:-/usr/bin}/radosgw-admin"
  if [ ! -x "$bin" ] && command -v radosgw-admin >/dev/null 2>&1; then
    bin="radosgw-admin"
  fi

  local cmd_record="$bin --conf ${CEPH_CONF:-/etc/ceph/ceph.conf} $*"
  echo "$cmd_record" > "$cmd_file"

  local rc=0
  if [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_STUB_CEPH:-0}" != "1" ] && ! command -v "$bin" >/dev/null 2>&1; then
    : > "$out_file"
    : > "$err_file"
    echo 0 > "$rc_file"
  else
    "$bin" --conf "${CEPH_CONF:-/etc/ceph/ceph.conf}" "$@" > "$out_file" 2> "$err_file" || rc=$?
    echo "$rc" > "$rc_file"
  fi

  if [ -f "$base_dir/commands.txt" ] || [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$seq_str [rc=$rc] $cmd_record" >> "$base_dir/commands.txt"
  fi

  if [ -f "$out_file" ]; then
    cat "$out_file"
  fi
  if [ -f "$err_file" ]; then
    cat "$err_file" >&2
  fi
  return "$rc"
}

rados_tool() {
  local seq_str
  seq_str="$(next_seq)"
  local op="rados"
  for arg in "$@"; do
    if [[ "$arg" =~ ^(ls|stat|rm|get|put|cp)$ ]]; then
      op="rados-$arg"
      break
    fi
  done
  local safe_op
  safe_op="$(echo "$op" | tr ' /' '--' | tr -cd 'a-zA-Z0-9_-')"
  [ -z "$safe_op" ] && safe_op="rados"

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$cmd_dir"

  local cmd_file="$cmd_dir/${seq_str}-${safe_op}.cmd"
  local out_file="$cmd_dir/${seq_str}-${safe_op}.out"
  local err_file="$cmd_dir/${seq_str}-${safe_op}.err"
  local rc_file="$cmd_dir/${seq_str}-${safe_op}.rc"

  local bin="${CEPH_BIN:-/usr/bin}/rados"
  if [ ! -x "$bin" ] && command -v rados >/dev/null 2>&1; then
    bin="rados"
  fi

  local cmd_record="$bin --conf ${CEPH_CONF:-/etc/ceph/ceph.conf} $*"
  echo "$cmd_record" > "$cmd_file"

  local rc=0
  if [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_STUB_CEPH:-0}" != "1" ] && ! command -v "$bin" >/dev/null 2>&1; then
    : > "$out_file"
    : > "$err_file"
    echo 0 > "$rc_file"
  else
    "$bin" --conf "${CEPH_CONF:-/etc/ceph/ceph.conf}" "$@" > "$out_file" 2> "$err_file" || rc=$?
    echo "$rc" > "$rc_file"
  fi

  if [ -f "$base_dir/commands.txt" ] || [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$seq_str [rc=$rc] $cmd_record" >> "$base_dir/commands.txt"
  fi

  if [ -f "$out_file" ]; then
    cat "$out_file"
  fi
  if [ -f "$err_file" ]; then
    cat "$err_file" >&2
  fi
  return "$rc"
}

ceph_tool() {
  local seq_str
  seq_str="$(next_seq)"
  local op="ceph"
  for arg in "$@"; do
    if [[ "$arg" =~ ^(status|health|config|daemon|admin-daemon)$ ]]; then
      op="ceph-$arg"
      break
    fi
  done
  local safe_op
  safe_op="$(echo "$op" | tr ' /' '--' | tr -cd 'a-zA-Z0-9_-')"
  [ -z "$safe_op" ] && safe_op="ceph"

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$cmd_dir"

  local cmd_file="$cmd_dir/${seq_str}-${safe_op}.cmd"
  local out_file="$cmd_dir/${seq_str}-${safe_op}.out"
  local err_file="$cmd_dir/${seq_str}-${safe_op}.err"
  local rc_file="$cmd_dir/${seq_str}-${safe_op}.rc"

  local bin="${CEPH_BIN:-/usr/bin}/ceph"
  if [ ! -x "$bin" ] && command -v ceph >/dev/null 2>&1; then
    bin="ceph"
  fi

  local cmd_record="$bin --conf ${CEPH_CONF:-/etc/ceph/ceph.conf} $*"
  echo "$cmd_record" > "$cmd_file"

  local rc=0
  if [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_STUB_CEPH:-0}" != "1" ] && ! command -v "$bin" >/dev/null 2>&1; then
    : > "$out_file"
    : > "$err_file"
    echo 0 > "$rc_file"
  else
    "$bin" --conf "${CEPH_CONF:-/etc/ceph/ceph.conf}" "$@" > "$out_file" 2> "$err_file" || rc=$?
    echo "$rc" > "$rc_file"
  fi

  if [ -f "$base_dir/commands.txt" ] || [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$seq_str [rc=$rc] $cmd_record" >> "$base_dir/commands.txt"
  fi

  if [ -f "$out_file" ]; then
    cat "$out_file"
  fi
  if [ -f "$err_file" ]; then
    cat "$err_file" >&2
  fi
  return "$rc"
}

# Config generator
it_config() {
  local out_path="$1"
  shift

  local rd
  rd="$(case_run_dir)"
  local sock_path="$rd/transition.sock"
  local lock_path="$rd/transition.lock"
  local asok_path="$rd/transition.asok"

  local jq_expr="
    .socket_path = \"$sock_path\" |
    .lock_path = \"$lock_path\" |
    .admin_socket_path = \"$asok_path\" |
    .ceph_conf = \"${CEPH_CONF:-/etc/ceph/ceph.conf}\" |
    .ceph_identity = \"${DAEMON_ID:-client.admin}\" |
    .keyring_path = \"${DAEMON_KEYRING:-/etc/ceph/ceph.client.admin.keyring}\" |
    .allowed_placement_ids = [\"${PLACEMENT_ID:-default-placement}\"] |
    .allowed_storage_classes = [\"STANDARD\", \"${COLD_CLASS:-COLD}\"]
  "

  while [ $# -gt 0 ]; do
    local kv="$1"
    shift
    local k="${kv%%=*}"
    local v="${kv#*=}"
    if [[ "$v" =~ ^[0-9]+$ ]]; then
      jq_expr="$jq_expr | .$k = $v"
    elif [[ "$v" == "true" || "$v" == "false" ]]; then
      jq_expr="$jq_expr | .$k = $v"
    elif [[ "$v" =~ ^\[.*\]$ ]]; then
      jq_expr="$jq_expr | .$k = $v"
    else
      jq_expr="$jq_expr | .$k = \"$v\""
    fi
  done

  local template="/work/rgw-tier-transition/config.vstart.json"
  if [ ! -f "$template" ]; then
    template="$(dirname "${BASH_SOURCE[0]}")/../../config.vstart.json"
  fi
  if [ -f "$template" ]; then
    jq "$jq_expr" "$template" > "$out_path"
  else
    echo "{}" | jq "$jq_expr" > "$out_path"
  fi
}

DAEMON_PID=""

daemon_start() {
  local use_fifo=0
  local label=""

  while [ $# -gt 0 ]; do
    case "$1" in
      --stdout-fifo)
        use_fifo=1
        shift
        ;;
      --label)
        label="$2"
        shift 2
        ;;
      *)
        break
        ;;
    esac
  done

  local bin="$1"
  local cfg="$2"
  shift 2

  if [ -z "$label" ] && [ $# -gt 0 ]; then
    label="$1"
    shift
  fi
  if [ -z "$label" ]; then
    label="main"
  fi

  local rd
  rd="$(case_run_dir)"
  local lock_file="$rd/transition.lock"
  local pdir="$rd/pause"
  mkdir -p "$pdir"

  # V4-02: Do NOT rm socket, lock, asok.
  # Before start: check flock
  if ! flock -n "$lock_file" true 2>/dev/null; then
    echo "ERROR: lock $lock_file is currently held by another process" >&2
    return 1
  fi

  # Atomic invocation sequence per case
  local inv_seq_file="$rd/daemon_inv_seq"
  local inv_lock_file="$rd/daemon_inv_seq.lock"
  local inv_num=1
  (
    flock -x 200
    if [ -f "$inv_seq_file" ]; then
      inv_num="$(cat "$inv_seq_file" 2>/dev/null || echo 0)"
      inv_num=$((inv_num + 1))
    fi
    echo "$inv_num" > "$inv_seq_file"
  ) 200>"$inv_lock_file"
  local inv_num_str
  inv_num_str="$(cat "$inv_seq_file" 2>/dev/null | xargs printf "%02d" || printf "%02d" "$inv_num")"

  local inv_name="${inv_num_str}-${label}"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local inv_dir="$base_dir/daemon/$inv_name"
  mkdir -p "$inv_dir"

  export CURRENT_DAEMON_INVOCATION="$label"
  export CURRENT_DAEMON_INV_ID="$inv_name"
  export CURRENT_DAEMON_INV_DIR="$inv_dir"
  echo "$inv_dir" > "$rd/last_inv_dir"

  if [ -f "$cfg" ]; then
    cp "$cfg" "$inv_dir/config.json"
  fi

  local out_file="$inv_dir/stdout"
  local err_file="$inv_dir/stderr"

  local launcher_pid=""
  if [ "$use_fifo" -eq 1 ]; then
    local fifo_path="$inv_dir/stdout.fifo"
    rm -f "$fifo_path"
    mkfifo "$fifo_path"
    cat "$fifo_path" > "$out_file" &
    local reader_pid=$!
    register_bg_pid "$reader_pid"
    echo "$reader_pid" > "$inv_dir/fifo_reader.pid"

    (
      exec >"$fifo_path" 2>"$err_file"
      RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR="$pdir" "$bin" --config "$cfg" &
      dpid=$!
      echo "$dpid" > "$inv_dir/pid"
      rc=0; wait "$dpid" 2>/dev/null || rc=$?
      echo "$rc" > "$inv_dir/exit_code.tmp" && mv "$inv_dir/exit_code.tmp" "$inv_dir/exit_code"
    ) &
    launcher_pid=$!
  else
    (
      RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR="$pdir" "$@" "$bin" --config "$cfg" > "$out_file" 2> "$err_file" &
      dpid=$!
      echo "$dpid" > "$inv_dir/pid"
      rc=0; wait "$dpid" 2>/dev/null || rc=$?
      echo "$rc" > "$inv_dir/exit_code.tmp" && mv "$inv_dir/exit_code.tmp" "$inv_dir/exit_code"
    ) &
    launcher_pid=$!
  fi

  local waited_pid=0
  while [ ! -s "$inv_dir/pid" ] && [ $waited_pid -lt 50 ]; do
    sleep 0.1
    waited_pid=$((waited_pid + 1))
  done
  if [ ! -s "$inv_dir/pid" ]; then
    echo "ERROR: daemon launcher failed to record daemon PID" >&2
    kill -9 "$launcher_pid" 2>/dev/null || true
    return 1
  fi
  DAEMON_PID="$(cat "$inv_dir/pid")"
  register_daemon_pid "$DAEMON_PID"
  register_bg_pid "$launcher_pid"
  printf "%s\t%s\t%s\t%s\n" "$DAEMON_PID" "$launcher_pid" "$inv_name" "$inv_dir" >> "$rd/daemons.tsv"

  if [ "$use_fifo" -eq 1 ]; then
    sleep 0.1
    local fd1_target
    fd1_target="$(readlink "/proc/$DAEMON_PID/fd/1" 2>/dev/null || echo "")"
    if [ -z "$fd1_target" ] || [[ "$fd1_target" != *fifo* && "$fd1_target" != "$fifo_path" ]]; then
      echo "ERROR: daemon fd 1 does not point to FIFO ($fd1_target)" >&2
      return 1
    fi
  fi

  # Maintain backward-compatible relative symlinks
  (cd "$base_dir" && ln -sf "daemon/$inv_name/stdout" daemon.stdout 2>/dev/null || true)
  (cd "$base_dir" && ln -sf "daemon/$inv_name/stderr" daemon.stderr 2>/dev/null || true)

  # Wait up to 60s for "ready" event
  local waited=0
  while [ $waited -lt 600 ]; do
    if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
      echo "ERROR: daemon died prematurely during startup" >&2
      local waited_ec=0
      while [ ! -f "$inv_dir/exit_code" ] && [ $waited_ec -lt 50 ]; do
        sleep 0.1
        waited_ec=$((waited_ec + 1))
      done
      if [ ! -f "$inv_dir/exit_code" ]; then
        echo "unavailable" > "$inv_dir/exit_code.status"
      fi
      unregister_daemon_pid "$DAEMON_PID"
      DAEMON_PID=""
      return 1
    fi
    if [ -f "$out_file" ] && grep -q '"event":"ready"' "$out_file" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
    waited=$((waited + 1))
  done

  echo "ERROR: timed out waiting for daemon ready event" >&2
  kill -9 "$DAEMON_PID" 2>/dev/null || true
  local waited_ec=0
  while [ ! -f "$inv_dir/exit_code" ] && [ $waited_ec -lt 50 ]; do
    sleep 0.1
    waited_ec=$((waited_ec + 1))
  done
  if [ ! -f "$inv_dir/exit_code" ]; then
    echo "unavailable" > "$inv_dir/exit_code.status"
  fi
  unregister_daemon_pid "$DAEMON_PID"
  DAEMON_PID=""
  return 1
}

resolve_pending_decisions() {
  local inv_id="$1"
  local inv_dir="$2"
  local pfile="${CURRENT_CASE_DIR:-}/pending_decisions.tsv"
  if [ ! -f "$pfile" ]; then
    return 0
  fi

  local daemon_out="$inv_dir/stdout"
  local tmp_pfile="${pfile}.tmp.$$"
  rm -f "$tmp_pfile"

  while IFS=$'\t' read -r _pid _pjob _pdec || [ -n "$_pid" ]; do
    [ -z "$_pjob" ] && continue
    if [ "$_pid" = "$inv_id" ]; then
      local poll_out
      local rc=0
      poll_out="$(python3 "$SCRIPT_DIR/log_poll.py" --file "$daemon_out" --job "$_pjob" --deadline-s 5 --after-stop 2>&1)" || rc=$?
      if [ $rc -eq 0 ]; then
        local actual_decision
        actual_decision="$(echo "$poll_out" | jq -r '.decision // empty')"
        if [ "$actual_decision" = "$_pdec" ]; then
          record_assertion "PASS" "decision" "$actual_decision" "$_pdec" "$daemon_out"
        else
          record_assertion "FAIL" "decision" "$actual_decision" "$_pdec" "$daemon_out"
        fi
      elif [ $rc -eq 10 ]; then
        if [ "${CASE_ALLOW_LOG_DROP:-0}" = "1" ]; then
          mark_inconclusive "log record dropped"
        else
          record_assertion "FAIL" "decision" "dropped" "$_pdec" "$daemon_out"
        fi
      elif [ $rc -eq 2 ]; then
        record_assertion "FAIL" "decision" "invalid_json" "$_pdec" "$daemon_out"
      else
        record_assertion "FAIL" "decision" "missing" "$_pdec" "$daemon_out"
      fi
    else
      printf "%s\t%s\t%s\n" "$_pid" "$_pjob" "$_pdec" >> "$tmp_pfile"
    fi
  done < "$pfile"

  if [ -f "$tmp_pfile" ]; then
    mv "$tmp_pfile" "$pfile"
  else
    rm -f "$pfile"
  fi
}

daemon_stop() {
  local sig="${1:-SIGTERM}"
  local custom_grace_s="${2:-}"
  if [ -z "${DAEMON_PID:-}" ]; then
    return 0
  fi

  local dpid="$DAEMON_PID"
  local rd
  rd="$(case_run_dir)"
  local inv_id=""
  local inv_dir=""
  local launcher_pid=""

  if [ -f "$rd/daemons.tsv" ]; then
    while IFS=$'\t' read -r _dp _lp _id _dir || [ -n "$_dp" ]; do
      if [ "$_dp" = "$dpid" ]; then
        launcher_pid="$_lp"
        inv_id="$_id"
        inv_dir="$_dir"
        break
      fi
    done < "$rd/daemons.tsv"
  fi

  if [ -z "$inv_dir" ]; then
    inv_dir="${CURRENT_DAEMON_INV_DIR:-}"
  fi
  if [ -z "$inv_id" ]; then
    inv_id="${CURRENT_DAEMON_INV_ID:-}"
  fi

  local grace_ms=1000
  if [ -n "$custom_grace_s" ]; then
    grace_ms=$((custom_grace_s * 1000))
  elif [ -n "$inv_dir" ] && [ -f "$inv_dir/config.json" ]; then
    grace_ms="$(jq -r '.shutdown_grace_ms // 1000' "$inv_dir/config.json" 2>/dev/null || echo 1000)"
  fi
  local deadline_ms=$((grace_ms + 10000))
  local max_iter=$(( (deadline_ms + 99) / 100 ))

  if kill -0 "$dpid" 2>/dev/null; then
    kill "-$sig" "$dpid" 2>/dev/null || true
    if [ -n "$inv_dir" ] && [ -f "$inv_dir/fifo_reader.pid" ]; then
      local rpid_cont
      rpid_cont="$(cat "$inv_dir/fifo_reader.pid" 2>/dev/null || true)"
      if [ -n "$rpid_cont" ] && [ -f "$rd/stopped_pids" ] && grep -Fxq "$rpid_cont" "$rd/stopped_pids" 2>/dev/null; then
        kill -CONT "$rpid_cont" 2>/dev/null || true
        unregister_stopped_pid "$rpid_cont"
      fi
    fi
    local waited=0
    while kill -0 "$dpid" 2>/dev/null && [ $waited -lt $max_iter ]; do
      if [ -n "$inv_dir" ] && [ -f "$inv_dir/exit_code" ]; then
        break
      fi
      sleep 0.1
      waited=$((waited + 1))
    done
    if kill -0 "$dpid" 2>/dev/null; then
      kill -KILL "$dpid" 2>/dev/null || true
    fi
  fi

  local waited_ec=0
  while [ -n "$inv_dir" ] && [ ! -f "$inv_dir/exit_code" ] && [ $waited_ec -lt 50 ]; do
    sleep 0.1
    waited_ec=$((waited_ec + 1))
  done

  local stop_err=0
  if [ -n "$inv_dir" ] && [ ! -f "$inv_dir/exit_code" ]; then
    echo "unavailable" > "$inv_dir/exit_code.status"
    stop_err=1
  fi

  if [ -n "$inv_dir" ] && [ -f "$inv_dir/fifo_reader.pid" ]; then
    local rpid
    rpid="$(cat "$inv_dir/fifo_reader.pid" 2>/dev/null || true)"
    if [ -n "$rpid" ]; then
      local rwaited=0
      while kill -0 "$rpid" 2>/dev/null && [ $rwaited -lt 20 ]; do
        sleep 0.1
        rwaited=$((rwaited + 1))
      done
      kill -KILL "$rpid" 2>/dev/null || true
      wait "$rpid" 2>/dev/null || true
      unregister_bg_pid "$rpid"
    fi
  fi

  if [ -n "$launcher_pid" ]; then
    wait "$launcher_pid" 2>/dev/null || true
    unregister_bg_pid "$launcher_pid"
  fi
  unregister_daemon_pid "$dpid"
  DAEMON_PID=""

  if [ -n "$inv_dir" ] && [ -f "$inv_dir/stdout" ]; then
    if [ -f "$SCRIPT_DIR/log_poll.py" ]; then
      local chk_rc=0
      python3 "$SCRIPT_DIR/log_poll.py" --check-file "$inv_dir/stdout" >/dev/null 2>&1 || chk_rc=$?
      if [ $chk_rc -eq 2 ]; then
        record_assertion "FAIL" "log_file_valid" "invalid_json" "valid" "$inv_dir/stdout"
      elif [ $chk_rc -eq 10 ]; then
        if [ "${CASE_ALLOW_LOG_DROP:-0}" = "1" ]; then
          record_assertion "PASS" "log_file_valid" "dropped_allowed" "valid_or_dropped" "$inv_dir/stdout"
        else
          record_assertion "FAIL" "log_file_valid" "dropped" "valid" "$inv_dir/stdout"
        fi
      elif [ $chk_rc -eq 0 ]; then
        record_assertion "PASS" "log_file_valid" "valid" "valid" "$inv_dir/stdout"
      fi
    fi
  fi

  if [ -n "$inv_id" ] && [ -f "${CURRENT_CASE_DIR:-}/pending_decisions.tsv" ]; then
    resolve_pending_decisions "$inv_id" "$inv_dir"
  fi

  if [ $stop_err -ne 0 ]; then
    return 1
  fi
  return 0
}

daemon_exit_code() {
  local target_inv="$1"
  local edir="${CURRENT_CASE_DIR:-}"
  if [ -z "$edir" ]; then
    return 1
  fi
  local ec_file="$edir/daemon/$target_inv/exit_code"
  if [ -f "$ec_file" ]; then
    cat "$ec_file"
    return 0
  fi
  return 1
}

case_error() {
  local reason="$1"
  if [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$reason" > "$CURRENT_CASE_DIR/error_reason"
    echo "ERROR" > "$CURRENT_CASE_DIR/status"
  fi
  exit 1
}


# Bucket management per FIX_v5 §6.1
bucket_new() {
  local _bn_cid="${CASE_ID:-case}"
  local _bn_versioning="none"
  local _bn_var_b=""
  local _bn_var_bid=""

  if [ "$#" -ge 4 ]; then
    _bn_cid="$1"
    _bn_versioning="$2"
    _bn_var_b="$3"
    _bn_var_bid="$4"
  elif [ "$#" -eq 3 ]; then
    _bn_versioning="$1"
    _bn_var_b="$2"
    _bn_var_bid="$3"
  elif [ "$#" -eq 2 ]; then
    _bn_versioning="$1"
    _bn_var_b="$2"
  elif [ "$#" -eq 1 ]; then
    _bn_versioning="$1"
  fi

  local _bn_name="it-$(date +%s%N | cut -b1-13)-${_bn_cid,,}-$RANDOM"
  _bn_name="${_bn_name,,}"

  register_owned_bucket "$_bn_name"

  if ! s3 create-bucket --bucket "$_bn_name" >/dev/null; then
    return 1
  fi

  if [ "$_bn_versioning" = "enabled" ]; then
    if ! s3 put-bucket-versioning --bucket "$_bn_name" --versioning-configuration Status=Enabled >/dev/null; then
      return 1
    fi
    local _bn_v_status
    _bn_v_status="$(s3 get-bucket-versioning --bucket "$_bn_name" | jq -r '.Status // empty')" || return 1
    if [ "$_bn_v_status" != "Enabled" ]; then
      return 1
    fi
  elif [ "$_bn_versioning" = "suspended" ]; then
    if ! s3 put-bucket-versioning --bucket "$_bn_name" --versioning-configuration Status=Suspended >/dev/null; then
      return 1
    fi
    local _bn_v_status
    _bn_v_status="$(s3 get-bucket-versioning --bucket "$_bn_name" | jq -r '.Status // empty')" || return 1
    if [ "$_bn_v_status" != "Suspended" ]; then
      return 1
    fi
  fi

  local _bn_bid=""
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    local _bn_stats_out
    _bn_stats_out="$(radmin bucket stats --bucket "$_bn_name")" || return 1
    _bn_bid="$(echo "$_bn_stats_out" | jq -r '.id // .bucket.bucket_id // empty')"
    if [ -z "$_bn_bid" ] || [ "$_bn_bid" = "null" ]; then
      echo "ERROR: failed to query bucket_id for $_bn_name" >&2
      return 1
    fi
  else
    _bn_bid="selftest_bid_${_bn_name}"
  fi

  if [ -n "$_bn_var_b" ] && [ -n "$_bn_var_bid" ]; then
    local -n _ref_b="$_bn_var_b"
    local -n _ref_bid="$_bn_var_bid"
    _ref_b="$_bn_name"
    _ref_bid="$_bn_bid"
  else
    echo "$_bn_name $_bn_bid"
  fi
}

bucket_force_delete() {
  local b="$1"
  local clean_timeout="${IT_CLEANUP_CMD_TIMEOUT_S:-120}"

  if [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_SELFTEST_STUB_S3:-0}" != "1" ] && [ "${CASE_ID:-}" != "SELF_CLEANUP_FAIL" ]; then
    echo "$b" >> "${IT_WS:-/tmp}/deleted_buckets"
    unregister_owned_bucket "$b"
    return 0
  fi

  # Paginated version and delete marker deletion in batches of <= 1000
  local key_marker=""
  local ver_marker=""
  while true; do
    local list_cmd=(list-object-versions --bucket "$b" --max-keys 1000 --no-paginate)
    if [ -n "$key_marker" ]; then
      list_cmd+=(--key-marker "$key_marker")
    fi
    if [ -n "$ver_marker" ]; then
      list_cmd+=(--version-id-marker "$ver_marker")
    fi

    local resp=""
    local list_rc=0
    resp="$(S3_TIMEOUT="$clean_timeout" s3 "${list_cmd[@]}" 2>&1)" || list_rc=$?
    if [ $list_rc -ne 0 ] || ! echo "$resp" | jq -e . >/dev/null 2>&1; then
      echo "ERROR: list-object-versions failed or invalid JSON for bucket $b (rc=$list_rc)" >&2
      return 1
    fi

    local del_payload
    del_payload="$(echo "$resp" | jq '{Objects: [((.Versions // [])[] | {Key: .Key, VersionId: .VersionId}), ((.DeleteMarkers // [])[] | {Key: .Key, VersionId: .VersionId})], Quiet: true}')"
    local count=0
    count="$(echo "$del_payload" | jq '.Objects | length' 2>/dev/null || echo 0)"
    count="${count:-0}"
    if [ "$count" -gt 0 ]; then
      local chunk_sz=250
      local offset=0
      while [ "$offset" -lt "$count" ]; do
        local sub_payload
        sub_payload="$(echo "$del_payload" | jq --argjson off "$offset" --argjson sz "$chunk_sz" '{Objects: .Objects[$off:($off + $sz)], Quiet: true}')"
        local del_out=""
        local del_rc=0
        del_out="$(S3_TIMEOUT="$clean_timeout" s3 delete-objects --bucket "$b" --delete "$sub_payload" 2>&1)" || del_rc=$?
        if [ $del_rc -ne 0 ] || ! echo "$del_out" | jq -e . >/dev/null 2>&1; then
          echo "ERROR: delete-objects failed (rc=$del_rc) for bucket $b" >&2
          return 1
        fi
        local err_count=0
        err_count="$(echo "$del_out" | jq '(.Errors // []) | length' 2>/dev/null || echo 0)"
        err_count="${err_count:-0}"
        if [ "$err_count" -gt 0 ]; then
          echo "ERROR: delete-objects returned errors for bucket $b: $(echo "$del_out" | jq -c .Errors)" >&2
          return 1
        fi
        offset=$((offset + chunk_sz))
      done
    fi

    local truncated
    truncated="$(echo "$resp" | jq -r '.IsTruncated // false')"
    if [ "$truncated" != "true" ]; then
      break
    fi
    key_marker="$(echo "$resp" | jq -r '.NextKeyMarker // empty')"
    ver_marker="$(echo "$resp" | jq -r '.NextVersionIdMarker // empty')"
    if [ -z "$key_marker" ] && [ -z "$ver_marker" ]; then
      break
    fi
  done

  # Abort in-progress multipart uploads
  local mp_list=""
  local mp_rc=0
  mp_list="$(S3_TIMEOUT="$clean_timeout" s3 list-multipart-uploads --bucket "$b" 2>&1)" || mp_rc=$?
  if [ $mp_rc -ne 0 ] || ! echo "$mp_list" | jq -e . >/dev/null 2>&1; then
    echo "ERROR: list-multipart-uploads failed for bucket $b" >&2
    return 1
  fi
  local uploads
  uploads="$(echo "$mp_list" | jq -r '(.Uploads // [])[] | "\(.Key) \(.UploadId)"')"
  while read -r mp_k mp_id || [ -n "$mp_id" ]; do
    [ -z "$mp_id" ] && continue
    if ! S3_TIMEOUT="$clean_timeout" s3 abort-multipart-upload --bucket "$b" --key "$mp_k" --upload-id "$mp_id" >/dev/null 2>&1; then
      echo "ERROR: abort-multipart-upload failed for $mp_k" >&2
      return 1
    fi
  done <<< "$uploads"

  # Delete bucket
  local del_rc=0
  S3_TIMEOUT="$clean_timeout" s3 delete-bucket --bucket "$b" >/dev/null 2>&1 || del_rc=$?
  if [ $del_rc -ne 0 ]; then
    echo "ERROR: delete-bucket failed for $b (rc=$del_rc)" >&2
    return 1
  fi

  # Verify 404 via head-bucket
  local head_err=""
  local head_rc=0
  head_err="$({ S3_TIMEOUT="$clean_timeout" s3 head-bucket --bucket "$b" >/dev/null; } 2>&1)" || head_rc=$?
  if [ $head_rc -eq 0 ]; then
    echo "ERROR: head-bucket succeeded after delete-bucket on $b" >&2
    return 1
  fi
  if [ -z "$head_err" ]; then
    local last_err
    last_err="$(find "${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}/s3" "${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}/commands" -name "*-head-bucket.err" 2>/dev/null | sort -V | tail -n 1)"
    if [ -n "$last_err" ] && [ -f "$last_err" ]; then
      head_err="$(cat "$last_err")"
    fi
  fi
  if ! echo "$head_err" | grep -q -E '\(404\)|Not Found'; then
    echo "ERROR: head-bucket returned non-404 error: $head_err" >&2
    return 1
  fi

  if [ "${IT_SELFTEST:-0}" = "1" ]; then
    echo "$b" >> "${IT_WS:-/tmp}/deleted_buckets"
  fi
  unregister_owned_bucket "$b"
  return 0
}

# CLI wrappers
cli_discover() {
  local b="$1"
  local bid="$2"
  local obj="$3"
  local ver="${4:-}"
  local resp_name="${5:-discover}"
  local timeout="${6:-}"

  local seq_str
  seq_str="$(next_seq)"
  local op="cli-discover"

  local sock="$(case_run_dir)/transition.sock"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local resp_dir="$base_dir/responses"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$resp_dir" "$cmd_dir"

  local out_path="$resp_dir/${resp_name}.json"
  local meta_path="$resp_dir/${resp_name}.meta.json"
  local exit_path="$resp_dir/${resp_name}.exit"

  if [ -e "$out_path" ]; then
    case_error "duplicate_response_name"
    return 1
  fi

  local cmd_file="$cmd_dir/${seq_str}-${op}.cmd"
  local cmd_out="$cmd_dir/${seq_str}-${op}.out"
  local cmd_err="$cmd_dir/${seq_str}-${op}.err"
  local cmd_rc="$cmd_dir/${seq_str}-${op}.rc"

  local cmd=("$CLI_BIN" --socket "$sock" --op discover --bucket "$b" --bucket-id "$bid" --object "$obj")
  if [ -n "$ver" ]; then
    cmd+=(--version-id "$ver")
  fi
  if [ -n "$timeout" ]; then
    cmd+=(--timeout "$timeout")
  fi

  local cmd_str="${cmd[*]}"
  echo "$cmd_str" > "$cmd_file"

  local t_send_ns
  t_send_ns="$(date +%s%N)"
  local code=0
  "${cmd[@]}" > "$cmd_out" 2> "$cmd_err" || code=$?
  local t_recv_ns
  t_recv_ns="$(date +%s%N)"

  echo "$code" > "$cmd_rc"
  echo "$code" > "$exit_path"
  cp "$cmd_out" "$out_path"

  if [ -f "$base_dir/commands.txt" ]; then
    echo "$seq_str [rc=$code] $cmd_str" >> "$base_dir/commands.txt"
    cat "$cmd_err" >> "$base_dir/commands.txt"
  fi

  local job_id=""
  if [ -f "$out_path" ]; then
    job_id="$(jq -r '.job_id // empty' "$out_path" 2>/dev/null || echo "")"
  fi

  local inv_label="${CURRENT_DAEMON_INVOCATION:-main}"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  jq -n \
    --arg inv "$inv_label" \
    --arg inv_id "$inv_id" \
    --arg job "$job_id" \
    --arg b "$b" \
    --arg key "$obj" \
    --arg ver "${ver:-}" \
    --arg op "discover" \
    --arg send "$t_send_ns" \
    --arg recv "$t_recv_ns" \
    --argjson rc "$code" \
    '{invocation: $inv, invocation_id: $inv_id, job_id: $job, bucket: $b, key: $key, version: $ver, op: $op, t_send_ns: ($send | tonumber), t_recv_ns: ($recv | tonumber), cli_rc: $rc}' \
    > "$meta_path"

  return "$code"
}

cli_transition() {
  local b="$1"
  local bid="$2"
  local obj="$3"
  local target="$4"
  local ver="${5:-}"
  local exp_mtime="${6:-}"
  local resp_name="${7:-transition}"
  local timeout="${8:-30m}"
  local custom_job_id="${9:-}"

  local seq_str
  seq_str="$(next_seq)"
  local op="cli-transition"

  local sock="$(case_run_dir)/transition.sock"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local resp_dir="$base_dir/responses"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$resp_dir" "$cmd_dir"

  local out_path="$resp_dir/${resp_name}.json"
  local meta_path="$resp_dir/${resp_name}.meta.json"
  local exit_path="$resp_dir/${resp_name}.exit"

  if [ -e "$out_path" ]; then
    case_error "duplicate_response_name"
    return 1
  fi

  local cmd_file="$cmd_dir/${seq_str}-${op}.cmd"
  local cmd_out="$cmd_dir/${seq_str}-${op}.out"
  local cmd_err="$cmd_dir/${seq_str}-${op}.err"
  local cmd_rc="$cmd_dir/${seq_str}-${op}.rc"

  local cmd=("$CLI_BIN" --socket "$sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$obj" --target "$target" --timeout "$timeout")
  if [ -n "$ver" ]; then
    cmd+=(--version-id "$ver")
  fi
  if [ -n "$exp_mtime" ]; then
    cmd+=(--expected-mtime-ns "$exp_mtime")
  fi
  if [ -n "$custom_job_id" ]; then
    cmd+=(--job-id "$custom_job_id")
  fi

  local cmd_str="${cmd[*]}"
  echo "$cmd_str" > "$cmd_file"

  local t_send_ns
  t_send_ns="$(date +%s%N)"
  local code=0
  "${cmd[@]}" > "$cmd_out" 2> "$cmd_err" || code=$?
  local t_recv_ns
  t_recv_ns="$(date +%s%N)"

  echo "$code" > "$cmd_rc"
  echo "$code" > "$exit_path"
  cp "$cmd_out" "$out_path"

  if [ -f "$base_dir/commands.txt" ]; then
    echo "$seq_str [rc=$code] $cmd_str" >> "$base_dir/commands.txt"
    cat "$cmd_err" >> "$base_dir/commands.txt"
  fi

  local job_id="$custom_job_id"
  if [ -z "$job_id" ] && [ -f "$out_path" ]; then
    job_id="$(jq -r '.job_id // empty' "$out_path" 2>/dev/null || echo "")"
  fi

  local inv_label="${CURRENT_DAEMON_INVOCATION:-main}"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  jq -n \
    --arg inv "$inv_label" \
    --arg inv_id "$inv_id" \
    --arg job "$job_id" \
    --arg b "$b" \
    --arg key "$obj" \
    --arg ver "${ver:-}" \
    --arg op "transition" \
    --arg send "$t_send_ns" \
    --arg recv "$t_recv_ns" \
    --argjson rc "$code" \
    '{invocation: $inv, invocation_id: $inv_id, job_id: $job, bucket: $b, key: $key, version: $ver, op: $op, t_send_ns: ($send | tonumber), t_recv_ns: ($recv | tonumber), cli_rc: $rc}' \
    > "$meta_path"

  return "$code"
}

# Hook synchronization
hook_arm() {
  local name="$1"
  local pdir="$(case_run_dir)/pause"
  mkdir -p "$pdir"
  rm -f "$pdir/${name}.reached" "$pdir/${name}.release"
  touch "$pdir/${name}.arm"
  register_armed_hook "$pdir" "$name"
}

hook_wait() {
  local name="$1"
  local timeout_s="${2:-30}"
  local pdir="$(case_run_dir)/pause"
  local waited=0
  local max_iter=$((timeout_s * 10))
  while [ $waited -lt $max_iter ]; do
    if [ -f "$pdir/${name}.reached" ]; then
      return 0
    fi
    sleep 0.1
    waited=$((waited + 1))
  done
  echo "ERROR: timeout waiting for hook ${name}.reached" >&2
  return 1
}

hook_release() {
  local name="$1"
  local pdir="$(case_run_dir)/pause"
  touch "$pdir/${name}.release"
}

# Object inspection helpers
head_json() {
  local b="$1"
  local k="$2"
  local ver="${3:-}"
  if [ -n "$ver" ] && [ "$ver" != "-" ]; then
    s3 head-object --bucket "$b" --key "$k" "--version-id=$ver"
  else
    s3 head-object --bucket "$b" --key "$k"
  fi
}

md5_of() {
  local b="$1"
  local k="$2"
  local ver="${3:-}"
  local tmp
  tmp="$(mktemp "${IT_WS:-/tmp}/md5.XXXXXX")"
  local get_rc=0
  if [ -n "$ver" ] && [ "$ver" != "-" ]; then
    s3 get-object --bucket "$b" --key "$k" "--version-id=$ver" "$tmp" >/dev/null 2>&1 || get_rc=$?
  else
    s3 get-object --bucket "$b" --key "$k" "$tmp" >/dev/null 2>&1 || get_rc=$?
  fi
  if [ $get_rc -ne 0 ] || [ ! -f "$tmp" ]; then
    rm -f "$tmp"
    echo ""
    return 1
  fi
  local res
  res="$(md5sum "$tmp" | cut -d' ' -f1)"
  rm -f "$tmp"
  echo "$res"
}

s3_mtime_to_ns() {
  local dt="$1"
  if [ -z "$dt" ] || [ "$dt" = "null" ]; then
    echo "0"
    return 0
  fi
  local s
  s="$(date -u -d "$dt" +%s 2>/dev/null || echo 0)"
  echo "${s}000000000"
}

# Large object measurement and copy proof helpers per FIX_v5 §6.5 and §6.6
# Large object measurement helper per FIX_v6 §6
large_object_prepare() {
  local _var_mib="$1"
  local _var_dur="$2"

  local cache_file="${IT_WS:-/tmp}/run/${RUN_ID:-default}/large_object.json"
  if [ -f "$cache_file" ]; then
    local is_valid
    is_valid="$(jq -r '.valid // false' "$cache_file" 2>/dev/null || echo false)"
    local cache_run_id
    cache_run_id="$(jq -r '.run_id // empty' "$cache_file" 2>/dev/null || echo "")"
    if [ "$is_valid" = "true" ] && [ "$cache_run_id" = "${RUN_ID:-default}" ]; then
      cp "$cache_file" "$CURRENT_CASE_DIR/large_object.json"
      local _lop_hit_mib
      _lop_hit_mib="$(jq -r '.selected_mib // empty' "$cache_file" 2>/dev/null || echo "")"
      if [ -z "$_lop_hit_mib" ] || [ "$_lop_hit_mib" = "null" ]; then
        return 3
      fi
      local _lop_hit_dur
      _lop_hit_dur="$(jq -r --argjson m "$_lop_hit_mib" '(.samples[] | select(.size_mib == $m)).duration_ns // empty' "$cache_file" 2>/dev/null || echo "")"
      if [ -z "$_lop_hit_dur" ] || [ "$_lop_hit_dur" = "null" ]; then
        return 1
      fi
      printf -v "$_var_mib" "%s" "$_lop_hit_mib"
      printf -v "$_var_dur" "%s" "$_lop_hit_dur"
      return 0
    fi
  fi

  # Start dedicated measurement invocation
  local cfg_measure="$CURRENT_CASE_DIR/config_measure.json"
  it_config "$cfg_measure" "metrics_interval_ms=1000"
  if ! daemon_start --label measure "$DAEMON_BIN" "$cfg_measure"; then
    echo "ERROR: failed to start daemon in measure invocation" >&2
    local cache_dir
    cache_dir="$(dirname "$cache_file")"
    mkdir -p "$cache_dir"
    jq -n \
      --arg run "${RUN_ID:-default}" \
      --arg cid "${CASE_ID:-case}" \
      --arg inv "measure" \
      --argjson samples "[]" \
      --argjson selected "null" \
      --argjson sel_dur "null" \
      --argjson valid false \
      --arg reason "daemon_start_failed" \
      '{run_id: $run, measured_by: $cid, invocation: $inv, invocation_id: null, samples: $samples, selected_mib: $selected, selected_duration_ns: $sel_dur, valid: $valid, reason: $reason}' \
      > "$cache_file"
    cp "$cache_file" "$CURRENT_CASE_DIR/large_object.json"
    return 1
  fi
  local inv_measure_id="${CURRENT_DAEMON_INV_ID:-01-measure}"
  local inv_measure_dir="${CURRENT_DAEMON_INV_DIR:-$CURRENT_CASE_DIR/daemon/$inv_measure_id}"

  local m_b="" m_bid=""
  if ! bucket_new none m_b m_bid; then
    daemon_stop
    local cache_dir
    cache_dir="$(dirname "$cache_file")"
    mkdir -p "$cache_dir"
    jq -n \
      --arg run "${RUN_ID:-default}" \
      --arg cid "${CASE_ID:-case}" \
      --arg inv "measure" \
      --arg inv_id "$inv_measure_id" \
      --argjson samples "[]" \
      --argjson selected "null" \
      --argjson sel_dur "null" \
      --argjson valid false \
      --arg reason "bucket_new_failed" \
      '{run_id: $run, measured_by: $cid, invocation: $inv, invocation_id: $inv_id, samples: $samples, selected_mib: $selected, selected_duration_ns: $sel_dur, valid: $valid, reason: $reason}' \
      > "$cache_file"
    cp "$cache_file" "$CURRENT_CASE_DIR/large_object.json"
    return 1
  fi

  local _lop_cur_mib=256
  local _lop_max_mib="${IT_LARGE_MAX_MIB:-2048}"
  local _lop_samples=()
  local _lop_selected_mib="null"
  local _lop_selected_dur="null"
  local _lop_reason="none"
  local _lop_measure_err=0

  while [ "$_lop_cur_mib" -le "$_lop_max_mib" ]; do
    local vstart_dir="${VSTART_DEST:-/scratch/vstart}"
    local df_vstart
    df_vstart="$(df -B1 --output=avail "$vstart_dir" 2>/dev/null | tail -n1 | tr -d '[:space:]')"
    local df_ws
    df_ws="$(df -B1 --output=avail "${IT_WS:-/tmp}" 2>/dev/null | tail -n1 | tr -d '[:space:]')"
    local needed_bytes=$(( _lop_cur_mib * 1024 * 1024 * 3 ))

    if [ -n "$df_vstart" ] && [ "$df_vstart" -lt "$needed_bytes" ]; then
      _lop_reason="insufficient_disk_space_vstart"
      break
    fi
    if [ -n "$df_ws" ] && [ "$df_ws" -lt "$needed_bytes" ]; then
      _lop_reason="insufficient_disk_space_ws"
      break
    fi

    local k="measure-obj-$_lop_cur_mib"
    local tmp_dir="${TMPDIR:-/tmp}"
    local tmp_f="$tmp_dir/measure_${_lop_cur_mib}.bin"
    head -c "$((_lop_cur_mib * 1024 * 1024))" /dev/urandom > "$tmp_f"

    local put_rc=0
    s3 put-object --bucket "$m_b" --key "$k" --body "$tmp_f" >/dev/null 2>&1 || put_rc=$?
    rm -f "$tmp_f"
    if [ $put_rc -ne 0 ]; then
      _lop_reason="put_object_failed(rc=$put_rc)"
      _lop_measure_err=1
      break
    fi

    local disc_rc=0
    cli_discover "$m_b" "$m_bid" "$k" "" "measure_disc_${_lop_cur_mib}" >/dev/null 2>&1 || disc_rc=$?
    local disc_outcome=""
    if [ -f "$CURRENT_CASE_DIR/responses/measure_disc_${_lop_cur_mib}.json" ]; then
      disc_outcome="$(jq -r '.outcome // empty' "$CURRENT_CASE_DIR/responses/measure_disc_${_lop_cur_mib}.json" 2>/dev/null || echo "")"
    fi
    if [ $disc_rc -ne 0 ] || [ "$disc_outcome" != "DISCOVERED" ]; then
      _lop_reason="discover_failed(rc=$disc_rc,outcome=$disc_outcome)"
      _lop_measure_err=1
      break
    fi

    local trans_job="measure_job_${_lop_cur_mib}_$(date +%s%N)_$RANDOM"
    local trans_rc=0
    cli_transition "$m_b" "$m_bid" "$k" "$COLD_CLASS" "" "" "measure_trans_${_lop_cur_mib}" "600s" "$trans_job" >/dev/null 2>&1 || trans_rc=$?

    local meta_file="$CURRENT_CASE_DIR/responses/measure_trans_${_lop_cur_mib}.meta.json"
    local _lop_dur_ns=0
    if [ -f "$meta_file" ]; then
      local t_send t_recv
      t_send="$(jq -r '.t_send_ns // 0' "$meta_file" 2>/dev/null || echo 0)"
      t_recv="$(jq -r '.t_recv_ns // 0' "$meta_file" 2>/dev/null || echo 0)"
      _lop_dur_ns=$(( t_recv - t_send ))
    fi

    local trans_resp="$CURRENT_CASE_DIR/responses/measure_trans_${_lop_cur_mib}.json"
    local trans_outcome=""
    if [ -f "$trans_resp" ]; then
      trans_outcome="$(jq -r '.outcome // empty' "$trans_resp" 2>/dev/null || echo "")"
    fi

    local poll_out=""
    local poll_rc=0
    poll_out="$(python3 "$SCRIPT_DIR/log_poll.py" --file "$inv_measure_dir/stdout" --job "$trans_job" --deadline-s 5 2>&1)" || poll_rc=$?
    local decision_found=""
    if [ $poll_rc -eq 0 ]; then
      decision_found="$(echo "$poll_out" | jq -r '.decision // empty' 2>/dev/null || echo "")"
    fi

    if [ $trans_rc -ne 0 ] || [ "$trans_outcome" != "COMPLETED" ] || [ "$decision_found" != "rc_ok" ]; then
      _lop_reason="sample_validation_failed(rc=$trans_rc,outcome=$trans_outcome,decision=$decision_found)"
      _lop_measure_err=1
      s3 delete-object --bucket "$m_b" --key "$k" >/dev/null 2>&1 || true
      break
    fi

    local sample_json
    sample_json="$(jq -n \
      --argjson size "$_lop_cur_mib" \
      --argjson dur "$_lop_dur_ns" \
      --argjson rc "$trans_rc" \
      --arg out "$trans_outcome" \
      --arg dec "$decision_found" \
      --arg job "$trans_job" \
      --arg df_v "${df_vstart:-0}" \
      --arg df_w "${df_ws:-0}" \
      '{size_mib: $size, duration_ns: $dur, cli_rc: $rc, outcome: $out, decision: $dec, job_id: $job, df_avail_vstart: ($df_v | tonumber), df_avail_ws: ($df_w | tonumber)}')"
    _lop_samples+=("$sample_json")

    local del_rc=0
    s3 delete-object --bucket "$m_b" --key "$k" >/dev/null 2>&1 || del_rc=$?
    if [ $del_rc -ne 0 ]; then
      _lop_reason="delete_object_failed(rc=$del_rc)"
      _lop_measure_err=1
      break
    fi

    if [ "$_lop_dur_ns" -ge 5000000000 ]; then
      _lop_selected_mib="$_lop_cur_mib"
      _lop_selected_dur="$_lop_dur_ns"
      _lop_reason="sample_reached_threshold"
      break
    fi

    _lop_cur_mib=$((_lop_cur_mib * 2))
  done

  local force_del_rc=0
  bucket_force_delete "$m_b" || force_del_rc=$?
  if [ $force_del_rc -ne 0 ]; then
    _lop_reason="bucket_cleanup_failed"
    _lop_measure_err=1
  fi

  daemon_stop
  local d_ec=""
  d_ec="$(daemon_exit_code "$inv_measure_id" 2>/dev/null || echo "")"
  if [ "$d_ec" != "0" ]; then
    _lop_reason="daemon_measure_exit_nonzero($d_ec)"
    _lop_measure_err=1
  fi

  local is_valid=true
  if [ $_lop_measure_err -ne 0 ]; then
    is_valid=false
  fi

  local samples_array="[]"
  if [ ${#_lop_samples[@]} -gt 0 ]; then
    samples_array="$(printf "%s\n" "${_lop_samples[@]}" | jq -s .)"
  fi

  local cache_dir
  cache_dir="$(dirname "$cache_file")"
  mkdir -p "$cache_dir"

  jq -n \
    --arg run "${RUN_ID:-default}" \
    --arg cid "${CASE_ID:-case}" \
    --arg inv "measure" \
    --arg inv_id "$inv_measure_id" \
    --argjson samples "$samples_array" \
    --argjson selected "$_lop_selected_mib" \
    --argjson sel_dur "$_lop_selected_dur" \
    --argjson valid "$is_valid" \
    --arg reason "$_lop_reason" \
    '{run_id: $run, measured_by: $cid, invocation: $inv, invocation_id: $inv_id, samples: $samples, selected_mib: $selected, selected_duration_ns: $sel_dur, valid: $valid, reason: $reason}' \
    > "$cache_file"

  cp "$cache_file" "$CURRENT_CASE_DIR/large_object.json"

  if [ "$is_valid" != "true" ]; then
    return 1
  fi

  if [ "$_lop_selected_mib" = "null" ] || [ -z "$_lop_selected_mib" ]; then
    return 3
  fi

  printf -v "$_var_mib" "%s" "$_lop_selected_mib"
  printf -v "$_var_dur" "%s" "$_lop_selected_dur"
  return 0
}

cli_transition_async() {
  local b="$1"
  local bid="$2"
  local obj="$3"
  local target="$4"
  local ver="${5:-}"
  local exp_mtime="${6:-}"
  local resp_name="${7:-main}"
  local _var_pid="${8:-}"
  local _var_timing="${9:-}"
  local timeout="${10:-600s}"
  local custom_job_id="${11:-}"

  local job_id="$custom_job_id"
  if [ -z "$job_id" ]; then
    job_id="job_${resp_name}_$(date +%s%N)_$RANDOM"
  fi

  local seq_str
  seq_str="$(next_seq)"
  local op="cli-transition"

  local sock="$(case_run_dir)/transition.sock"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local resp_dir="$base_dir/responses"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$resp_dir" "$cmd_dir"

  local out_path="$resp_dir/${resp_name}.json"
  local meta_path="$resp_dir/${resp_name}.meta.json"
  local exit_path="$resp_dir/${resp_name}.exit"
  local rc_path="$resp_dir/${resp_name}.rc"
  local job_file="$resp_dir/${resp_name}.job_id"
  local t_send_file="$resp_dir/${resp_name}.t_send"
  local cli_pid_file="$resp_dir/${resp_name}.cli_pid"
  local subshell_pid_file="$resp_dir/${resp_name}.subshell_pid"

  echo "$job_id" > "$job_file"

  local cmd_file="$cmd_dir/${seq_str}-${op}.cmd"
  local cmd_out="$cmd_dir/${seq_str}-${op}.out"
  local cmd_err="$cmd_dir/${seq_str}-${op}.err"
  local cmd_rc="$cmd_dir/${seq_str}-${op}.rc"

  local cmd=("$CLI_BIN" --socket "$sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$obj" --target "$target" --timeout "$timeout" --job-id "$job_id")
  if [ -n "$ver" ]; then
    cmd+=(--version-id "$ver")
  fi
  if [ -n "$exp_mtime" ]; then
    cmd+=(--expected-mtime-ns "$exp_mtime")
  fi

  local cmd_str="${cmd[*]}"
  echo "$cmd_str" > "$cmd_file"

  local t_send_init
  t_send_init="$(date +%s%N)"
  echo "$t_send_init" > "$t_send_file"

  local inv="${CURRENT_DAEMON_INVOCATION:-main}"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"

  (
    local t_send_ns
    t_send_ns="$(date +%s%N)"
    echo "$t_send_ns" > "$t_send_file"

    "${cmd[@]}" > "$cmd_out" 2> "$cmd_err" &
    local cpid=$!
    echo "$cpid" > "$cli_pid_file"
    register_bg_pid "$cpid"

    local code=0
    wait "$cpid" 2>/dev/null || code=$?
    unregister_bg_pid "$cpid"

    local t_recv_ns
    t_recv_ns="$(date +%s%N)"

    echo "$code" > "$cmd_rc"
    echo "$code" > "$exit_path"
    echo "$code" > "$rc_path"
    cp "$cmd_out" "$out_path"

    if [ -f "$base_dir/commands.txt" ]; then
      echo "$seq_str [rc=$code] $cmd_str" >> "$base_dir/commands.txt"
      cat "$cmd_err" >> "$base_dir/commands.txt"
    fi

    jq -n \
      --arg inv "$inv" \
      --arg inv_id "$inv_id" \
      --arg job "$job_id" \
      --arg bucket "$b" \
      --arg key "$obj" \
      --arg ver "${ver:-}" \
      --argjson send "$t_send_ns" \
      --argjson recv "$t_recv_ns" \
      --argjson rc "$code" \
      '{invocation: $inv, invocation_id: $inv_id, job_id: $job, bucket: $bucket, key: $key, version: $ver, t_send_ns: $send, t_recv_ns: $recv, cli_rc: $rc}' \
      > "$meta_path"
  ) &
  local bg_pid=$!
  register_bg_pid "$bg_pid"
  echo "$bg_pid" > "$subshell_pid_file"

  if [ -n "$_var_pid" ]; then
    eval "$_var_pid=\$bg_pid"
  fi
  if [ -n "$_var_timing" ]; then
    eval "$_var_timing=\"\$resp_name\""
  fi
  echo "$bg_pid"
}

cancel_transition_async() {
  local resp_name="${1:-main}"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local cpid_file="$base_dir/responses/${resp_name}.cli_pid"
  local spid_file="$base_dir/responses/${resp_name}.subshell_pid"
  if [ -f "$cpid_file" ]; then
    local cpid
    cpid="$(cat "$cpid_file" 2>/dev/null || echo "")"
    if [ -n "$cpid" ]; then
      kill -9 "$cpid" 2>/dev/null || true
    fi
  fi
  if [ -f "$spid_file" ]; then
    local spid
    spid="$(cat "$spid_file" 2>/dev/null || echo "")"
    if [ -n "$spid" ]; then
      wait "$spid" 2>/dev/null || true
    fi
  fi
}

poll_copy_in_progress() {
  local main_name="$1"
  local selected_duration_ns="${2:-5000000000}"
  local inv_id="${3:-${CURRENT_DAEMON_INV_ID:-01-main}}"

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local inv_dir="$base_dir/daemon/$inv_id"
  local stdout_file="$inv_dir/stdout"

  if [[ "$main_name" == *timing_*.json ]] || [ -f "$main_name" ]; then
    local f_base
    f_base="$(basename "$main_name" .json)"
    main_name="${f_base#timing_}"
  fi

  local job_id=""
  local job_file="$base_dir/responses/${main_name}.job_id"
  if [ -f "$job_file" ]; then
    job_id="$(cat "$job_file" 2>/dev/null || echo "")"
  fi
  if [ -z "$job_id" ] && [ -f "$base_dir/responses/${main_name}.meta.json" ]; then
    job_id="$(jq -r '.job_id // empty' "$base_dir/responses/${main_name}.meta.json" 2>/dev/null || echo "")"
  fi

  local t_send_ns=0
  local t_send_file="$base_dir/responses/${main_name}.t_send"
  if [ -f "$t_send_file" ]; then
    t_send_ns="$(cat "$t_send_file" 2>/dev/null || echo 0)"
  fi
  if [ "$t_send_ns" -eq 0 ] && [ -f "$base_dir/responses/${main_name}.meta.json" ]; then
    t_send_ns="$(jq -r '.t_send_ns // 0' "$base_dir/responses/${main_name}.meta.json" 2>/dev/null || echo 0)"
  fi

  if [ "$selected_duration_ns" -lt 1000 ]; then
    selected_duration_ns=$(( selected_duration_ns * 1000000000 ))
  fi

  local half_dur=$(( selected_duration_ns / 2 ))
  local min_wait=2000000000
  local max_wait_ns=$half_dur
  if [ "$max_wait_ns" -lt "$min_wait" ]; then
    max_wait_ns=$min_wait
  fi
  local max_wait_ms=$(( max_wait_ns / 1000000 ))
  local iters=$(( max_wait_ms / 200 ))
  [ "$iters" -lt 1 ] && iters=1

  local i=0
  while [ "$i" -lt "$iters" ]; do
    sleep 0.2
    i=$((i + 1))

    local proof_json=""
    local proof_rc=0
    proof_json="$(python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$stdout_file" --job "$job_id" --after-ns "$t_send_ns" 2>&1)" || proof_rc=$?

    if [ "$proof_rc" -eq 0 ]; then
      local m_line m_ts checked_ns
      m_line="$(echo "$proof_json" | jq -r '.metrics_line // empty' 2>/dev/null || echo "")"
      m_ts="$(echo "$proof_json" | jq -r '.metrics_ts_epoch // 0' 2>/dev/null || echo 0)"
      checked_ns="$(date +%s%N)"

      local timing_file="$base_dir/timing.json"
      local tmp_file="$timing_file.$$.tmp"
      jq -n \
        --arg mn "$main_name" \
        --arg job "$job_id" \
        --arg inv "$inv_id" \
        --argjson send "$t_send_ns" \
        --arg m_line "$m_line" \
        --argjson m_ts "$m_ts" \
        --argjson chk "$checked_ns" \
        '{main_name: $mn, job_id: $job, invocation_id: $inv, t_send_ns: $send, proof: {metrics_line: $m_line, metrics_ts_epoch: $m_ts, checked_at_ns: $chk}, t_action_ns: 0, action: null, t_recv_ns: 0, overlap: null}' \
        > "$tmp_file" && mv "$tmp_file" "$timing_file"

      return 0
    elif [ "$proof_rc" -eq 3 ]; then
      return 1
    elif [ "$proof_rc" -eq 2 ]; then
      case_error "copy_proof_parse_error"
      return 1
    fi
  done

  return 1
}

timing_record_action() {
  local action="$1"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local timing_file="$base_dir/timing.json"
  local t_act
  t_act="$(date +%s%N)"
  local tmp_file="$timing_file.$$.tmp"
  if [ -f "$timing_file" ]; then
    jq \
      --arg act "$action" \
      --argjson t_act "$t_act" \
      '. + {action: $act, t_action_ns: $t_act}' \
      "$timing_file" > "$tmp_file" 2>/dev/null && mv "$tmp_file" "$timing_file"
  else
    jq -n \
      --arg act "$action" \
      --argjson t_act "$t_act" \
      '{main_name: null, job_id: null, invocation_id: null, t_send_ns: 0, proof: null, t_action_ns: $t_act, action: $act, t_recv_ns: 0, overlap: null}' \
      > "$tmp_file" && mv "$tmp_file" "$timing_file"
  fi
}

verify_copy_overlap() {
  local main_name="${1:-}"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local timing_file="$base_dir/timing.json"

  if [ ! -f "$timing_file" ]; then
    case_error "timing_incomplete"
    return 1
  fi

  if [ -z "$main_name" ]; then
    main_name="$(jq -r '.main_name // empty' "$timing_file" 2>/dev/null || echo "")"
  fi

  local meta_file="$base_dir/responses/${main_name}.meta.json"
  if [ ! -f "$meta_file" ]; then
    case_error "timing_incomplete"
    return 1
  fi

  local t_send_ns t_recv_ns
  t_send_ns="$(jq -r '.t_send_ns // empty' "$meta_file" 2>/dev/null || echo "")"
  t_recv_ns="$(jq -r '.t_recv_ns // empty' "$meta_file" 2>/dev/null || echo "")"
  if [ -z "$t_send_ns" ] || [ -z "$t_recv_ns" ] || [ "$t_send_ns" = "null" ] || [ "$t_recv_ns" = "null" ]; then
    case_error "timing_incomplete"
    return 1
  fi

  local t_action_ns
  t_action_ns="$(jq -r '.t_action_ns // empty' "$timing_file" 2>/dev/null || echo "")"
  if [ -z "$t_action_ns" ] || [ "$t_action_ns" = "null" ] || [ "$t_action_ns" -eq 0 ]; then
    case_error "timing_incomplete"
    return 1
  fi

  local overlap=false
  if [ "$t_action_ns" -lt "$t_recv_ns" ]; then
    overlap=true
  fi

  local tmp_file="$timing_file.$$.tmp"
  jq \
    --argjson send "$t_send_ns" \
    --argjson recv "$t_recv_ns" \
    --argjson ov "$overlap" \
    '. + {t_send_ns: $send, t_recv_ns: $recv, overlap: $ov}' \
    "$timing_file" > "$tmp_file" && mv "$tmp_file" "$timing_file"

  if [ "$overlap" != "true" ]; then
    mark_inconclusive "completed_before_action"
    return 3
  fi
  return 0
}

fill_log_records() {
  local inv_id="$1"
  local b="$2"
  local bid="$3"
  shift 3
  local name="${!#}"
  local concurrency="${@: $#-1:1}"
  local count="${@: $#-2:1}"
  local -a objs=("${@: 1: $#-3}")
  if [ "${#objs[@]}" -eq 1 ]; then
    local raw_objs="${objs[0]}"
    IFS=', ' read -r -a objs <<< "$raw_objs"
  fi

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local ramp_dir="$base_dir/ramp"
  local cmd_dir="$base_dir/commands"
  mkdir -p "$ramp_dir" "$cmd_dir"

  local input_file="$ramp_dir/${name}.input.jsonl"
  local summary_file="$ramp_dir/${name}.summary.json"

  python3 -c "
import json, sys
count = int(sys.argv[1])
b = sys.argv[2]
bid = sys.argv[3]
target = sys.argv[4]
out_f = sys.argv[5]
objs = sys.argv[6:]
with open(out_f, 'w') as f:
    for i in range(count):
        obj = objs[i % len(objs)]
        row = {'tenant': '', 'bucket': b, 'bucket_id': bid, 'object': obj, 'version_id': '', 'target': target}
        f.write(json.dumps(row) + '\n')
" "$count" "$b" "$bid" "$COLD_CLASS" "$input_file" "${objs[@]}"

  local sock="$(case_run_dir)/transition.sock"
  if [ ! -S "$sock" ] && [ -n "${CURRENT_DAEMON_INV_DIR:-}" ] && [ -S "$CURRENT_DAEMON_INV_DIR/transition.sock" ]; then
    sock="$CURRENT_DAEMON_INV_DIR/transition.sock"
  fi

  local seq_str
  seq_str="$(next_seq)"
  local cmd_file="$cmd_dir/${seq_str}-ramp.cmd"
  local out_file="$cmd_dir/${seq_str}-ramp.out"
  local err_file="$cmd_dir/${seq_str}-ramp.err"
  local rc_file="$cmd_dir/${seq_str}-ramp.rc"

  local cmd=("$RAMP_BIN" --socket "$sock" --input "$input_file" --concurrency "$concurrency" --timeout 30s --summary-json "$summary_file")
  echo "${cmd[*]}" > "$cmd_file"

  local rc=0
  "${cmd[@]}" > "$out_file" 2> "$err_file" || rc=$?
  echo "$rc" > "$rc_file"

  if [ $rc -ne 0 ]; then
    case_error "ramp_failed"
    return 1
  fi

  if [ ! -f "$summary_file" ]; then
    record_assertion "FAIL" "fill_unexpected" "missing_summary" "summary_file" "$summary_file"
    return 1
  fi

  local assert_ok=1
  local attempts
  attempts="$(jq -r '.transition_attempts // 0' "$summary_file" 2>/dev/null || echo 0)"
  if [ "$attempts" -lt "$count" ]; then
    assert_ok=0
  fi

  local te_sum
  te_sum="$(jq -r '(.transport_errors // {}) | [to_entries[].value] | add // 0' "$summary_file" 2>/dev/null || echo 0)"
  if [ "$te_sum" -ne 0 ]; then
    assert_ok=0
  fi

  local bad_outcomes
  bad_outcomes="$(jq -r '(.transition_attempts_by_outcome // {}) | keys - ["ALREADY_IN_TARGET", "BUSY"] | length' "$summary_file" 2>/dev/null || echo 1)"
  if [ "$bad_outcomes" -ne 0 ]; then
    assert_ok=0
  fi

  if [ $assert_ok -eq 1 ]; then
    record_assertion "PASS" "fill_summary_valid" "valid" "valid" "$summary_file"
  else
    record_assertion "FAIL" "fill_unexpected" "invalid" "valid" "$summary_file"
    return 1
  fi

  return 0
}

get_proven_tail_set() {
  local b="$1"
  local k="$2"
  local layout="$3"
  local expected_parts="${4:-0}"
  local part_size="${5:-0}"
  local upload_id="${6:-}"
  local var_pool="$7"
  local var_prefix="$8"
  local var_oids="$9"
  local var_selected="${10}"
  local label="${11:-default}"

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local stat_file="$base_dir/object_stat_${label}.json"
  local radoslist_file="$base_dir/radoslist_${label}.txt"
  local manifest_fields_file="$base_dir/manifest_fields_${label}.json"
  local tail_stats_dir="$base_dir/tail_stats_${label}"
  mkdir -p "$tail_stats_dir"

  # 1. object stat
  local stat_out=""
  local stat_rc=0
  stat_out="$(radmin object stat --bucket "$b" --object "$k" 2>/dev/null)" || stat_rc=$?
  if [ $stat_rc -ne 0 ] || ! echo "$stat_out" | jq -e . >/dev/null 2>&1; then
    echo "tail_not_proven: object stat failed or invalid JSON (rc=$stat_rc)" >&2
    return 1
  fi
  echo "$stat_out" > "$stat_file"

  # Read and save actual field paths into manifest_fields_<label>.json
  local obj_size head_size stripe_size prefix tail_marker prule
  obj_size="$(jq -r '.accounted_size // .size // empty' "$stat_file")"
  head_size="$(jq -r '.manifest.head_size // empty' "$stat_file")"
  stripe_size="$(jq -r '.manifest.rules[0].val.stripe_max_size // .manifest.stripe_max_size // .manifest.begin_iter.stripe_size // empty' "$stat_file")"
  prefix="$(jq -r '.manifest.prefix // empty' "$stat_file")"
  tail_marker="$(jq -r '.manifest.tail_placement.bucket.marker // .manifest.tail_bucket.marker // .manifest.tail_placement.bucket_marker // empty' "$stat_file")"
  prule="$(jq -r '.manifest.tail_placement.placement_rule // "default-placement"' "$stat_file")"

  if [ -z "$obj_size" ] || [ -z "$head_size" ] || [ -z "$stripe_size" ] || [ -z "$prefix" ] || [ -z "$tail_marker" ]; then
    echo "tail_not_proven: missing required manifest fields in object stat" >&2
    return 1
  fi

  # Resolve pool from zone placement without hardcoded fallback
  local zone_out=""
  local zone_rc=0
  zone_out="$(radmin zone get 2>/dev/null)" || zone_rc=$?
  if [ $zone_rc -ne 0 ] || ! echo "$zone_out" | jq -e . >/dev/null 2>&1; then
    echo "tail_not_proven: radmin zone get failed or invalid JSON (rc=$zone_rc)" >&2
    return 1
  fi
  local pool=""
  pool="$(echo "$zone_out" | jq -r --arg r "$prule" '.placement_pools[] | select(.key == $r) | .val.storage_classes.STANDARD.data_pool // .val.data_pool // empty' 2>/dev/null || true)"
  if [ -z "$pool" ] || [ "$pool" = "null" ]; then
    echo "tail_not_proven: could not resolve tail pool from zone placement for rule $prule" >&2
    return 1
  fi

  jq -n \
    --arg obj_size "$obj_size" \
    --arg head_size "$head_size" \
    --arg stripe_size "$stripe_size" \
    --arg prefix "$prefix" \
    --arg tail_marker "$tail_marker" \
    --arg placement_rule "$prule" \
    --arg pool "$pool" \
    '{obj_size: $obj_size, head_size: $head_size, stripe_size: $stripe_size, prefix: $prefix, tail_marker: $tail_marker, placement_rule: $placement_rule, resolved_pool: $pool}' \
    > "$manifest_fields_file"

  # Layout validation
  if [ "$layout" = "multipart" ]; then
    local expected_mp_prefix="${k}.${upload_id}"
    if [ "$prefix" != "$expected_mp_prefix" ] || [ "$head_size" -ne 0 ]; then
      echo "tail_not_proven: multipart prefix ($prefix != $expected_mp_prefix) or head_size ($head_size != 0)" >&2
      return 1
    fi
  fi

  # 2. bucket radoslist
  local radoslist_out=""
  local radoslist_rc=0
  radoslist_out="$(radmin bucket radoslist --bucket "$b" 2>/dev/null)" || radoslist_rc=$?
  if [ $radoslist_rc -ne 0 ]; then
    echo "tail_not_proven: bucket radoslist failed (rc=$radoslist_rc)" >&2
    return 1
  fi
  echo "$radoslist_out" > "$radoslist_file"

  local head_oid="${tail_marker}_${k}"
  local tail_set=()

  # Grammar check per §9.1
  # M = tail_marker, P = prefix
  if [ "$layout" = "atomic" ]; then
    local shadow_pfx="${tail_marker}__shadow_${prefix}"
    while IFS= read -r line; do
      [ -z "$line" ] && continue
      if [ "$line" = "$head_oid" ]; then
        continue # exclude head oid
      fi
      if [[ "$line" == "$shadow_pfx"* ]]; then
        local s="${line#"$shadow_pfx"}"
        if [[ "$s" =~ ^[1-9][0-9]*$ ]]; then
          tail_set+=("$line")
        else
          echo "tail_not_proven: atomic shadow suffix '$s' invalid in oid $line" >&2
          return 1
        fi
      else
        echo "tail_not_proven: oid '$line' does not match atomic grammar or head" >&2
        return 1
      fi
    done < "$radoslist_file"

    local exp_count
    exp_count="$(python3 -c "import math; print(math.ceil(($obj_size - $head_size) / float($stripe_size)))")"
    if [ "${#tail_set[@]}" -ne "$exp_count" ] || [ "$exp_count" -le 0 ]; then
      echo "tail_not_proven: atomic tail count ${#tail_set[@]} != expected $exp_count" >&2
      return 1
    fi

  elif [ "$layout" = "multipart" ]; then
    while IFS= read -r line; do
      [ -z "$line" ] && continue
      if [ "$line" = "$head_oid" ]; then
        continue # exclude head oid
      fi
      local matched=0
      # Check M__multipart_P.<n> where n in 1..expected_parts
      local mp_base="${tail_marker}__multipart_${prefix}."
      local sh_base="${tail_marker}__shadow_${prefix}."
      if [[ "$line" == "$mp_base"* ]]; then
        local n="${line#"$mp_base"}"
        if [[ "$n" =~ ^[1-9][0-9]*$ ]] && [ "$n" -ge 1 ] && [ "$n" -le "$expected_parts" ]; then
          matched=1
          tail_set+=("$line")
        fi
      elif [[ "$line" == "$sh_base"* ]]; then
        # Format: M__shadow_P.<n>_<s>
        local rest="${line#"$sh_base"}"
        if [[ "$rest" =~ ^([1-9][0-9]*)_([1-9][0-9]*)$ ]]; then
          local n="${BASH_REMATCH[1]}"
          local s="${BASH_REMATCH[2]}"
          if [ "$n" -ge 1 ] && [ "$n" -le "$expected_parts" ]; then
            matched=1
            tail_set+=("$line")
          fi
        fi
      fi
      if [ $matched -ne 1 ]; then
        echo "tail_not_proven: multipart oid '$line' does not match grammar" >&2
        return 1
      fi
    done < "$radoslist_file"

    local exp_count
    exp_count="$(python3 -c "import math; parts = int('$expected_parts'); psize = int('$part_size'); stripe = int('$stripe_size'); print(parts * math.ceil(psize / float(stripe)))")"
    if [ "${#tail_set[@]}" -ne "$exp_count" ] || [ "$exp_count" -le 0 ]; then
      echo "tail_not_proven: multipart tail count ${#tail_set[@]} != expected $exp_count" >&2
      return 1
    fi
  else
    echo "tail_not_proven: unsupported layout '$layout'" >&2
    return 1
  fi

  # Stat every oid in pool
  for oid in "${tail_set[@]}"; do
    local s_rc=0
    rados_tool -p "$pool" stat "$oid" > "$tail_stats_dir/${oid}.txt" 2>&1 || s_rc=$?
    if [ $s_rc -ne 0 ]; then
      echo "tail_not_proven: rados stat failed on tail oid $oid (rc=$s_rc)" >&2
      return 1
    fi
  done

  # Select oid (H8a only, atomic: smallest s >= 2)
  local sel_oid=""
  if [ "$layout" = "atomic" ]; then
    local sel_num=999999999
    for oid in "${tail_set[@]}"; do
      local s="${oid#"$shadow_pfx"}"
      if [[ "$s" =~ ^[1-9][0-9]*$ ]]; then
        if [ "$s" -ge 2 ] && [ "$s" -lt "$sel_num" ]; then
          sel_num="$s"
          sel_oid="$oid"
        fi
      fi
    done
    if [ -z "$sel_oid" ]; then
      echo "tail_not_proven: no atomic oid with s >= 2" >&2
      return 1
    fi
    echo "selected_oid=$sel_oid suffix=$sel_num reason=smallest_numeric_suffix_ge_2" > "$base_dir/selected_tail_oid_${label}.txt"
  fi

  if [ -n "$var_pool" ]; then
    local -n _ref_pool="$var_pool"
    _ref_pool="$pool"
  fi
  if [ -n "$var_prefix" ]; then
    local -n _ref_prefix="$var_prefix"
    _ref_prefix="$prefix"
  fi
  if [ -n "$var_oids" ]; then
    local -n _ref_oids="$var_oids"
    _ref_oids=("${tail_set[@]}")
  fi
  if [ -n "$var_selected" ]; then
    local -n _ref_selected="$var_selected"
    _ref_selected="$sel_oid"
  fi

  return 0
}

obj_stat() {
  if [ "$#" -lt 4 ]; then
    echo "ERROR: obj_stat requires 4 arguments: <bucket> <key> <version|-> <label>" >&2
    case_error "obj_stat_args_invalid"
    return 1
  fi
  local b="$1"
  local k="$2"
  local ver="$3"
  local label="$4"

  local seq_str
  seq_str="$(next_seq)"
  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local stat_dir="$base_dir/stat"
  mkdir -p "$stat_dir"

  local out_file="$stat_dir/${seq_str}-${label}.json"
  local err_file="$stat_dir/${seq_str}-${label}.err"
  local index_file="$stat_dir/index.jsonl"

  local cmd=(radmin object stat --bucket "$b" --object "$k")
  if [ "$ver" != "-" ] && [ -n "$ver" ]; then
    cmd+=(--object-version "$ver")
  fi

  local rc=0
  local stat_out=""
  stat_out="$("${cmd[@]}" 2>"$err_file")" || rc=$?

  local recorded_rc=0
  if [ $rc -eq 0 ]; then
    echo "$stat_out" > "$out_file"
    recorded_rc=0
  else
    if grep -qi -E "No such file or directory|ENOENT|not found" "$err_file" 2>/dev/null; then
      recorded_rc=2
    else
      recorded_rc=1
    fi
    echo "{}" > "$out_file"
  fi

  local idx_line
  idx_line="$(jq -nc \
    --arg seq "$seq_str" \
    --arg lbl "$label" \
    --arg bucket "$b" \
    --arg key "$k" \
    --arg version "$ver" \
    --argjson rc "$recorded_rc" \
    '{"seq": $seq, "label": $lbl, "bucket": $bucket, "key": $key, "version": $version, "rc": $rc}')"
  echo "$idx_line" >> "$index_file"

  # Maintain backward-compatible stat.json
  cp "$out_file" "$base_dir/stat.json" 2>/dev/null || true
  cp "$err_file" "$base_dir/stat.err" 2>/dev/null || true

  if [ -f "$out_file" ]; then
    cat "$out_file"
  fi
  return "$recorded_rc"
}

# Assertions per FIX_v4 §6.6 and FIX_v5 §6.4
record_assertion() {
  local status="$1"
  local label="$2"
  local actual="$3"
  local expected="$4"
  local evidence="$5"

  echo "$status $label actual=<$actual> expected=<$expected> evidence=<$evidence>" >> "$CURRENT_CASE_DIR/assertions.txt"
  if [ "$status" = "PASS" ]; then
    PASS_COUNT=$((PASS_COUNT + 1))
  elif [ "$status" = "NOT_RUN" ]; then
    :
  else
    FAIL_COUNT=$((FAIL_COUNT + 1))
    CASE_STATUS="FAIL"
  fi
}

record_s3_assertion() {
  local status="$1"
  local label="$2"
  local b="$3"
  local k="$4"
  local ver="$5"
  local phase="$6"
  local actual="$7"
  local expected="$8"
  local evidence="${9:-}"

  record_assertion "$status" "$label" "$actual" "$expected" "$evidence"

  if [ -n "${CURRENT_CASE_DIR:-}" ]; then
    local seq_str
    seq_str="$(next_seq)"
    local line
    line="$(jq -nc \
      --arg seq "$seq_str" \
      --arg lbl "$label" \
      --arg bucket "$b" \
      --arg key "$k" \
      --arg version "$ver" \
      --arg phase "$phase" \
      --arg status "$status" \
      --arg actual "$actual" \
      --arg expected "$expected" \
      '{"seq": $seq, "label": $lbl, "bucket": $bucket, "key": $key, "version": $version, "phase": $phase, "status": $status, "actual": $actual, "expected": $expected}')"
    echo "$line" >> "$CURRENT_CASE_DIR/s3_assertions.jsonl"
  fi
}

assert_cli_exit() {
  local resp_source="$1"
  local expected="$2"
  local actual=""
  if [ -f "$resp_source" ]; then
    actual="$(cat "$resp_source")"
  else
    actual="$resp_source"
  fi
  if [ "$actual" = "$expected" ]; then
    record_assertion "PASS" "cli_exit" "$actual" "$expected" "$resp_source"
  else
    record_assertion "FAIL" "cli_exit" "$actual" "$expected" "$resp_source"
  fi
}

assert_eq() {
  local label="$1"
  local actual="$2"
  local expected="$3"
  local evidence="${4:-}"
  if [ "$actual" = "$expected" ]; then
    record_assertion "PASS" "$label" "$actual" "$expected" "$evidence"
  else
    record_assertion "FAIL" "$label" "$actual" "$expected" "$evidence"
  fi
}

assert_response() {
  local resp_file="$1"
  shift

  local json_data=""
  if [ -f "$resp_file" ]; then
    json_data="$(cat "$resp_file")"
  else
    json_data="$resp_file"
  fi

  if ! echo "$json_data" | jq -e . >/dev/null 2>&1; then
    record_assertion "FAIL" "response_json" "invalid_json" "valid_json" "$resp_file"
    return 0
  fi

  while [ $# -gt 0 ]; do
    local pair="$1"
    shift
    local k="${pair%%=*}"
    local expected="${pair#*=}"

    local actual=""
    case "$k" in
      outcome)
        local t
        t="$(echo "$json_data" | jq -r 'if has("outcome") then (.outcome | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_outcome" "field_missing:outcome" "$expected" "$resp_file"
          continue
        elif [ "$t" != "string" ]; then
          record_assertion "FAIL" "response_outcome" "field_type:outcome" "$expected" "$resp_file"
          continue
        fi
        actual="$(echo "$json_data" | jq -r '.outcome')"
        ;;
      error_code)
        local t
        t="$(echo "$json_data" | jq -r 'if has("error_code") then (.error_code | type) elif (has("error") and (.error | type == "object") and (.error | has("code"))) then (.error.code | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_error_code" "field_missing:error_code" "$expected" "$resp_file"
          continue
        elif [ "$t" != "number" ]; then
          record_assertion "FAIL" "response_error_code" "field_type:error_code" "$expected" "$resp_file"
          continue
        fi
        actual="$(echo "$json_data" | jq -r '.error_code // .error.code')"
        ;;
      present)
        local t
        t="$(echo "$json_data" | jq -r 'if has("snapshot_present") then (.snapshot_present | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_present" "field_missing:snapshot_present" "$expected" "$resp_file"
          continue
        elif [ "$t" != "boolean" ]; then
          record_assertion "FAIL" "response_present" "field_type:snapshot_present" "$expected" "$resp_file"
          continue
        fi
        local val
        val="$(echo "$json_data" | jq -r '.snapshot_present')"
        if [ "$val" = "true" ]; then actual="1"; else actual="0"; fi
        ;;
      id_tag)
        local t
        t="$(echo "$json_data" | jq -r 'if has("id_tag_real") then (.id_tag_real | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_id_tag" "field_missing:id_tag_real" "$expected" "$resp_file"
          continue
        elif [ "$t" != "boolean" ]; then
          record_assertion "FAIL" "response_id_tag" "field_type:id_tag_real" "$expected" "$resp_file"
          continue
        fi
        local val
        val="$(echo "$json_data" | jq -r '.id_tag_real')"
        if [ "$val" = "true" ]; then actual="1"; else actual="0"; fi
        ;;
      current)
        local t
        t="$(echo "$json_data" | jq -r 'if has("is_current") then (.is_current | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_current" "field_missing:is_current" "$expected" "$resp_file"
          continue
        elif [ "$t" != "boolean" ]; then
          record_assertion "FAIL" "response_current" "field_type:is_current" "$expected" "$resp_file"
          continue
        fi
        local val
        val="$(echo "$json_data" | jq -r '.is_current')"
        if [ "$val" = "true" ]; then actual="1"; else actual="0"; fi
        ;;
      mtime_ns)
        local t
        t="$(echo "$json_data" | jq -r 'if has("mtime_ns") then (.mtime_ns | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_mtime_ns" "field_missing:mtime_ns" "$expected" "$resp_file"
          continue
        elif [ "$t" != "string" ]; then
          record_assertion "FAIL" "response_mtime_ns" "field_type:mtime_ns" "$expected" "$resp_file"
          continue
        fi
        actual="$(echo "$json_data" | jq -r '.mtime_ns')"
        ;;
      storage_class)
        local t
        t="$(echo "$json_data" | jq -r 'if has("storage_class") then (.storage_class | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_storage_class" "field_missing:storage_class" "$expected" "$resp_file"
          continue
        elif [ "$t" != "string" ]; then
          record_assertion "FAIL" "response_storage_class" "field_type:storage_class" "$expected" "$resp_file"
          continue
        fi
        actual="$(echo "$json_data" | jq -r '.storage_class')"
        ;;
      job)
        local t
        t="$(echo "$json_data" | jq -r 'if has("job_id") then (.job_id | type) else "missing" end')"
        if [ "$t" = "missing" ]; then
          record_assertion "FAIL" "response_job" "field_missing:job_id" "$expected" "$resp_file"
          continue
        elif [ "$t" != "string" ]; then
          record_assertion "FAIL" "response_job" "field_type:job_id" "$expected" "$resp_file"
          continue
        fi
        actual="$(echo "$json_data" | jq -r '.job_id')"
        ;;
      *)
        actual="$(echo "$json_data" | jq -r ".$k // empty")"
        ;;
    esac

    if [ "$actual" = "$expected" ]; then
      record_assertion "PASS" "response_$k" "$actual" "$expected" "$resp_file"
    else
      record_assertion "FAIL" "response_$k" "$actual" "$expected" "$resp_file"
    fi
  done
}

assert_decision() {
  local inv_id=""
  local job_id=""
  local expected_decision=""
  local daemon_out=""

  if [ "$#" -ge 3 ]; then
    if [[ "$3" == *"/"* ]] || [[ "$3" == *".stdout" ]]; then
      job_id="$1"
      expected_decision="$2"
      daemon_out="$3"
    else
      inv_id="$1"
      job_id="$2"
      expected_decision="$3"
    fi
  elif [ "$#" -eq 2 ]; then
    job_id="$1"
    expected_decision="$2"
    inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  else
    echo "ERROR: assert_decision requires at least 2 arguments" >&2
    return 1
  fi

  if [ -z "$daemon_out" ]; then
    if [[ "$inv_id" != [0-9][0-9]-* ]]; then
      if [ -n "${CURRENT_DAEMON_INV_ID:-}" ] && [[ "${CURRENT_DAEMON_INV_ID}" == [0-9][0-9]-"$inv_id" ]]; then
        inv_id="${CURRENT_DAEMON_INV_ID}"
      elif [ -d "$CURRENT_CASE_DIR/daemon/01-$inv_id" ]; then
        inv_id="01-$inv_id"
      fi
    fi
    local inv_dir="$CURRENT_CASE_DIR/daemon/$inv_id"
    daemon_out="$inv_dir/stdout"
  fi

  local is_stopped=0
  if [ -n "$inv_id" ]; then
    local inv_dir="$CURRENT_CASE_DIR/daemon/$inv_id"
    if [ -f "$inv_dir/exit_code" ]; then
      is_stopped=1
    fi
  fi

  local extra_flags=()
  if [ "$is_stopped" -eq 1 ]; then
    extra_flags+=(--after-stop)
  fi

  local poll_out
  local rc=0
  poll_out="$(python3 "$SCRIPT_DIR/log_poll.py" --file "$daemon_out" --job "$job_id" --deadline-s 5 "${extra_flags[@]}" 2>&1)" || rc=$?

  if [ $rc -eq 0 ]; then
    local actual_decision
    actual_decision="$(echo "$poll_out" | jq -r '.decision // empty')"
    if [ "$actual_decision" = "$expected_decision" ]; then
      record_assertion "PASS" "decision" "$actual_decision" "$expected_decision" "$daemon_out"
    else
      record_assertion "FAIL" "decision" "$actual_decision" "$expected_decision" "$daemon_out"
    fi
  elif [ "$is_stopped" -eq 0 ] && [ $rc -eq 1 ]; then
    mkdir -p "${CURRENT_CASE_DIR:-}"
    printf "%s\t%s\t%s\n" "$inv_id" "$job_id" "$expected_decision" >> "${CURRENT_CASE_DIR:-}/pending_decisions.tsv"
  elif [ $rc -eq 10 ]; then
    if [ "${CASE_ALLOW_LOG_DROP:-0}" = "1" ]; then
      mark_inconclusive "log record dropped"
    else
      record_assertion "FAIL" "decision" "dropped" "$expected_decision" "$daemon_out"
    fi
  elif [ $rc -eq 2 ]; then
    record_assertion "FAIL" "decision" "invalid_json" "$expected_decision" "$daemon_out"
  else
    record_assertion "FAIL" "decision" "missing" "$expected_decision" "$daemon_out"
  fi
}

assert_s3_object() {
  local b="$1"
  local k="$2"
  shift 2

  local ver="-"
  local expected_class=""
  local expected_md5=""
  local phase="final"

  while [ $# -gt 0 ]; do
    local pair="$1"
    shift
    local pk="${pair%%=*}"
    local pv="${pair#*=}"
    case "$pk" in
      version) ver="$pv" ;;
      class) expected_class="$pv" ;;
      md5) expected_md5="$pv" ;;
      phase) phase="$pv" ;;
    esac
  done
  [ -z "$ver" ] && ver="-"

  # Verify class via head-object
  local head_args=(head-object --bucket "$b" --key "$k")
  if [ "$ver" != "-" ] && [ -n "$ver" ]; then
    head_args+=("--version-id=$ver")
  fi
  local head_out=""
  local head_rc=0
  head_out="$(s3 "${head_args[@]}")" || head_rc=$?

  local class_pass=1
  local actual_class=""
  if [ $head_rc -ne 0 ] || ! echo "$head_out" | jq -e . >/dev/null 2>&1; then
    actual_class="head_error(rc=$head_rc)"
    class_pass=0
  else
    actual_class="$(echo "$head_out" | jq -r '.StorageClass // "STANDARD"')"
    if [ "$actual_class" != "$expected_class" ]; then
      class_pass=0
    fi
  fi

  # Verify MD5 via GET (only if expected_md5 is provided)
  local md5_pass=1
  local actual_md5=""
  if [ -n "$expected_md5" ]; then
    if [ $class_pass -eq 1 ]; then
      local content_length
      content_length="$(echo "$head_out" | jq -r '.ContentLength // -1')"

      local tmp_dir="${TMPDIR:-/tmp}"
      local tmp_file
      tmp_file="$(mktemp "$tmp_dir/get_obj.XXXXXX")"
      local get_args=(get-object --bucket "$b" --key "$k")
      if [ "$ver" != "-" ] && [ -n "$ver" ]; then
        get_args+=("--version-id=$ver")
      fi
      get_args+=("$tmp_file")

      local get_rc=0
      s3 "${get_args[@]}" >/dev/null 2>&1 || get_rc=$?

      if [ $get_rc -eq 0 ] && [ -f "$tmp_file" ]; then
        local actual_size
        actual_size="$(stat -c %s "$tmp_file" 2>/dev/null || echo -1)"
        if [ "$actual_size" -eq "$content_length" ]; then
          actual_md5="$(md5sum "$tmp_file" | cut -d' ' -f1)"
        else
          actual_md5="size_mismatch($actual_size!=$content_length)"
        fi
      else
        actual_md5="get_error(rc=$get_rc)"
      fi
      rm -f "$tmp_file"

      if [ "$actual_md5" != "$expected_md5" ]; then
        md5_pass=0
      fi
    else
      actual_md5="skipped_head_failed"
      md5_pass=0
    fi
  fi

  if [ $class_pass -eq 1 ]; then
    record_assertion "PASS" "s3_class" "$actual_class" "$expected_class" "head-object key=$k version=$ver"
  else
    record_assertion "FAIL" "s3_class" "$actual_class" "$expected_class" "head-object key=$k version=$ver"
  fi

  if [ -n "$expected_md5" ]; then
    if [ $md5_pass -eq 1 ]; then
      record_assertion "PASS" "s3_md5" "$actual_md5" "$expected_md5" "get-object key=$k version=$ver"
    else
      record_assertion "FAIL" "s3_md5" "$actual_md5" "$expected_md5" "get-object key=$k version=$ver"
    fi
  fi

  local s3_status="PASS"
  if [ $class_pass -ne 1 ] || [ $md5_pass -ne 1 ]; then
    s3_status="FAIL"
  fi
  local s3_actual
  local s3_expected
  if [ -n "$expected_md5" ]; then
    s3_actual="${actual_class}/${actual_md5}"
    s3_expected="${expected_class}/${expected_md5}"
  else
    s3_actual="${actual_class}/-"
    s3_expected="${expected_class}/-"
  fi

  if [ -n "${CURRENT_CASE_DIR:-}" ]; then
    local seq_str
    seq_str="$(next_seq)"
    local line
    line="$(jq -nc \
      --arg seq "$seq_str" \
      --arg lbl "s3_object" \
      --arg bucket "$b" \
      --arg key "$k" \
      --arg version "$ver" \
      --arg phase "$phase" \
      --arg status "$s3_status" \
      --arg actual "$s3_actual" \
      --arg expected "$s3_expected" \
      '{"seq": $seq, "label": $lbl, "bucket": $bucket, "key": $key, "version": $version, "phase": $phase, "status": $status, "actual": $actual, "expected": $expected}')"
    echo "$line" >> "$CURRENT_CASE_DIR/s3_assertions.jsonl"
  fi
}

list_versions_strict() {
  local b="$1"
  local k="$2"
  local out_file_var="$3"
  local err_var="$4"

  local base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  local seq_str
  seq_str="$(next_seq)"
  local list_raw="$base_dir/list_versions_${seq_str}.json"

  local list_rc=0
  s3 list-object-versions --bucket "$b" --prefix "$k" --max-keys 1000 --no-paginate > "$list_raw" 2>&1 || list_rc=$?
  if [ $list_rc -ne 0 ]; then
    printf -v "$err_var" "%s" "list_error"
    printf -v "$out_file_var" "%s" "$list_raw"
    return 1
  fi

  # Validate stdout: must be single JSON object, IsTruncated: false,
  # Versions and DeleteMarkers if present must be array of objects with Key and VersionId strings.
  local schema_check
  schema_check="$(jq -re '
    if type != "object" then
      "list_invalid"
    elif (.IsTruncated | type != "boolean" or . == true) then
      "list_truncated"
    elif (has("Versions") and (.Versions | (type != "array" or any(.[]; type != "object" or (.Key | type != "string") or (.VersionId | type != "string"))))) then
      "list_schema"
    elif (has("DeleteMarkers") and (.DeleteMarkers | (type != "array" or any(.[]; type != "object" or (.Key | type != "string") or (.VersionId | type != "string"))))) then
      "list_schema"
    else
      "ok"
    end
  ' "$list_raw" 2>/dev/null || echo "list_invalid")"

  if [ "$schema_check" != "ok" ]; then
    printf -v "$err_var" "%s" "$schema_check"
    printf -v "$out_file_var" "%s" "$list_raw"
    return 1
  fi

  printf -v "$out_file_var" "%s" "$list_raw"
  printf -v "$err_var" "%s" ""
  return 0
}

assert_s3_absent() {
  local b="$1"
  local k="$2"
  shift 2

  local ver="-"
  local data_only=0
  local phase="final"
  while [ $# -gt 0 ]; do
    local pair="$1"
    shift
    local pk="${pair%%=*}"
    local pv="${pair#*=}"
    case "$pk" in
      version) ver="$pv" ;;
      data_only) data_only="$pv" ;;
      phase) phase="$pv" ;;
    esac
  done
  [ -z "$ver" ] && ver="-"

  if [ "${CASE_ID:-}" = "N6" ]; then
    data_only=1
  fi

  # 1. head-object (with --version-id if present) must fail with HTTP 404
  local head_args=(head-object --bucket "$b" --key "$k")
  if [ "$ver" != "-" ] && [ -n "$ver" ]; then
    head_args+=("--version-id=$ver")
  fi

  local head_err=""
  local head_rc=0
  head_err="$({ s3 "${head_args[@]}" >/dev/null; } 2>&1)" || head_rc=$?

  if [ $head_rc -eq 0 ]; then
    record_s3_assertion "FAIL" "s3_absent" "$b" "$k" "$ver" "$phase" "present_in_head" "absent" "head-object"
    return 0
  fi

  if ! echo "$head_err" | grep -q -E '\(404\)|Not Found'; then
    record_s3_assertion "FAIL" "s3_absent" "$b" "$k" "$ver" "$phase" "head_error" "404" "head-object:$head_err"
    return 0
  fi

  # 2. list_versions_strict
  local list_json=""
  local list_err=""
  if ! list_versions_strict "$b" "$k" list_json list_err; then
    record_s3_assertion "FAIL" "s3_absent" "$b" "$k" "$ver" "$phase" "$list_err" "valid_listing" "$list_json"
    return 0
  fi

  # 3. Match count via single jq query
  local match_count
  local jq_rc=0
  match_count="$(jq -re --arg k "$k" --arg v "$ver" --argjson data_only "$data_only" '
    ([(.Versions // [])[] | select(.Key == $k and (if $v == "-" then true elif $v == "null" then .VersionId == "null" else .VersionId == $v end))] | length) +
    (if $data_only == 1 then 0 else ([(.DeleteMarkers // [])[] | select(.Key == $k and (if $v == "-" then true elif $v == "null" then .VersionId == "null" else .VersionId == $v end))] | length) end)
  ' "$list_json")" || jq_rc=$?

  if [ $jq_rc -ne 0 ]; then
    record_s3_assertion "FAIL" "s3_absent" "$b" "$k" "$ver" "$phase" "list_query_error" "query_success" "$list_json"
    return 0
  fi

  if [ "$match_count" -eq 0 ]; then
    record_s3_assertion "PASS" "s3_absent" "$b" "$k" "$ver" "$phase" "absent" "absent" "head_and_list"
  else
    record_s3_assertion "FAIL" "s3_absent" "$b" "$k" "$ver" "$phase" "present_in_list(count=$match_count)" "absent" "$list_json"
  fi
}

assert_current_version() {
  local b="$1"
  local k="$2"
  local expected="$3"
  local phase="${4:-final}"
  if [[ "$phase" == phase=* ]]; then
    phase="${phase#phase=}"
  fi
  [ -z "$phase" ] && phase="final"

  local list_json=""
  local list_err=""
  if ! list_versions_strict "$b" "$k" list_json list_err; then
    record_s3_assertion "FAIL" "current_version" "$b" "$k" "-" "$phase" "$list_err" "$expected" "$list_json"
    return 0
  fi

  local actual=""
  local jq_rc=0
  actual="$(jq -re --arg k "$k" '
    if any((.DeleteMarkers // [])[]; .Key == $k and .IsLatest == true) then
      "delete-marker"
    else
      ([(.Versions // [])[] | select(.Key == $k and .IsLatest == true)][0].VersionId // "missing")
    end
  ' "$list_json")" || jq_rc=$?

  if [ $jq_rc -ne 0 ]; then
    record_s3_assertion "FAIL" "current_version" "$b" "$k" "-" "$phase" "list_query_error" "$expected" "$list_json"
    return 0
  fi

  if [ "$actual" = "$expected" ]; then
    record_s3_assertion "PASS" "current_version" "$b" "$k" "-" "$phase" "$actual" "$expected" "list-object-versions"
  else
    record_s3_assertion "FAIL" "current_version" "$b" "$k" "-" "$phase" "$actual" "$expected" "list-object-versions"
  fi
}

mark_inconclusive() {
  local reason="$1"
  INCONCLUSIVE_REASON="$reason"
  if [ "$CASE_STATUS" != "FAIL" ]; then
    CASE_STATUS="INCONCLUSIVE"
  fi
  echo "[INCONCLUSIVE] $reason" >> "$CURRENT_CASE_DIR/assertions.txt"
}

mark_not_run() {
  local reason="$1"
  NOT_RUN_REASON="$reason"
  if [ "$CASE_STATUS" != "FAIL" ]; then
    CASE_STATUS="NOT_RUN"
  fi
  echo "[NOT_RUN] $reason" >> "$CURRENT_CASE_DIR/assertions.txt"
}

# Case lifecycle
case_begin() {
  export CASE_ID="$1"
  export CURRENT_CASE_DIR="${IT_WS:-/tmp}/evidence/${RUN_ID:-default}/$CASE_ID"
  rm -rf "$CURRENT_CASE_DIR"
  mkdir -p "$CURRENT_CASE_DIR/responses" "$CURRENT_CASE_DIR/s3" "$CURRENT_CASE_DIR/commands" "$CURRENT_CASE_DIR/stat" "$CURRENT_CASE_DIR/daemon"
  : > "$CURRENT_CASE_DIR/commands.txt"
  : > "$CURRENT_CASE_DIR/assertions.txt"

  local rd
  rd="$(case_run_dir)"
  mkdir -p "$rd/pause"
  : > "$rd/daemon_pids"
  : > "$rd/bg_pids"
  : > "$rd/stopped_pids"
  : > "$rd/armed_hooks"
  : > "$rd/owned_buckets"
  rm -f "$rd/seq" "$rd/seq.lock" "$rd/daemon_inv_seq" "$rd/daemon_inv_seq.lock" "$rd/last_inv_dir"

  PASS_COUNT=0
  FAIL_COUNT=0
  INCONCLUSIVE_REASON=""
  NOT_RUN_REASON=""
  CASE_STATUS="UNSET"
  CASE_ALLOW_LOG_DROP=0
  CURRENT_DAEMON_INVOCATION="main"
}

case_end() {
  if [ -f "$CURRENT_CASE_DIR/pending_decisions.tsv" ]; then
    while IFS=$'\t' read -r _pid _pjob _pdec || [ -n "$_pid" ]; do
      [ -z "$_pjob" ] && continue
      record_assertion "FAIL" "decision" "decision_unresolved" "$_pdec" "pending_decisions"
    done < "$CURRENT_CASE_DIR/pending_decisions.tsv"
    rm -f "$CURRENT_CASE_DIR/pending_decisions.tsv"
  fi

  local final_status="ERROR"
  if [ "$FAIL_COUNT" -gt 0 ] || [ "$CASE_STATUS" = "FAIL" ]; then
    final_status="FAIL"
  elif [ -n "$INCONCLUSIVE_REASON" ] || [ "$CASE_STATUS" = "INCONCLUSIVE" ]; then
    final_status="INCONCLUSIVE"
  elif [ -n "$NOT_RUN_REASON" ] || [ "$CASE_STATUS" = "NOT_RUN" ]; then
    final_status="NOT_RUN"
  elif [ "$PASS_COUNT" -gt 0 ]; then
    final_status="PASS"
  else
    final_status="ERROR"
    echo "no_status" > "$CURRENT_CASE_DIR/error_reason"
  fi

  echo "$final_status" > "$CURRENT_CASE_DIR/status"
}

# Cleanup per case executed by runner per FIX_v5 §6.3 / FIX_v6 §5
cleanup_case() {
  local cid="$1"
  local rd="${IT_WS:-/tmp}/run/${RUN_ID:-default}/cases/$cid"
  local edir="${IT_WS:-/tmp}/evidence/${RUN_ID:-default}/$cid"
  export CURRENT_CASE_DIR="$edir"
  export CASE_ID="$cid"
  mkdir -p "$edir/s3" "$edir/commands"
  local clean_err=0

  local pgid=""
  [ -f "$rd/pgid" ] && pgid="$(cat "$rd/pgid" | tr -d '[:space:]')"

  # 1. Release armed hooks
  if [ -f "$rd/armed_hooks" ]; then
    while read -r hdir hname || [ -n "$hname" ]; do
      [ -z "$hname" ] && continue
      touch "$hdir/${hname}.release" 2>/dev/null || true
    done < "$rd/armed_hooks"
    rm -f "$rd/armed_hooks"
  fi
  if [ -d "$rd/pause" ]; then
    for f in "$rd/pause/"*.arm; do
      [ -f "$f" ] || continue
      local base
      base="$(basename "$f" .arm)"
      touch "$rd/pause/${base}.release" 2>/dev/null || true
    done
  fi

  # 2. SIGCONT stopped PIDs
  if [ -f "$rd/stopped_pids" ]; then
    while read -r spid || [ -n "$spid" ]; do
      [ -z "$spid" ] && continue
      kill -CONT "$spid" 2>/dev/null || true
      echo "$spid" >> "$rd/bg_pids"
    done < "$rd/stopped_pids"
    rm -f "$rd/stopped_pids"
  fi

  # 3. Kill background PIDs in registry: TERM -> wait deadline -> KILL
  if [ -f "$rd/bg_pids" ]; then
    while read -r bpid || [ -n "$bpid" ]; do
      [ -z "$bpid" ] && continue
      kill -TERM "$bpid" 2>/dev/null || true
    done < "$rd/bg_pids"

    local waited=0
    while [ $waited -lt 50 ]; do
      local alive=0
      while read -r bpid || [ -n "$bpid" ]; do
        [ -z "$bpid" ] && continue
        if kill -0 "$bpid" 2>/dev/null; then alive=1; fi
      done < "$rd/bg_pids"
      [ $alive -eq 0 ] && break
      sleep 0.1
      waited=$((waited + 1))
    done

    while read -r bpid || [ -n "$bpid" ]; do
      [ -z "$bpid" ] && continue
      if kill -0 "$bpid" 2>/dev/null; then
        kill -KILL "$bpid" 2>/dev/null || true
        wait "$bpid" 2>/dev/null || true
      fi
    done < "$rd/bg_pids"

    local remaining_bg=()
    while read -r bpid || [ -n "$bpid" ]; do
      [ -z "$bpid" ] && continue
      if kill -0 "$bpid" 2>/dev/null; then
        remaining_bg+=("$bpid")
      fi
    done < "$rd/bg_pids"
    if [ ${#remaining_bg[@]} -eq 0 ]; then
      rm -f "$rd/bg_pids"
    else
      printf "%s\n" "${remaining_bg[@]}" > "$rd/bg_pids"
    fi
  fi

  # 4. Stop daemon: TERM -> wait grace+10s -> KILL (per FIX_v6 §5.1, §5.2)
  if [ -f "$rd/daemon_pids" ] || [ -f "$rd/daemons.tsv" ]; then
    declare -A dpid_to_inv_dir
    if [ -f "$rd/daemons.tsv" ]; then
      while IFS=$'\t' read -r _dp _lp _id _dir || [ -n "$_dp" ]; do
        [ -n "$_dp" ] && dpid_to_inv_dir["$_dp"]="$_dir"
      done < "$rd/daemons.tsv"
    fi

    local dpids_to_check=()
    if [ -f "$rd/daemon_pids" ]; then
      while read -r dpid || [ -n "$dpid" ]; do
        [ -n "$dpid" ] && dpids_to_check+=("$dpid")
      done < "$rd/daemon_pids"
    fi

    for dpid in "${dpids_to_check[@]}"; do
      [ -z "$dpid" ] && continue
      local d_inv_dir="${dpid_to_inv_dir[$dpid]:-}"
      local grace_ms=1000
      if [ -n "$d_inv_dir" ] && [ -f "$d_inv_dir/config.json" ]; then
        grace_ms="$(jq -r '.shutdown_grace_ms // 1000' "$d_inv_dir/config.json" 2>/dev/null || echo 1000)"
      fi
      local max_wait_iters=$(( (grace_ms + 10000) / 100 ))

      if kill -0 "$dpid" 2>/dev/null; then
        kill -TERM "$dpid" 2>/dev/null || true
        local dwaited=0
        while kill -0 "$dpid" 2>/dev/null && [ $dwaited -lt $max_wait_iters ]; do
          sleep 0.1
          dwaited=$((dwaited + 1))
        done
        if kill -0 "$dpid" 2>/dev/null; then
          kill -KILL "$dpid" 2>/dev/null || true
          if [ -n "$d_inv_dir" ]; then
            echo "killed_by_cleanup" > "$d_inv_dir/exit_code.status"
          fi
        fi
        # NOTE: Runner only signals/kills and checks kill -0; does NOT wait non-child PID, does NOT write exit_code
      fi
    done

    local remaining_daemon=()
    for dpid in "${dpids_to_check[@]}"; do
      [ -z "$dpid" ] && continue
      if kill -0 "$dpid" 2>/dev/null; then
        remaining_daemon+=("$dpid")
      fi
    done
    if [ ${#remaining_daemon[@]} -eq 0 ]; then
      rm -f "$rd/daemon_pids"
    else
      printf "%s\n" "${remaining_daemon[@]}" > "$rd/daemon_pids"
    fi
  fi

  # 5. Process group sweep
  if [ -n "$pgid" ] && [ "$pgid" -gt 1 ]; then
    kill -TERM -"$pgid" 2>/dev/null || true
    sleep 0.2
    kill -KILL -"$pgid" 2>/dev/null || true
  fi

  # 6. Verify: kill -0 on each PID in registry and pgrep -g <pgid> is empty
  local pids_alive=0
  for pf in "$rd/bg_pids" "$rd/daemon_pids" "$rd/stopped_pids"; do
    if [ -f "$pf" ]; then
      while read -r p || [ -n "$p" ]; do
        [ -z "$p" ] && continue
        if kill -0 "$p" 2>/dev/null; then
          pids_alive=$((pids_alive + 1))
        fi
      done < "$pf"
    fi
  done

  local group_alive=0
  if [ -n "$pgid" ] && [ "$pgid" -gt 1 ]; then
    if pgrep -g "$pgid" >/dev/null 2>&1; then
      group_alive=1
    fi
  fi

  if [ $pids_alive -gt 0 ] || [ $group_alive -gt 0 ]; then
    clean_err=1
    echo "cleanup_failed" > "$edir/error_reason"
    echo "ERROR" > "$edir/status"
  fi

  # 7. Bucket cleanup
  local cleanup_mode="${IT_CLEANUP:-pass}"
  local cstatus="FAIL"
  if [ -f "$edir/status" ]; then
    cstatus="$(cat "$edir/status")"
  fi

  local clean_timeout="${IT_CLEANUP_CMD_TIMEOUT_S:-120}"

  if [ -f "$rd/owned_buckets" ]; then
    if [ "$cleanup_mode" = "never" ] || { [ "$cleanup_mode" = "pass" ] && [ "$cstatus" != "PASS" ]; }; then
      # Retain buckets for evidence
      mkdir -p "$edir"
      while read -r bucket || [ -n "$bucket" ]; do
        [ -z "$bucket" ] && continue
        local list_err=0
        if [ "${IT_SELFTEST:-0}" != "1" ] && command -v aws >/dev/null 2>&1; then
          local list_out
          list_out="$(S3_TIMEOUT="$clean_timeout" s3 list-object-versions --bucket "$bucket" 2>&1)" || list_err=$?
          if [ $list_err -eq 0 ]; then
            echo "$list_out" > "$edir/bucket_${bucket}_versions.json"
          fi
        elif [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_SELFTEST_STUB_S3:-0}" = "1" ]; then
          local list_out
          list_out="$(S3_TIMEOUT="$clean_timeout" s3 list-object-versions --bucket "$bucket" 2>&1)" || list_err=$?
          if [ $list_err -eq 0 ]; then
            echo "$list_out" > "$edir/bucket_${bucket}_versions.json"
          fi
        fi
        if [ $list_err -ne 0 ]; then
          echo "$bucket retained_list_error" >> "$edir/retained_buckets.txt"
          echo "$bucket retained_list_error" >> "${IT_WS:-/tmp}/retained_buckets.txt"
          clean_err=1
        else
          echo "$bucket" >> "$edir/retained_buckets.txt"
          echo "$bucket" >> "${IT_WS:-/tmp}/retained_buckets.txt"
        fi
      done < "$rd/owned_buckets"
    else
      # Delete buckets
      while read -r bucket || [ -n "$bucket" ]; do
        [ -z "$bucket" ] && continue
        if ! bucket_force_delete "$bucket"; then
          local list_err=0
          if [ "${IT_SELFTEST:-0}" != "1" ] && command -v aws >/dev/null 2>&1; then
            local list_out
            list_out="$(S3_TIMEOUT="$clean_timeout" s3 list-object-versions --bucket "$bucket" 2>&1)" || list_err=$?
            if [ $list_err -eq 0 ]; then
              echo "$list_out" > "$edir/bucket_${bucket}_versions.json"
            fi
          elif [ "${IT_SELFTEST:-0}" = "1" ] && [ "${IT_SELFTEST_STUB_S3:-0}" = "1" ]; then
            local list_out
            list_out="$(S3_TIMEOUT="$clean_timeout" s3 list-object-versions --bucket "$bucket" 2>&1)" || list_err=$?
            if [ $list_err -eq 0 ]; then
              echo "$list_out" > "$edir/bucket_${bucket}_versions.json"
            fi
          fi
          if [ $list_err -ne 0 ]; then
            echo "$bucket retained_list_error" >> "$edir/retained_buckets.txt"
            echo "$bucket retained_list_error" >> "${IT_WS:-/tmp}/retained_buckets.txt"
          else
            echo "$bucket" >> "$edir/retained_buckets.txt"
            echo "$bucket" >> "${IT_WS:-/tmp}/retained_buckets.txt"
          fi
          if [ "$cid" != "H8a" ]; then
            clean_err=1
          fi
        fi
      done < "$rd/owned_buckets"
    fi
  fi

  if [ $clean_err -ne 0 ]; then
    return 1
  fi
  return 0
}
