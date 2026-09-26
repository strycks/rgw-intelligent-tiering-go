#!/usr/bin/env bash
# lib.sh — Common helpers for rgw-tier-transition integration harness.
#
# Responsibility: Provides environment loading, daemon lifecycle management,
# S3/radosgw-admin operations, CLI invocation, test hook controls, and assertion logging.
# Inputs/Outputs: Environment variables in env.example -> test artifacts under $IT_WS/evidence/<case>/.
# Ownership: Shared library sourced by run.sh and case scripts.
# What it does NOT do: Does not deploy or stop the Ceph cluster itself.

set -euo pipefail

# Invariant comment: Do not log AWS credentials or Ceph secrets.
export AWS_DEFAULT_REGION="us-east-1"

require_cmd() {
  for cmd in "$@"; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
      echo "ERROR: required command '$cmd' is not installed or not in PATH" >&2
      exit 1
    fi
  done
}

require_cmd bash jq aws python3 curl

check_env() {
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
      exit 1
    fi
  done

  export COLD_CLASS="${COLD_CLASS:-COLD}"
  export PLACEMENT_ID="${PLACEMENT_ID:-default-placement}"
  export COLD_POOL="${COLD_POOL:-default.rgw.buckets.cold}"
  export IT_SOURCE_REV="${IT_SOURCE_REV:-unknown}"

  mkdir -p "$IT_WS/run" "$IT_WS/evidence" "$IT_WS/pause"
}

s3() {
  # Invariant comment: AWS credentials must not be passed as CLI arguments.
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

  local rc=0
  aws --endpoint-url "$S3_ENDPOINT" s3api "${args[@]}" || rc=$?
  if [ -n "$tmp_body" ]; then
    rm -f "$tmp_body"
  fi
  return $rc
}

radmin() {
  "$CEPH_BIN/radosgw-admin" --conf "$CEPH_CONF" "$@"
}

rados_tool() {
  "$CEPH_BIN/rados" --conf "$CEPH_CONF" "$@"
}

# Generate daemon config JSON with given overrides
it_config() {
  local out_path="$1"
  shift

  local run_dir="$IT_WS/run"
  mkdir -p "$run_dir"
  local sock_path="$run_dir/transition.sock"
  local lock_path="$run_dir/transition.lock"
  local asok_path="$run_dir/transition.asok"

  # Base config JSON
  local jq_expr="
    .socket_path = \"$sock_path\" |
    .lock_path = \"$lock_path\" |
    .admin_socket_path = \"$asok_path\" |
    .ceph_conf = \"$CEPH_CONF\" |
    .ceph_identity = \"$DAEMON_ID\" |
    .keyring_path = \"$DAEMON_KEYRING\" |
    .allowed_placement_ids = [\"$PLACEMENT_ID\"] |
    .allowed_storage_classes = [\"STANDARD\", \"$COLD_CLASS\"]
  "

  # Apply key=value overrides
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

  # Use repo config.vstart.json as template if available
  local template="/work/rgw-tier-transition/config.vstart.json"
  if [ ! -f "$template" ]; then
    template="$(dirname "${BASH_SOURCE[0]}")/../../config.vstart.json"
  fi

  jq "$jq_expr" "$template" > "$out_path"
}

DAEMON_PID=""

daemon_start() {
  local bin="$1"
  local cfg="$2"
  shift 2

  local out_file="${CURRENT_CASE_DIR:-$IT_WS}/daemon.stdout"
  local err_file="${CURRENT_CASE_DIR:-$IT_WS}/daemon.stderr"

  rm -f "$IT_WS/run/transition.sock" "$IT_WS/run/transition.lock" "$IT_WS/run/transition.asok"

  echo "Starting daemon ($bin) with config ($cfg)..."
  "$@" "$bin" --config "$cfg" > "$out_file" 2> "$err_file" &
  DAEMON_PID=$!

  # Wait up to 60s for "ready" event
  local waited=0
  while [ $waited -lt 600 ]; do
    if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
      echo "ERROR: daemon died prematurely during startup" >&2
      wait "$DAEMON_PID" 2>/dev/null || true
      return 1
    fi
    if [ -f "$out_file" ] && grep -q '"event":"ready"' "$out_file"; then
      return 0
    fi
    sleep 0.1
    waited=$((waited + 1))
  done

  echo "ERROR: timed out waiting for daemon ready event" >&2
  kill -9 "$DAEMON_PID" 2>/dev/null || true
  wait "$DAEMON_PID" 2>/dev/null || true
  return 1
}

daemon_stop() {
  local sig="${1:-SIGTERM}"
  if [ -z "${DAEMON_PID:-}" ]; then
    return 0
  fi

  if kill -0 "$DAEMON_PID" 2>/dev/null; then
    kill "-$sig" "$DAEMON_PID" 2>/dev/null || true
    local waited=0
    while kill -0 "$DAEMON_PID" 2>/dev/null && [ $waited -lt 300 ]; do
      sleep 0.1
      waited=$((waited + 1))
    done
    if kill -0 "$DAEMON_PID" 2>/dev/null; then
      kill -9 "$DAEMON_PID" 2>/dev/null || true
    fi
  fi

  local code=0
  wait "$DAEMON_PID" 2>/dev/null || code=$?
  if [ -n "${CURRENT_CASE_DIR:-}" ]; then
    echo "$code" > "$CURRENT_CASE_DIR/daemon.exit_code"
  fi
  DAEMON_PID=""
  return 0
}

bucket_new() {
  local versioning="${1:-none}"
  local name="it-$(date +%s%N | cut -b1-13)-${CASE_ID:-case}-$RANDOM"
  name="${name,,}" # lowercase

  s3 create-bucket --bucket "$name" >/dev/null

  if [ "$versioning" = "enabled" ]; then
    s3 put-bucket-versioning --bucket "$name" --versioning-configuration Status=Enabled >/dev/null
  elif [ "$versioning" = "suspended" ]; then
    s3 put-bucket-versioning --bucket "$name" --versioning-configuration Status=Suspended >/dev/null
  fi

  # Query bucket_id using radosgw-admin
  local bid
  bid="$(radmin bucket stats --bucket "$name" | jq -r '.id // .bucket.bucket_id // empty')"
  if [ -z "$bid" ]; then
    echo "ERROR: failed to query bucket_id for $name" >&2
    return 1
  fi

  echo "$name $bid"
}

cli_discover() {
  local b="$1"
  local bid="$2"
  local obj="$3"
  local ver="${4:-}"
  local resp_name="${5:-discover}"

  local sock="$IT_WS/run/transition.sock"
  local out_path="$CURRENT_CASE_DIR/responses/${resp_name}.json"
  local cmd=("$CLI_BIN" --socket "$sock" --op discover --bucket "$b" --bucket-id "$bid" --object "$obj")
  if [ -n "$ver" ]; then
    cmd+=(--version-id "$ver")
  fi

  echo "${cmd[*]}" >> "$CURRENT_CASE_DIR/commands.txt"
  local code=0
  "${cmd[@]}" > "$out_path" 2>> "$CURRENT_CASE_DIR/commands.txt" || code=$?
  echo "$code" > "$CURRENT_CASE_DIR/responses/${resp_name}.exit"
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

  local sock="$IT_WS/run/transition.sock"
  local out_path="$CURRENT_CASE_DIR/responses/${resp_name}.json"
  local cmd=("$CLI_BIN" --socket "$sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$obj" --target "$target" --timeout "$timeout")
  if [ -n "$ver" ]; then
    cmd+=(--version-id "$ver")
  fi
  if [ -n "$exp_mtime" ]; then
    cmd+=(--expected-mtime-ns "$exp_mtime")
  fi

  echo "${cmd[*]}" >> "$CURRENT_CASE_DIR/commands.txt"
  local code=0
  "${cmd[@]}" > "$out_path" 2>> "$CURRENT_CASE_DIR/commands.txt" || code=$?
  echo "$code" > "$CURRENT_CASE_DIR/responses/${resp_name}.exit"
  return "$code"
}

hook_arm() {
  local name="$1"
  mkdir -p "$IT_WS/pause"
  touch "$IT_WS/pause/${name}.arm"
}

hook_wait() {
  local name="$1"
  local timeout_s="${2:-30}"
  local waited=0
  local max_iter=$((timeout_s * 10))
  while [ $waited -lt $max_iter ]; do
    if [ -f "$IT_WS/pause/${name}.reached" ]; then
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
  touch "$IT_WS/pause/${name}.release"
}

head_json() {
  local b="$1"
  local k="$2"
  local ver="${3:-}"
  if [ -n "$ver" ]; then
    s3 head-object --bucket "$b" --key "$k" --version-id "$ver"
  else
    s3 head-object --bucket "$b" --key "$k"
  fi
}

md5_of() {
  local b="$1"
  local k="$2"
  local ver="${3:-}"
  local tmp
  tmp="$(mktemp "$IT_WS/md5.XXXXXX")"
  if [ -n "$ver" ]; then
    s3 get-object --bucket "$b" --key "$k" --version-id "$ver" "$tmp" >/dev/null
  else
    s3 get-object --bucket "$b" --key "$k" "$tmp" >/dev/null
  fi
  md5sum "$tmp" | cut -d' ' -f1
  rm -f "$tmp"
}

obj_stat() {
  local b="$1"
  local k="$2"
  radmin object stat --bucket "$b" --object "$k"
}

log_line_for_job() {
  local job_id="$1"
  local out_file="${CURRENT_CASE_DIR:-$IT_WS}/daemon.stdout"
  if [ -f "$out_file" ]; then
    grep "\"job_id\":\"$job_id\"" "$out_file" | head -n1 || true
  fi
}

assert_eq() {
  local label="$1"
  local actual="$2"
  local expected="$3"
  if [ "$actual" = "$expected" ]; then
    echo "[PASS] $label: actual='$actual' == expected='$expected'" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] $label: actual='$actual' != expected='$expected'" >> "$CURRENT_CASE_DIR/assertions.txt"
    echo "ASSERTION FAILED: $label (actual='$actual', expected='$expected')" >&2
    CASE_STATUS="FAIL"
  fi
}

case_begin() {
  export CASE_ID="$1"
  export CURRENT_CASE_DIR="$IT_WS/evidence/$CASE_ID"
  rm -rf "$CURRENT_CASE_DIR"
  mkdir -p "$CURRENT_CASE_DIR/responses" "$CURRENT_CASE_DIR/s3"
  : > "$CURRENT_CASE_DIR/commands.txt"
  : > "$CURRENT_CASE_DIR/assertions.txt"
  export CASE_STATUS="PASS"
  echo "=== Running test case: $CASE_ID ==="
}

case_end() {
  echo "$CASE_STATUS" > "$CURRENT_CASE_DIR/status"
  echo "=== Completed test case: $CASE_ID -> $CASE_STATUS ==="
}
