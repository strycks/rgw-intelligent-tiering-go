#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Environment setup for rgw-tiering-agent integration tests on build-host/vstart.
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.1; docs/PLANS/agent/FIX_v2.md §8.1.
# Key Invariant: Strict sequential execution; logs every step to evidence/setup/NN-name.{cmd,out,err,rc}; aborts on failure.
# Boundary: Bootstraps fresh Ceph vstart, RGW placements, Lua sender, transitiond, and ingress services.

set -euo pipefail

[[ -z "${IT_STOP_PROC_NAMES:-}" ]] || { echo "IT_STOP_PROC_NAMES is for setup_selftest.sh only" >&2; exit 2; }

: "${WS:?WS environment variable must be set}"
: "${CEPH_BUILD:=/work/rgw-tier-helper/ceph-build}"
: "${CEPH_SOURCE:=/work/rgw-tier-helper/source/ceph-v18.2.5}"
export WS CEPH_BUILD CEPH_SOURCE

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "${WS}/evidence/setup" "${WS}/run" "${WS}/lua" "${WS}/bin"
source "${SCRIPT_DIR}/evlib.sh"

conf="${CEPH_BUILD}/ceph.conf"
ceph_bin="${CEPH_BUILD}/bin/ceph"
rgw_admin="${CEPH_BUILD}/bin/radosgw-admin"
rados_bin="${CEPH_BUILD}/bin/rados"
export conf ceph_bin rgw_admin rados_bin

run_step() {
  local allow_fail=0
  if [[ "${1:-}" == "--allow-fail" ]]; then
    allow_fail=1
    shift
  fi
  local num="$1"
  local name="$2"
  shift 2
  if [[ "${1:-}" == "--" ]]; then
    shift
  fi

  local base="${WS}/evidence/setup/${num}-${name}"
  local cmd_file="${base}.cmd"
  local out_file="${base}.out"
  local err_file="${base}.err"
  local rc_file="${base}.rc"

  printf '%q ' "$@" > "$cmd_file"
  echo >> "$cmd_file"
  printf '===> [%s] %s\n' "$num" "$name"

  local rc=0
  set +e
  "$@" > "$out_file" 2> "$err_file"
  rc=$?
  set -e
  echo "$rc" > "$rc_file"

  if [[ $rc -ne 0 && $allow_fail -eq 0 ]]; then
    echo "Setup step ${num} (${name}) failed with exit code ${rc}" >&2
    cat "$err_file" >&2
    exit 1
  fi
  return 0
}

# Step 00: Cleanup previous cluster and processes strictly by exact name
run_step --allow-fail 00 "stop-cluster" -- bash -c 'cd "$1" && exec "$2/src/stop.sh"' _ "$CEPH_BUILD" "$CEPH_SOURCE"

step0_stop_procs() {
  set -euo pipefail
  local procs=()
  if [[ -n "${IT_STOP_PROC_NAMES:-}" ]]; then
    read -ra procs <<<"$IT_STOP_PROC_NAMES"
  else
    procs=(
      "ceph-mon"
      "ceph-mgr"
      "ceph-osd"
      "ceph-mds"
      "radosgw"
      "rgw-tier-transitiond"
      "rgw-tiering-ingress"
      "rgw-tiering-agent"
      "rgw-tiering-agent-testhooks"
    )
  fi
  echo "proc_names: ${procs[*]}"

  for p in "${procs[@]}"; do
    local pids=()
    ev_pids_into pids "$p"

    if [[ ${#pids[@]} -eq 0 ]]; then
      echo "${p}: none"
    else
      echo "${p}: ${pids[*]}"
      kill -TERM "${pids[@]}"
    fi
  done

  # Wait <= 10s for processes to exit
  for _ in {1..50}; do
    local any=false
    for p in "${procs[@]}"; do
      local cur_pids=()
      ev_pids_into cur_pids "$p"
      if [[ ${#cur_pids[@]} -gt 0 ]]; then
        any=true
        break
      fi
    done
    if [[ "$any" == "false" ]]; then
      break
    fi
    sleep 0.2
  done

  # Send KILL to remaining processes
  for p in "${procs[@]}"; do
    local rem_pids=()
    ev_pids_into rem_pids "$p"
    if [[ ${#rem_pids[@]} -gt 0 ]]; then
      kill -KILL "${rem_pids[@]}"
      echo "${p}: KILL ${rem_pids[*]}"
    fi
  done

  # Wait <= 5s after KILL; if any still alive -> print to stderr and exit 1
  for _ in {1..25}; do
    local any_rem=false
    for p in "${procs[@]}"; do
      local check_pids=()
      ev_pids_into check_pids "$p"
      if [[ ${#check_pids[@]} -gt 0 ]]; then
        any_rem=true
        break
      fi
    done
    if [[ "$any_rem" == "false" ]]; then
      break
    fi
    sleep 0.2
  done

  for p in "${procs[@]}"; do
    local check_pids=()
    ev_pids_into check_pids "$p"
    if [[ ${#check_pids[@]} -gt 0 ]]; then
      echo "${p}: STILL ALIVE ${check_pids[*]}" >&2
      exit 1
    fi
  done
}
export -f step0_stop_procs
run_step 00 "stop-procs" -- bash -c 'set -euo pipefail; source "$1"; step0_stop_procs' _ "${SCRIPT_DIR}/evlib.sh"

step0_postcheck_procs() {
  set -euo pipefail
  local procs=()
  if [[ -n "${IT_STOP_PROC_NAMES:-}" ]]; then
    read -ra procs <<<"$IT_STOP_PROC_NAMES"
  else
    procs=(
      "ceph-mon"
      "ceph-mgr"
      "ceph-osd"
      "ceph-mds"
      "radosgw"
      "rgw-tier-transitiond"
      "rgw-tiering-ingress"
      "rgw-tiering-agent"
      "rgw-tiering-agent-testhooks"
    )
  fi
  echo "proc_names: ${procs[*]}"

  local any_alive=0
  for p in "${procs[@]}"; do
    local pids=()
    ev_pids_into pids "$p"
    if [[ ${#pids[@]} -eq 0 ]]; then
      echo "${p}: none"
    else
      any_alive=1
      for pid in "${pids[@]}"; do
        local exe=""
        if [[ -r "/proc/$pid/exe" ]]; then
          exe=$(readlink "/proc/$pid/exe")
        fi
        echo "${p}: ${pid} ${exe}"
      done
    fi
  done
  if [[ $any_alive -ne 0 ]]; then
    exit 1
  fi
}
export -f step0_postcheck_procs
run_step 00 "postcheck-procs" -- bash -c 'set -euo pipefail; source "$1"; step0_postcheck_procs' _ "${SCRIPT_DIR}/evlib.sh"

# Step 1: Check old cluster status
run_step --allow-fail 01 "check-old-cluster" -- "${ceph_bin}" -c "${conf}" -s

# Step 2: Start new cluster
step2_start_cluster() {
  set -euo pipefail
  local start_cluster_script="${WS}/scripts/rgw-tier-helper/tools/start-vstart-test-cluster.sh"
  if [[ ! -f "$start_cluster_script" ]]; then
    start_cluster_script="/work/rgw-tier-helper/tools/start-vstart-test-cluster.sh"
  fi
  local epoch
  epoch=$(date +%s)
  echo "$epoch" > "${WS}/run/step02.start-epoch"
  PROJECT_DIR="/work/rgw-tier-helper" "$start_cluster_script" --yes
  local env_file="${VSTART_ENV_FILE:-/work/rgw-tier-helper/runtime/vstart-test.env}"
  if [[ ! -f "$env_file" ]]; then
    echo "vstart-test.env not found!" >&2
    exit 1
  fi
  local mtime
  mtime=$(stat -c %Y "$env_file")
  if [[ "$mtime" -lt "$epoch" ]]; then
    echo "vstart-test.env was not rewritten" >&2
    exit 1
  fi
}
export -f step2_start_cluster
run_step 02 "start-cluster" -- bash -c "step2_start_cluster"

# Source generated test env
env_file="${VSTART_ENV_FILE:-/work/rgw-tier-helper/runtime/vstart-test.env}"
if [[ ! -f "$env_file" ]]; then
  echo "vstart-test.env not found!" >&2
  exit 1
fi
cp -f "$env_file" "${WS}/run/vstart-test.env"
# shellcheck disable=SC1091
source "${WS}/run/vstart-test.env"
endpoint="${RGW_ENDPOINT:-http://127.0.0.1:8000}"
export RGW_ENDPOINT="$endpoint"

# Step 3: Create pools
step3_create_pools() {
  set -euo pipefail
  local pools=("tiering-state" "tiering-control" "tiering-cnt" "tiering-schedule" "it.standard" "it.cold" "it.glacier")
  for p in "${pools[@]}"; do
    "${CEPH_BUILD}/bin/ceph" -c "${CEPH_BUILD}/ceph.conf" osd pool create "$p" 8 8
    "${CEPH_BUILD}/bin/ceph" -c "${CEPH_BUILD}/ceph.conf" osd pool set "$p" size 1 --yes-i-really-mean-it
    if [[ "$p" =~ ^it\. ]]; then
      "${CEPH_BUILD}/bin/ceph" -c "${CEPH_BUILD}/ceph.conf" osd pool application enable "$p" rgw
    else
      "${CEPH_BUILD}/bin/ceph" -c "${CEPH_BUILD}/ceph.conf" osd pool application enable "$p" tiering
    fi
  done
}
export -f step3_create_pools
run_step 03 "create-pools" -- bash -c "step3_create_pools"

# Step 4: Configure placement intelligent-tiering and verify with jq -e
step4_configure_placement() {
  set -euo pipefail
  local zg z idx_pool extra_pool
  zg=$("${CEPH_BUILD}/bin/radosgw-admin" zonegroup get -c "${CEPH_BUILD}/ceph.conf" | jq -r .name)
  z=$("${CEPH_BUILD}/bin/radosgw-admin" zone get -c "${CEPH_BUILD}/ceph.conf" | jq -r .name)

  "${CEPH_BUILD}/bin/radosgw-admin" zonegroup placement add --rgw-zonegroup "$zg" --placement-id intelligent-tiering -c "${CEPH_BUILD}/ceph.conf"
  "${CEPH_BUILD}/bin/radosgw-admin" zonegroup placement add --rgw-zonegroup "$zg" --placement-id intelligent-tiering --storage-class COLD -c "${CEPH_BUILD}/ceph.conf"
  "${CEPH_BUILD}/bin/radosgw-admin" zonegroup placement add --rgw-zonegroup "$zg" --placement-id intelligent-tiering --storage-class GLACIER -c "${CEPH_BUILD}/ceph.conf"

  idx_pool=$("${CEPH_BUILD}/bin/radosgw-admin" zone placement get --rgw-zone "$z" --placement-id default-placement -c "${CEPH_BUILD}/ceph.conf" | jq -r .index_pool)
  extra_pool=$("${CEPH_BUILD}/bin/radosgw-admin" zone placement get --rgw-zone "$z" --placement-id default-placement -c "${CEPH_BUILD}/ceph.conf" | jq -r .data_extra_pool)

  "${CEPH_BUILD}/bin/radosgw-admin" zone placement add --rgw-zone "$z" --placement-id intelligent-tiering \
    --index-pool "$idx_pool" --data-pool it.standard --data-extra-pool "$extra_pool" -c "${CEPH_BUILD}/ceph.conf"
  "${CEPH_BUILD}/bin/radosgw-admin" zone placement add --rgw-zone "$z" --placement-id intelligent-tiering \
    --storage-class COLD --data-pool it.cold -c "${CEPH_BUILD}/ceph.conf"
  "${CEPH_BUILD}/bin/radosgw-admin" zone placement add --rgw-zone "$z" --placement-id intelligent-tiering \
    --storage-class GLACIER --data-pool it.glacier -c "${CEPH_BUILD}/ceph.conf"

  # Verify zonegroup placement has STANDARD, COLD, GLACIER
  "${CEPH_BUILD}/bin/radosgw-admin" zonegroup placement get --rgw-zonegroup "$zg" --placement-id intelligent-tiering -c "${CEPH_BUILD}/ceph.conf" | \
    jq -e '
      (.storage_classes | index("STANDARD") != null) and
      (.storage_classes | index("COLD") != null) and
      (.storage_classes | index("GLACIER") != null)
    '

  # Verify zone placement data pools
  "${CEPH_BUILD}/bin/radosgw-admin" zone placement get --rgw-zone "$z" --placement-id intelligent-tiering -c "${CEPH_BUILD}/ceph.conf" | \
    jq -e --arg idx "$idx_pool" --arg extra "$extra_pool" '
      (.index_pool == $idx) and
      (.data_extra_pool == $extra) and
      ((.storage_classes.STANDARD.data_pool // .standard.data_pool) == "it.standard") and
      (.storage_classes.COLD.data_pool == "it.cold") and
      (.storage_classes.GLACIER.data_pool == "it.glacier")
    '
}
export -f step4_configure_placement
run_step 04 "configure-placement" -- bash -c "step4_configure_placement"

# Step 5: Restart RGW and wait up to 60s
step5_restart_rgw() {
  set -euo pipefail
  local port="8000"
  local pid_file="${CEPH_BUILD}/out/radosgw.${port}.pid"
  if [[ -f "$pid_file" ]]; then
    local rgw_pid
    read -r rgw_pid < "$pid_file"
    if [[ -d "/proc/$rgw_pid" ]]; then
      local exe
      exe=$(readlink "/proc/$rgw_pid/exe")
      exe="${exe% (deleted)}"
      if [[ "$exe" != "${CEPH_BUILD}/bin/radosgw" ]]; then
        echo "Error: radosgw pid $rgw_pid exe '$exe' != expected '${CEPH_BUILD}/bin/radosgw'" >&2
        exit 1
      fi
      kill -TERM "$rgw_pid"
      for _ in {1..30}; do
        if [[ ! -d "/proc/$rgw_pid" ]]; then break; fi
        sleep 1
      done
      if [[ -d "/proc/$rgw_pid" ]]; then
        kill -KILL "$rgw_pid"
        sleep 1
      fi
    fi
  fi

  rm -f "$pid_file" "${CEPH_BUILD}/out/radosgw.${port}.asok"
  nohup "${CEPH_BUILD}/bin/radosgw" \
    -c "${CEPH_BUILD}/ceph.conf" \
    --log-file="${CEPH_BUILD}/out/radosgw.${port}.log" \
    --admin-socket="${CEPH_BUILD}/out/radosgw.${port}.asok" \
    --pid-file="$pid_file" \
    --rgw_luarocks_location="${CEPH_BUILD}/out/luarocks" \
    -n "client.rgw.${port}" \
    --rgw_frontends="beast port=${port}" \
    > "${WS}/evidence/setup/05-radosgw.log" 2>&1 &

  # Wait for endpoint up to 60s
  local ready=false
  for _ in {1..60}; do
    if curl -sf --connect-timeout 2 --max-time 3 "${RGW_ENDPOINT}" -o "${WS}/evidence/setup/05-curl.tmp"; then
      ready=true
      break
    fi
    sleep 1
  done

  if [[ "$ready" != "true" ]]; then
    echo "RGW endpoint failed to become ready within 60s" >&2
    return 1
  fi
  return 0
}
export -f step5_restart_rgw
run_step 05 "restart-rgw" -- bash -c "step5_restart_rgw"

# Step 6: Create buckets and verify placement
step6_create_buckets() {
  set -euo pipefail
  aws --endpoint-url "${RGW_ENDPOINT}" s3api create-bucket --bucket it-unver \
    --create-bucket-configuration LocationConstraint=:intelligent-tiering
  aws --endpoint-url "${RGW_ENDPOINT}" s3api create-bucket --bucket it-ver \
    --create-bucket-configuration LocationConstraint=:intelligent-tiering
  aws --endpoint-url "${RGW_ENDPOINT}" s3api put-bucket-versioning \
    --bucket it-ver --versioning-configuration Status=Enabled

  "${CEPH_BUILD}/bin/radosgw-admin" bucket stats --bucket it-unver -c "${CEPH_BUILD}/ceph.conf" | \
    jq -e '.placement_rule == "intelligent-tiering"'

  "${CEPH_BUILD}/bin/radosgw-admin" bucket stats --bucket it-ver -c "${CEPH_BUILD}/ceph.conf" | \
    jq -e '.placement_rule == "intelligent-tiering"'
}
export -f step6_create_buckets
run_step 06 "create-buckets" -- bash -c "step6_create_buckets"

# Step 7: Configure Lua
step7_configure_lua() {
  set -euo pipefail
  local src_so="${WS}/build/sender/rgw_tiering_sender.so"
  if [[ ! -f "$src_so" ]]; then
    echo "Missing sender shared library: $src_so" >&2
    exit 1
  fi
  local dst_so="${WS}/lua/rgw_tiering_sender.so"
  install -m 0644 "$src_so" "$dst_so"

  sha256sum "$src_so" "$dst_so"
  local h1 h2
  h1=$(sha256sum "$src_so" | awk '{print $1}')
  h2=$(sha256sum "$dst_so" | awk '{print $1}')
  if [[ "$h1" != "$h2" ]]; then
    echo "Hash mismatch between $src_so and $dst_so" >&2
    exit 1
  fi

  cp "${WS}/src/ingress/lua/postrequest.lua" "${WS}/lua/postrequest.lua"

  python3 -c '
import sys, re
content = open(sys.argv[1]).read()
content = re.sub(r"native_module_path\s*=\s*\"[^\"]*\"", f"native_module_path = \"{sys.argv[2]}\"", content)
content = re.sub(r"socket_path\s*=\s*\"[^\"]*\"", f"socket_path = \"{sys.argv[3]}\"", content)
open(sys.argv[1], "w").write(content)
' "${WS}/lua/postrequest.lua" "${WS}/lua/rgw_tiering_sender.so" "${WS}/run/access.sock"

  "${CEPH_BUILD}/bin/radosgw-admin" script put --context=postrequest --infile="${WS}/lua/postrequest.lua" -c "${CEPH_BUILD}/ceph.conf"
  "${CEPH_BUILD}/bin/radosgw-admin" script get --context=postrequest -c "${CEPH_BUILD}/ceph.conf"
}
export -f step7_configure_lua
run_step 07 "configure-lua" -- bash -c "step7_configure_lua"

# Step 8: Configure mode and agent config
step8_configure_mode() {
  set -euo pipefail
  echo "1" > "${WS}/ingress-ids"

  python3 -c '
import sys
content = open(sys.argv[1]).read()
content = content.replace("<CEPH_BUILD>", sys.argv[2])
content = content.replace("<WS>", sys.argv[3])
open(sys.argv[4], "w").write(content)
' "${WS}/src/agent/config.vstart.json" "${CEPH_BUILD}" "${WS}" "${WS}/agent.json"

  jq -er '.control_pool == "tiering-control"' "${WS}/agent.json"

  "${WS}/bin/rgw-tiering-agent" mode set --day-seconds 60 --config "${WS}/agent.json"
}
export -f step8_configure_mode
run_step 08 "configure-mode" -- bash -c "step8_configure_mode"

# Step 9: Start transitiond
step9_start_transitiond() {
  set -euo pipefail
  cat <<EOF > "${WS}/transitiond.json"
{
  "socket_path": "${WS}/run/transition.sock",
  "socket_mode": "0660",
  "lock_path": "${WS}/run/transition.lock",
  "worker_threads": 4,
  "accept_queue_capacity": 64,
  "request_read_timeout_ms": 5000,
  "response_write_timeout_ms": 5000,
  "shutdown_grace_ms": 60000,
  "metrics_interval_ms": 10000,
  "allowed_placement_ids": [
    "intelligent-tiering"
  ],
  "allowed_storage_classes": [
    "STANDARD",
    "COLD",
    "GLACIER"
  ],
  "ceph_cluster": "ceph",
  "ceph_conf": "${CEPH_BUILD}/ceph.conf",
  "ceph_identity": "client.rgw-tier-helper",
  "keyring_path": "${CEPH_BUILD}/helper.keyring",
  "admin_socket_path": "${WS}/run/transition.asok",
  "debug_rgw": "1/5",
  "rgw_realm": "",
  "rgw_zonegroup": "",
  "rgw_zone": "",
  "rados_osd_op_timeout_seconds": 0,
  "rados_mon_op_timeout_seconds": 5
}
EOF

  local t_bin="${CEPH_BUILD}/bin/rgw-tier-transitiond"
  if [[ ! -x "$t_bin" ]]; then
    echo "transitiond binary not found at $t_bin" >&2
    return 1
  fi

  rm -f "${WS}/run/transition.sock" "${WS}/run/transition.lock"
  nohup "$t_bin" --config "${WS}/transitiond.json" \
    > "${WS}/evidence/setup/transitiond.log" 2>&1 &
  echo $! > "${WS}/run/transitiond.pid"

  for _ in {1..30}; do
    if [[ -S "${WS}/run/transition.sock" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "transition.sock not ready" >&2
  return 1
}
export -f step9_start_transitiond
run_step 09 "start-transitiond" -- bash -c "step9_start_transitiond"

# Step 10: Start ingress
step10_start_ingress() {
  set -euo pipefail
  python3 -c '
import sys, json
cfg = json.load(open(sys.argv[1]))
ws = sys.argv[2]
conf = sys.argv[3]
keyring = sys.argv[4]

cfg["ingress_id_file"] = f"{ws}/ingress-ids"
cfg["socket_path"] = f"{ws}/run/access.sock"
cfg["lock_path"] = f"{ws}/run/ingress.lock"
cfg["ceph_conf"] = conf
cfg["ceph_identity"] = "client.rgw-tier-helper"
cfg["keyring_path"] = keyring
cfg["flush_interval_ms"] = 2000
cfg["worker_shard_cnt"] = 1
cfg["state_pool"] = "tiering-state"
cfg["control_pool"] = "tiering-control"
cfg["counter_pool"] = "tiering-cnt"
cfg["schedule_pool"] = "tiering-schedule"
cfg["base_namespace"] = "tiering-v1"

json.dump(cfg, open(sys.argv[5], "w"), indent=2)
' "${WS}/src/ingress/service/config.example.json" "${WS}" "${CEPH_BUILD}/ceph.conf" "${CEPH_BUILD}/helper.keyring" "${WS}/ingress.json"

  rm -f "${WS}/run/access.sock" "${WS}/run/ingress.lock"
  nohup "${WS}/bin/rgw-tiering-ingress" --config "${WS}/ingress.json" \
    > "${WS}/evidence/setup/ingress.log" 2>&1 &
  echo $! > "${WS}/run/ingress.pid"

  for _ in {1..30}; do
    if [[ -S "${WS}/run/access.sock" ]]; then
      grep -q -F 'DaySeconds: 60, Namespace: tiering-v1-d60)' "${WS}/evidence/setup/ingress.log" || return 1
      grep -q -F 'ControlPool: tiering-control' "${WS}/evidence/setup/ingress.log" || return 1
      printf '%s\n' "60" > "${WS}/run/ingress.ds"
      return 0
    fi
    sleep 0.5
  done
  echo "access.sock not ready" >&2
  return 1
}
export -f step10_start_ingress
run_step 10 "start-ingress" -- bash -c "step10_start_ingress"

# Step 11: Configure agent shortlease
step11_configure_agent() {
  set -euo pipefail
  python3 -c '
import sys, json
cfg = json.load(open(sys.argv[1]))
cfg["lease_ms"] = 20000
cfg["transition_rpc_timeout_ms"] = 15000
cfg["discover_rpc_timeout_ms"] = 10000
cfg["transition_requeue_delay_ms"] = 5000
json.dump(cfg, open(sys.argv[2], "w"), indent=2)
' "${WS}/agent.json" "${WS}/agent-shortlease.json"

  python3 -c '
import sys, json
ag = json.load(open(sys.argv[1]))
ing = json.load(open(sys.argv[2]))
fields = ["state_pool", "control_pool", "counter_pool", "schedule_pool", "base_namespace"]
ag_vals = {f: ag.get(f) for f in fields}
ing_vals = {f: ing.get(f) for f in fields}
print(f"agent config: {ag_vals}")
print(f"ingress config: {ing_vals}")
if ag_vals != ing_vals:
    sys.stderr.write(f"configuration mismatch: {ag_vals} != {ing_vals}\n")
    sys.exit(1)
' "${WS}/agent.json" "${WS}/ingress.json"
}
export -f step11_configure_agent
run_step 11 "configure-agent" -- bash -c "step11_configure_agent"

# Step 12: Smoke test using it-omap
step12_smoke_test() {
  set -euo pipefail
  local smoke_k="smoke-${RANDOM}"
  aws --endpoint-url "${RGW_ENDPOINT}" s3api put-object --bucket it-unver --key "$smoke_k" --body /etc/issue
  aws --endpoint-url "${RGW_ENDPOINT}" s3api get-object --bucket it-unver --key "$smoke_k" "${WS}/smoke.tmp"
  sleep 5

  local it_omap="${WS}/bin/it-omap"
  local extra_args=()
  if [[ -n "${CEPH_ID:-}" ]]; then
    extra_args+=(--id "$CEPH_ID")
  fi
  if [[ -n "${CEPH_KEYRING:-}" ]]; then
    extra_args+=(--keyring "$CEPH_KEYRING")
  fi
  local ls_out
  ls_out=$("$it_omap" ls --pool tiering-cnt --ns tiering-v1-d60 --conf "${CEPH_BUILD}/ceph.conf" "${extra_args[@]}")
  echo "it-omap ls tiering-cnt: $ls_out"

  local oids_count
  oids_count=$(echo "$ls_out" | jq '.oids | length')
  if [[ "$oids_count" -eq 0 ]]; then
    echo "ERROR: no OID in tiering-cnt after smoke PUT/GET!" >&2
    for lf in "${CEPH_BUILD}"/out/radosgw*.log; do
      if [[ -f "$lf" ]]; then
        grep -i lua "$lf" >&2 || test $? -eq 1
      fi
    done
    return 1
  fi

  local b_id
  b_id=$("${CEPH_BUILD}/bin/radosgw-admin" bucket stats --bucket it-unver -c "${CEPH_BUILD}/ceph.conf" "${extra_args[@]}" | jq -er .id)
  local expected_oid=".${b_id}"
  local ctrl_ls state_ls
  ctrl_ls=$("$it_omap" ls --pool tiering-control --ns tiering-v1-d60 --conf "${CEPH_BUILD}/ceph.conf" "${extra_args[@]}")
  state_ls=$("$it_omap" ls --pool tiering-state --ns tiering-v1-d60 --conf "${CEPH_BUILD}/ceph.conf" "${extra_args[@]}")
  echo "it-omap ls tiering-control: $ctrl_ls"
  echo "it-omap ls tiering-state: $state_ls"
  local ctrl_has state_has
  ctrl_has=$(jq -r --arg oid "$expected_oid" 'if (.oids | index($oid)) != null then "true" else "false" end' <<<"$ctrl_ls")
  state_has=$(jq -r --arg oid "$expected_oid" 'if (.oids | index($oid)) != null then "true" else "false" end' <<<"$state_ls")
  if [[ "$ctrl_has" != "true" || "$state_has" != "false" ]]; then
    echo "ERROR: smoke control OID layout check failed: ctrl_has=$ctrl_has (expected true), state_has=$state_has (expected false)" >&2
    return 1
  fi

  aws --endpoint-url "${RGW_ENDPOINT}" s3api delete-object --bucket it-unver --key "$smoke_k"
}
export -f step12_smoke_test
run_step 12 "smoke-test" -- bash -c "step12_smoke_test"

printf '\n===> Setup completed successfully!\n'
