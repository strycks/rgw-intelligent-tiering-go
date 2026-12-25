#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Build-VM validation workflow driver for prepare, build, unit, selftest, integration, and finalize phases.
# Spec reference: docs/PLANS/gc/FIX_v2.md §6.3; docs/PLANS/ingress/PLAN_v4.md §5.5; docs/PLANS/ingress/PLAN_v4.md §8.2.
# Key Invariant: Full transcript recording via evlib; exact build tags and step sequencing; atomic status tracking.
# Boundary: Executed on build-host under $WS/src/agent.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=/dev/null
source "${SCRIPT_DIR}/evlib.sh"

: "${WS:?WS environment variable must be set}"
if [[ ! -d "$WS" ]]; then
  echo "WS directory $WS does not exist" >&2
  exit 2
fi

CEPH_SOURCE="${CEPH_SOURCE:-/work/rgw-tier-helper/source/ceph-v18.2.5}"
CEPH_BUILD="${CEPH_BUILD:-/work/rgw-tier-helper/ceph-build}"

unset GOFLAGS || true
export GOCACHE="${WS}/go/cache"
export GOMODCACHE="${WS}/go/mod"
export GOPATH="${WS}/go/path"
export TMPDIR="${WS}/tmp"
mkdir -p "$GOCACHE" "$GOMODCACHE" "$GOPATH" "$TMPDIR"

export CGO_CFLAGS="-I${CEPH_SOURCE}/src/include -I${CEPH_BUILD}/include"
export CGO_LDFLAGS="-L${CEPH_BUILD}/lib -lrados"
export LD_LIBRARY_PATH="${CEPH_BUILD}/lib"
export PYTHONDONTWRITEBYTECODE=1
export CEPH_SOURCE CEPH_BUILD WS

cmd_status() {
  local target_phase="$1"
  local step_dirs=()
  case "$target_phase" in
    prepare)
      step_dirs=("${WS}/evidence/steps/prepare")
      ;;
    build)
      step_dirs=("${WS}/evidence/build" "${WS}/evidence/steps/build")
      ;;
    unit)
      step_dirs=("${WS}/evidence/unit")
      ;;
    selftest)
      step_dirs=("${WS}/evidence")
      ;;
    integration)
      for d in "${WS}/evidence/steps"/integration-*; do
        if [[ -d "$d" ]]; then step_dirs+=("$d"); fi
      done
      ;;
    finalize)
      step_dirs=("${WS}/evidence/steps/finalize" "${WS}/scan" "${WS}/receipts" "${WS}/package")
      ;;
    *)
      step_dirs=("${WS}/evidence/steps/${target_phase}")
      ;;
  esac

  local step_list=()
  for sdir in "${step_dirs[@]}"; do
    if [[ -d "$sdir" ]]; then
      for rc_f in "$sdir"/*.rc; do
        if [[ -f "$rc_f" ]]; then
          local sname
          sname="$(basename "$rc_f" .rc)"
          local start_f="$sdir/${sname}.start"
          local start_ts="0"
          if [[ -f "$start_f" ]]; then
            start_ts="$(cat "$start_f")"
          fi
          local rc_val
          rc_val="$(cat "$rc_f")"
          step_list+=("${start_ts}|${sname}=${rc_val}")
        fi
      done
    fi
  done

  local sorted_steps=()
  if [[ ${#step_list[@]} -gt 0 ]]; then
    while IFS= read -r line; do
      sorted_steps+=("${line#*|}")
    done < <(printf '%s\n' "${step_list[@]}" | sort)
  fi

  local step_count="${#sorted_steps[@]}"

  local done_file="${WS}/evidence/steps/${target_phase}.done"
  if [[ "$target_phase" == "integration" ]]; then
    for d in "${WS}/evidence/steps"/integration-*.done; do
      if [[ -f "$d" ]]; then done_file="$d"; fi
    done
  elif [[ "$target_phase" == "finalize" ]]; then
    done_file="${WS}/receipts/finalize.done"
  fi

  local done_val="running"
  if [[ -f "$done_file" ]]; then
    done_val="$(cat "$done_file" | tr -d ' \t\r\n')"
  fi

  local console_file="${WS}/console-${target_phase}.log"
  local last_lines=""
  if [[ -f "$console_file" ]]; then
    last_lines="$(tail -n 2 "$console_file" | tr '\n' ' ' | sed 's/ *$//')"
  fi

  local utc_now
  utc_now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

  local formatted_line="[${utc_now}] phase=${target_phase} steps=${step_count}"
  if [[ ${#sorted_steps[@]} -gt 0 ]]; then
    formatted_line="${formatted_line} ${sorted_steps[*]}"
  fi
  formatted_line="${formatted_line} done=${done_val} | ${last_lines}"

  echo "$formatted_line"
  mkdir -p "${WS}/evidence"
  echo "$formatted_line" >> "${WS}/evidence/progress.log"
}

cmd_progress() {
  local rid="${RUN_ID:-}"
  if [[ -z "$rid" ]]; then
    local latest_int
    latest_int="$(find "${WS}/evidence/steps" -maxdepth 1 -name 'integration-*' 2>/dev/null | sort | tail -n 1)"
    if [[ -n "$latest_int" ]]; then
      rid="$(basename "$latest_int" | sed 's/^integration-//')"
    fi
  fi
  if [[ -z "$rid" ]]; then
    echo "validate_buildhost.sh progress: RUN_ID required" >&2
    exit 2
  fi
  local prog_out
  prog_out="$(python3 "${SCRIPT_DIR}/provenance.py" progress --ws "$WS" --run-id "$rid")"
  echo "$prog_out"
  mkdir -p "${WS}/evidence"
  echo "$prog_out" >> "${WS}/evidence/progress.log"
}

if [[ $# -eq 0 ]]; then
  echo "Usage: $0 <phase|status|progress> [phase_name]" >&2
  exit 2
fi

PHASE="$1"

if [[ "$PHASE" == "status" ]]; then
  cmd_status "${2:?phase required for status}"
  exit 0
elif [[ "$PHASE" == "progress" ]]; then
  cmd_progress
  exit 0
fi

# Load LUA_VERSION for phases other than prepare
if [[ "$PHASE" != "prepare" ]]; then
  lua_ver_file="${WS}/evidence/steps/prepare/lua-version.txt"
  if [[ ! -f "$lua_ver_file" ]]; then
    echo "Error: ${lua_ver_file} does not exist. Run prepare phase first." >&2
    exit 2
  fi
  LUA_VERSION="$(cat "$lua_ver_file" | tr -d ' \t\r\n')"
  export LUA_VERSION
  if ! command -v "lua${LUA_VERSION}" >/dev/null 2>&1; then
    echo "lua${LUA_VERSION} executable not found" >&2
    exit 2
  fi
fi

if [[ "$PHASE" == "integration" ]]; then
  if [[ -z "${RUN_ID:-}" ]]; then
    RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)"
    export RUN_ID
    echo "RUN_ID=${RUN_ID}"
  fi
  S="${WS}/evidence/steps/integration-${RUN_ID}"
else
  S="${WS}/evidence/steps/${PHASE}"
fi

mkdir -p "$S"
phase_exit_code=1
if [[ "$PHASE" == "finalize" ]]; then
  mkdir -p "${WS}/receipts"
  trap 'echo "$phase_exit_code" > "${WS}/receipts/finalize.done"' EXIT
else
  trap 'echo "$phase_exit_code" > "${S}.done"' EXIT
fi
ev_env "${S}/00-env.env"

case "$PHASE" in
  prepare)
    leftover_procs_script='
set -euo pipefail
source "$1"
procs=(ceph-mon ceph-mgr ceph-osd ceph-mds radosgw rgw-tier-transitiond rgw-tiering-ingress rgw-tiering-agent rgw-tiering-agent-testhooks)
for p in "${procs[@]}"; do
  pids=()
  ev_pids_into pids "$p"
  if [ ${#pids[@]} -eq 0 ]; then
    echo "$p: none"
  else
    details=()
    for pid in "${pids[@]}"; do
      exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || echo "unknown")"
      args="$(tr "\0" " " < "/proc/$pid/cmdline" 2>/dev/null || echo "")"
      details+=("${pid}=${exe} ${args}")
    done
    echo "$p: ${details[*]}"
  fi
done
exit 0
'
    ev_step "$S" leftover-procs --cwd "$WS" --allow-fail --merge -- bash -c "$leftover_procs_script" _ "${SCRIPT_DIR}/evlib.sh"

    if grep -q -v ': none$' "${S}/leftover-procs.out"; then
      leftover_stop_script='
set -euo pipefail
source "$1"
procs=(ceph-mon ceph-mgr ceph-osd ceph-mds radosgw rgw-tier-transitiond rgw-tiering-ingress rgw-tiering-agent rgw-tiering-agent-testhooks)
all_pids=()
for p in "${procs[@]}"; do
  pids=()
  ev_pids_into pids "$p"
  if [ ${#pids[@]} -gt 0 ]; then
    echo "Stopping $p: ${pids[*]}"
    all_pids+=("${pids[@]}")
    kill -TERM "${pids[@]}" 2>/dev/null || true
  fi
done
if [ ${#all_pids[@]} -gt 0 ]; then
  for i in {1..10}; do
    still=""
    for p in "${procs[@]}"; do
      pids=()
      ev_pids_into pids "$p"
      if [ ${#pids[@]} -gt 0 ]; then
        still="yes"
        break
      fi
    done
    [ -z "$still" ] && break
    sleep 1
  done
  for p in "${procs[@]}"; do
    pids=()
    ev_pids_into pids "$p"
    if [ ${#pids[@]} -gt 0 ]; then
      echo "Killing $p: ${pids[*]}"
      kill -KILL "${pids[@]}" 2>/dev/null || true
    fi
  done
fi
rc=0
for p in "${procs[@]}"; do
  pids=()
  ev_pids_into pids "$p"
  if [ ${#pids[@]} -gt 0 ]; then
    echo "Still running: $p ${pids[*]}"
    rc=1
  fi
done
exit $rc
'
      ev_step "$S" leftover-stop --cwd "$WS" --merge -- bash -c "$leftover_stop_script" _ "${SCRIPT_DIR}/evlib.sh"
    fi

    ev_step "$S" boot-id --cwd "${WS}/src/agent" -- cat /proc/sys/kernel/random/boot_id
    ev_step "$S" ceph-source-head --cwd "${WS}/src/agent" -- git -C "$CEPH_SOURCE" rev-parse HEAD
    ev_step "$S" ceph-source-status --cwd "${WS}/src/agent" -- git -C "$CEPH_SOURCE" status --porcelain
    ev_step "$S" home-listing --cwd "${WS}/src/agent" -- ls -1A /work
    ev_step "$S" radosgw-lua-ldd --cwd "${WS}/src/agent" -- bash -c 'ldd "$1/bin/radosgw" | grep -i lua' _ "$CEPH_BUILD"
    ev_step "$S" tool-versions --cwd "${WS}/src/agent" -- bash -c 'go version; cmake --version | head -1; jq --version; python3 --version; aws --version'

    if grep -q "lua5.4" "${S}/radosgw-lua-ldd.out"; then
      LUA_VERSION="5.4"
    else
      LUA_VERSION="5.3"
    fi
    echo "$LUA_VERSION" > "${S}/lua-version.txt"
    if ! command -v "lua${LUA_VERSION}" >/dev/null 2>&1; then
      echo "lua${LUA_VERSION} executable not found" >&2
      exit 2
    fi
    export LUA_VERSION
    phase_exit_code=0
    ;;

  build)
    mkdir -p "${WS}/bin" "${WS}/build/sender" "${WS}/evidence/build"
    B_DIR="${WS}/evidence/build"

    ev_step "$B_DIR" agent --cwd "${WS}/src/agent" -- go build -tags librados -o "${WS}/bin/rgw-tiering-agent" ./cmd/rgw-tiering-agent
    ev_step "$B_DIR" agent-testhooks --cwd "${WS}/src/agent" -- go build -tags librados,testhooks -o "${WS}/bin/rgw-tiering-agent-testhooks" ./cmd/rgw-tiering-agent
    ev_step "$B_DIR" ingress --cwd "${WS}/src/ingress/service" -- go build -tags librados -o "${WS}/bin/rgw-tiering-ingress" ./cmd/rgw-tiering-ingress
    ev_step "$B_DIR" it-omap --cwd "${WS}/src/agent" -- go build -tags librados -o "${WS}/bin/it-omap" ./tests/integration/tools/it-omap

    ev_step "$B_DIR" sender-so-configure --cwd "$WS" -- cmake -S "${WS}/src/ingress/lua/native" -B "${WS}/build/sender" -DCMAKE_BUILD_TYPE=Release -DLUA_VERSION="$LUA_VERSION"
    ev_step "$B_DIR" sender-so --cwd "$WS" -- cmake --build "${WS}/build/sender"

    ev_step "$S" transitiond-target --cwd "$WS" -- bash -c 'cmake --build "$1" --target help | grep -c rgw-tier-transitiond' _ "$CEPH_BUILD"
    target_count="$(cat "${S}/transitiond-target.out" | tr -d ' \t\r\n')"
    if [[ "$target_count" == "0" ]]; then
      echo "Target rgw-tier-transitiond not found in build tree" >&2
      exit 2
    fi

    ev_step "$S" transitiond-before --cwd "$WS" -- sha256sum "${CEPH_BUILD}/bin/rgw-tier-transitiond"
    ev_step "$B_DIR" transitiond --cwd "$WS" -- cmake --build "$CEPH_BUILD" --target rgw-tier-transitiond -j 8
    ev_step "$S" transitiond-after --cwd "$WS" -- sha256sum "${CEPH_BUILD}/bin/rgw-tier-transitiond"
    ev_step "$S" transitiond-strings --cwd "$WS" -- bash -c 'strings "$1" | grep -c "bucket not found"' _ "${CEPH_BUILD}/bin/rgw-tier-transitiond"

    ev_step "$S" agent-vet-librados --cwd "${WS}/src/agent" -- go vet -tags librados ./...

    for bin_name in rgw-tiering-agent rgw-tiering-agent-testhooks rgw-tiering-ingress it-omap; do
      ev_step "$S" "bininfo-${bin_name}" --cwd "$WS" -- go version -m "${WS}/bin/${bin_name}"
    done
    phase_exit_code=0
    ;;

  unit)
    U_DIR="${WS}/evidence/unit"
    mkdir -p "$U_DIR"
    LUA_BIN="$(command -v "lua${LUA_VERSION}")"

    unit_rc=0
    ev_step "$U_DIR" agent --cwd "${WS}/src/agent" --stdout "${U_DIR}/agent.json" --allow-fail -- go test -json ./... || unit_rc=1
    ev_step "$U_DIR" agent-race --cwd "${WS}/src/agent" --stdout "${U_DIR}/agent-race.json" --allow-fail -- go test -race -json ./... || unit_rc=1
    ev_step "$U_DIR" agent-testhooks --cwd "${WS}/src/agent" --stdout "${U_DIR}/agent-testhooks.json" --allow-fail -- go test -tags testhooks -json ./internal/testhooks || unit_rc=1
    ev_step "$U_DIR" agent-testhooks-race --cwd "${WS}/src/agent" --stdout "${U_DIR}/agent-testhooks-race.json" --allow-fail -- go test -race -tags testhooks -json ./internal/testhooks || unit_rc=1
    ev_step "$U_DIR" agent-librados --cwd "${WS}/src/agent" --stdout "${U_DIR}/agent-librados.json" --allow-fail -- go test -tags librados -json ./internal/store -run '^TestU_ERR_03$' || unit_rc=1
    ev_step "$U_DIR" agent-librados-race --cwd "${WS}/src/agent" --stdout "${U_DIR}/agent-librados-race.json" --allow-fail -- go test -race -tags librados -json ./internal/store -run '^TestU_ERR_03$' || unit_rc=1

    ev_step "$U_DIR" ingress --cwd "${WS}/src/ingress/service" --stdout "${U_DIR}/ingress.json" --allow-fail -- go test -json ./... || unit_rc=1
    ev_step "$U_DIR" ingress-race --cwd "${WS}/src/ingress/service" --stdout "${U_DIR}/ingress-race.json" --allow-fail -- go test -race -json ./... || unit_rc=1
    ev_step "$U_DIR" transition-client --cwd "${WS}/src/transition/client" --stdout "${U_DIR}/transition-client.json" --allow-fail -- go test -json ./... || unit_rc=1
    ev_step "$U_DIR" transition-client-race --cwd "${WS}/src/transition/client" --stdout "${U_DIR}/transition-client-race.json" --allow-fail -- go test -race -json ./... || unit_rc=1

    ev_step "$U_DIR" sender-capture --cwd "${WS}/src/ingress/service" --stdout "${U_DIR}/sender-capture.json" --allow-fail -- env "RGW_TIERING_SENDER_SO=${WS}/build/sender/rgw_tiering_sender.so" "LUA_BIN=${LUA_BIN}" go test -tags sendercapture -json ./protocol -run '^TestU_LUA_' || unit_rc=1
    ev_step "$U_DIR" sender-capture-race --cwd "${WS}/src/ingress/service" --stdout "${U_DIR}/sender-capture-race.json" --allow-fail -- env "RGW_TIERING_SENDER_SO=${WS}/build/sender/rgw_tiering_sender.so" "LUA_BIN=${LUA_BIN}" go test -race -tags sendercapture -json ./protocol -run '^TestU_LUA_' || unit_rc=1
    ev_step "$U_DIR" lua --cwd "$WS" --stdout "${U_DIR}/lua.txt" --merge --allow-fail -- "lua${LUA_VERSION}" "${WS}/src/ingress/lua/tests/run.lua" "${WS}/build/sender/rgw_tiering_sender.so" || unit_rc=1
    ev_step "$U_DIR" native-c --cwd "$WS" --stdout "${U_DIR}/native-c.txt" --merge --allow-fail -- ctest --test-dir "${WS}/build/sender" --output-on-failure || unit_rc=1

    for rc_file in "${U_DIR}"/*.rc; do
      if [[ -f "$rc_file" && "$(cat "$rc_file")" != "0" ]]; then
        unit_rc=1
        break
      fi
    done

    if [[ $unit_rc -ne 0 ]]; then
      phase_exit_code=1
      exit 1
    fi
    phase_exit_code=0
    ;;

  selftest)
    E_DIR="${WS}/evidence"
    mkdir -p "$E_DIR"

    selftest_rc=0
    ev_step "$E_DIR" setup_selftest --cwd "${WS}/src/agent" --stdout "${E_DIR}/setup_selftest.txt" --merge --allow-fail -- bash tests/integration/setup_selftest.sh || selftest_rc=1
    ev_step "$E_DIR" selftest --cwd "${WS}/src/agent" --stdout "${E_DIR}/selftest.txt" --merge --allow-fail -- bash tests/integration/selftest.sh || selftest_rc=1
    ev_step "$E_DIR" report_selftest --cwd "${WS}/src/agent" --stdout "${E_DIR}/report_selftest.txt" --merge --allow-fail -- bash tests/integration/report_selftest.sh || selftest_rc=1
    ev_step "$E_DIR" provenance_selftest --cwd "${WS}/src/agent" --stdout "${E_DIR}/provenance_selftest.txt" --merge --allow-fail -- bash tests/integration/provenance_selftest.sh || selftest_rc=1

    for st_name in setup_selftest selftest report_selftest provenance_selftest; do
      rc_f="${E_DIR}/${st_name}.rc"
      if [[ -f "$rc_f" && "$(cat "$rc_f")" != "0" ]]; then
        selftest_rc=1
        break
      fi
    done

    if [[ $selftest_rc -ne 0 ]]; then
      phase_exit_code=1
      exit 1
    fi
    phase_exit_code=0
    ;;

  integration)
    ev_step "$S" setup --cwd "${WS}/src/agent" --merge -- bash tests/integration/setup.sh
    ev_step "$S" run --cwd "${WS}/src/agent" --merge --allow-fail -- bash tests/integration/run.sh

    run_rc="$(cat "${S}/run.rc")"
    phase_exit_code="$run_rc"
    if [[ "$run_rc" != "0" ]]; then
      exit "$run_rc"
    fi
    ;;

  finalize)
    if [[ -z "${RUN_ID:-}" ]]; then
      latest_int="$(find "${WS}/evidence/steps" -maxdepth 1 -type d -name 'integration-*' 2>/dev/null | sort | tail -n 1)"
      if [[ -n "$latest_int" ]]; then
        RUN_ID="$(basename "$latest_int" | sed 's/^integration-//')"
      else
        echo "RUN_ID not specified and no integration directory found" >&2
        exit 2
      fi
    fi

    if [[ -z "${REPORT_TITLE:-}" || -z "${REPORT_SPEC:-}" ]]; then
      echo "REPORT_TITLE and REPORT_SPEC are required for finalize" >&2
      exit 2
    fi

    ev_step "$S" manifest --cwd "${WS}/src/agent" -- python3 tests/integration/make_manifest.py
    ev_step "$S" report --cwd "${WS}/src/agent" --stdout "${WS}/evidence/report.md" -- python3 tests/integration/report.py --ws "$WS" --run-id "$RUN_ID" --title "$REPORT_TITLE" --spec "$REPORT_SPEC"
    ev_step "$S" stop-cluster --cwd "$CEPH_BUILD" --allow-fail -- "${CEPH_SOURCE}/src/stop.sh"

    stop_procs_script='
set -euo pipefail
source "$1"
procs=(ceph-mon ceph-mgr ceph-osd ceph-mds radosgw rgw-tier-transitiond rgw-tiering-ingress rgw-tiering-agent rgw-tiering-agent-testhooks)
all_pids=()
for p in "${procs[@]}"; do
  pids=()
  ev_pids_into pids "$p"
  if [ ${#pids[@]} -gt 0 ]; then
    echo "$p: ${pids[*]}"
    all_pids+=("${pids[@]}")
    kill -TERM "${pids[@]}" 2>/dev/null || true
  else
    echo "$p: none"
  fi
done
if [ ${#all_pids[@]} -gt 0 ]; then
  for i in {1..10}; do
    still=""
    for p in "${procs[@]}"; do
      pids=()
      ev_pids_into pids "$p"
      if [ ${#pids[@]} -gt 0 ]; then
        still="yes"
        break
      fi
    done
    [ -z "$still" ] && break
    sleep 1
  done
  for p in "${procs[@]}"; do
    pids=()
    ev_pids_into pids "$p"
    if [ ${#pids[@]} -gt 0 ]; then
      echo "$p: KILL ${pids[*]}"
      kill -KILL "${pids[@]}" 2>/dev/null || true
    fi
  done
fi
'
    ev_step "$S" stop-procs --cwd "$WS" --allow-fail --merge -- bash -c "$stop_procs_script" _ "${SCRIPT_DIR}/evlib.sh"

    postcheck_procs_script='
set -euo pipefail
source "$1"
procs=(ceph-mon ceph-mgr ceph-osd ceph-mds radosgw rgw-tier-transitiond rgw-tiering-ingress rgw-tiering-agent rgw-tiering-agent-testhooks)
rc=0
for p in "${procs[@]}"; do
  pids=()
  ev_pids_into pids "$p"
  if [ ${#pids[@]} -eq 0 ]; then
    echo "$p: none"
  else
    rc=1
    details=()
    for pid in "${pids[@]}"; do
      exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || echo "unknown")"
      args="$(tr "\0" " " < "/proc/$pid/cmdline" 2>/dev/null || echo "")"
      details+=("${pid}=${exe} ${args}")
    done
    echo "$p: ${details[*]}"
  fi
done
exit $rc
'
    ev_step "$S" postcheck-procs --cwd "$WS" --allow-fail --merge -- bash -c "$postcheck_procs_script" _ "${SCRIPT_DIR}/evlib.sh"

    ev_step "$S" boot-id-after --cwd "${WS}/src/agent" -- cat /proc/sys/kernel/random/boot_id
    ev_step "$S" ceph-source-head-after --cwd "${WS}/src/agent" -- git -C "$CEPH_SOURCE" rev-parse HEAD
    ev_step "$S" ceph-source-status-after --cwd "${WS}/src/agent" -- git -C "$CEPH_SOURCE" status --porcelain
    ev_step "$S" home-listing-after --cwd "${WS}/src/agent" -- ls -1A /work

    SCAN_DIR="${WS}/scan"
    mkdir -p "$SCAN_DIR"
    ev_step "$SCAN_DIR" scan-1 --cwd "$WS" --allow-fail -- python3 "${WS}/src/agent/tests/integration/provenance.py" scan "${WS}/evidence" "${WS}/it"
    scan1_rc="$(cat "${SCAN_DIR}/scan-1.rc")"
    if [[ "$scan1_rc" == "2" ]]; then
      echo "scan-1 failed with error rc=2" >&2
      exit 2
    fi

    ev_step "$SCAN_DIR" forbidden-files --cwd "$WS" --allow-fail -- bash -c 'find "$1" "$2" \( -name ceph.conf -o -name "*keyring*" \) -print' _ "${WS}/evidence" "${WS}/it"
    if [[ -s "${SCAN_DIR}/forbidden-files.out" ]]; then
      echo "Forbidden files found in evidence or it!" >&2
      exit 2
    fi

    if [[ "$scan1_rc" == "1" ]]; then
      ev_step "$SCAN_DIR" redact --cwd "$WS" -- python3 "${WS}/src/agent/tests/integration/provenance.py" redact "${WS}/evidence" "${WS}/it"
    fi

    ev_step "$SCAN_DIR" scan-2 --cwd "$WS" --allow-fail -- python3 "${WS}/src/agent/tests/integration/provenance.py" scan "${WS}/evidence" "${WS}/it"
    scan2_rc="$(cat "${SCAN_DIR}/scan-2.rc")"
    if [[ "$scan2_rc" != "0" ]]; then
      echo "scan-2 failed with rc=$scan2_rc" >&2
      exit 2
    fi

    mkdir -p "${WS}/evidence/steps/finalize-scan"
    cp -a "${SCAN_DIR}/." "${WS}/evidence/steps/finalize-scan/"

    RECEIPTS_DIR="${WS}/receipts"
    mkdir -p "$RECEIPTS_DIR"
    ev_step "$RECEIPTS_DIR" provenance --cwd "${WS}/src/agent" --stdout "${WS}/evidence/provenance.md" -- python3 tests/integration/provenance.py render --ws "$WS" --run-id "$RUN_ID"

    ev_step "$RECEIPTS_DIR" scan-provenance --cwd "$WS" --allow-fail -- python3 "${WS}/src/agent/tests/integration/provenance.py" scan "${WS}/evidence/provenance.md"
    scan_prov_rc="$(cat "${RECEIPTS_DIR}/scan-provenance.rc")"
    if [[ "$scan_prov_rc" != "0" ]]; then
      echo "scan-provenance failed with rc=$scan_prov_rc" >&2
      exit 2
    fi

    PKG_DIR="${WS}/package"
    mkdir -p "$PKG_DIR"
    ev_step "$PKG_DIR" tar --cwd "$WS" -- tar -C "$WS" -czf "${PKG_DIR}/evidence-${RUN_ID}.tgz" evidence it
    ev_step "$PKG_DIR" sha256 --cwd "$PKG_DIR" --stdout "${PKG_DIR}/evidence-${RUN_ID}.tgz.sha256" -- sha256sum "evidence-${RUN_ID}.tgz"

    phase_exit_code=0
    ;;

  *)
    echo "Unknown phase: $PHASE" >&2
    exit 2
    ;;
esac
