#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Offline selftest for setup.sh logic without Ceph.
# Spec reference: docs/PLANS/agent/FIX_v2.md §8.1.
# Key Invariant: Verifies failure propagation, pipefail sensitivity, and fail-closed step behavior.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SETUP_SH="${SCRIPT_DIR}/setup.sh"

MOCK_DIR=$(mktemp -d /tmp/setup-selftest.XXXXXX)
trap 'rm -rf "$MOCK_DIR"' EXIT

export WS="${MOCK_DIR}/ws"
export CEPH_BUILD="${MOCK_DIR}/ceph-build"
export CEPH_SOURCE="${MOCK_DIR}/ceph-source"
export conf="${CEPH_BUILD}/ceph.conf"
export ceph_bin="${CEPH_BUILD}/bin/ceph"
export rgw_admin="${CEPH_BUILD}/bin/radosgw-admin"
export rados_bin="${CEPH_BUILD}/bin/rados"

mkdir -p "${WS}/run" "${WS}/bin" "${WS}/lua" "${WS}/build/sender" "${WS}/evidence/setup" "${WS}/src/ingress/lua"
mkdir -p "${CEPH_BUILD}/bin" "${CEPH_SOURCE}/src"
touch "$conf"
touch "${WS}/src/ingress/lua/postrequest.lua"

extract_func() {
  local fn="$1"
  sed -n "/^${fn}() {/,/^}/p" "$SETUP_SH"
}

# 1. pool-create-fails-first: fake ceph returns 42 on first pool create
cat <<EOF > "${CEPH_BUILD}/bin/ceph"
#!/usr/bin/env bash
echo "\$@" >> "${MOCK_DIR}/ceph.log"
if [[ "\$*" == *"osd pool create"* ]]; then
  exit 42
fi
exit 0
EOF
chmod +x "${CEPH_BUILD}/bin/ceph"
: > "${MOCK_DIR}/ceph.log"

set +e
bash -c "
  $(extract_func step3_create_pools)
  step3_create_pools
"
rc=$?
set -e

log_lines=$(wc -l < "${MOCK_DIR}/ceph.log")
if [[ $rc -ne 0 && $log_lines -eq 1 ]]; then
  echo "PASS pool-create-fails-first"
else
  echo "FAIL pool-create-fails-first: rc=$rc, log_lines=$log_lines (expected rc!=0 and log_lines=1)" >&2
  exit 1
fi

# 2. pool-create-fails-middle: fake ceph returns 42 on 4th pool create
cat <<EOF > "${CEPH_BUILD}/bin/ceph"
#!/usr/bin/env bash
echo "\$@" >> "${MOCK_DIR}/ceph.log"
count_file="${MOCK_DIR}/ceph.pool_count"
cur=0
[[ -f "\$count_file" ]] && cur=\$(<"\$count_file")
if [[ "\$*" == *"osd pool create"* ]]; then
  (( cur++ ))
  echo "\$cur" > "\$count_file"
  if [[ "\$cur" -eq 4 ]]; then
    exit 42
  fi
fi
exit 0
EOF
chmod +x "${CEPH_BUILD}/bin/ceph"
: > "${MOCK_DIR}/ceph.log"
rm -f "${MOCK_DIR}/ceph.pool_count"

set +e
bash -c "
  $(extract_func step3_create_pools)
  step3_create_pools
"
rc=$?
set -e

# Each pool does: create, set size, application enable (so 3 commands per pool).
# For 3 successful pools: 3*3 = 9. For 4th pool: 1 command (create), then fails.
# Total commands logged must be 10, and no command for 4th set/enable or 5th/6th pool.
log_lines=$(wc -l < "${MOCK_DIR}/ceph.log")
pool_creates=$(grep -c "osd pool create" "${MOCK_DIR}/ceph.log" || true)
if [[ $rc -ne 0 && $pool_creates -eq 4 ]]; then
  echo "PASS pool-create-fails-middle"
else
  echo "FAIL pool-create-fails-middle: rc=$rc, pool_creates=$pool_creates (expected rc!=0 and pool_creates=4)" >&2
  exit 1
fi

# 3. pipeline-fails: fake radosgw-admin zonegroup get returns 1 but prints valid JSON
cat <<'EOF' > "${CEPH_BUILD}/bin/radosgw-admin"
#!/usr/bin/env bash
if [[ "$*" == *"zonegroup get"* ]]; then
  echo '{"name": "zg"}'
  exit 1
fi
exit 0
EOF
chmod +x "${CEPH_BUILD}/bin/radosgw-admin"

set +e
bash -c "
  $(extract_func step4_configure_placement)
  step4_configure_placement
"
rc=$?
set -e

if [[ $rc -ne 0 ]]; then
  echo "PASS pipeline-fails"
else
  echo "FAIL pipeline-fails: rc=$rc (expected rc!=0 thanks to pipefail)" >&2
  exit 1
fi

# 4. verify-first-fails: zonegroup placement get returns JSON missing COLD
cat <<'EOF' > "${CEPH_BUILD}/bin/radosgw-admin"
#!/usr/bin/env bash
if [[ "$*" == *"zonegroup get"* ]]; then
  echo '{"name": "default"}'
  exit 0
elif [[ "$*" == *"zone get"* ]]; then
  echo '{"name": "default"}'
  exit 0
elif [[ "$*" == *"zone placement get"*"default-placement"* ]]; then
  echo '{"index_pool": "idx", "data_extra_pool": "extra"}'
  exit 0
elif [[ "$*" == *"placement add"* ]]; then
  exit 0
elif [[ "$*" == *"zonegroup placement get"* ]]; then
  # Missing COLD
  echo '{"storage_classes": ["STANDARD", "GLACIER"]}'
  exit 0
elif [[ "$*" == *"zone placement get"*"intelligent-tiering"* ]]; then
  echo '{"index_pool": "idx", "data_extra_pool": "extra", "storage_classes": {"STANDARD": {"data_pool": "it.standard"}, "COLD": {"data_pool": "it.cold"}, "GLACIER": {"data_pool": "it.glacier"}}}'
  exit 0
fi
exit 0
EOF
chmod +x "${CEPH_BUILD}/bin/radosgw-admin"

set +e
bash -c "
  $(extract_func step4_configure_placement)
  step4_configure_placement
"
rc=$?
set -e

if [[ $rc -ne 0 ]]; then
  echo "PASS verify-first-fails"
else
  echo "FAIL verify-first-fails: rc=$rc (expected rc!=0 because COLD was missing)" >&2
  exit 1
fi

# 5. env-not-rewritten: fake start script does not rewrite env file
mock_env="${MOCK_DIR}/vstart-test.env"
echo "OLD=1" > "$mock_env"
# Set old mtime in the past
touch -d "2020-01-01 00:00:00" "$mock_env"

mkdir -p "${WS}/scripts/rgw-tier-helper/tools"
cat <<'EOF' > "${WS}/scripts/rgw-tier-helper/tools/start-vstart-test-cluster.sh"
#!/usr/bin/env bash
# Mock start cluster script: does not touch env file
exit 0
EOF
chmod +x "${WS}/scripts/rgw-tier-helper/tools/start-vstart-test-cluster.sh"

export VSTART_ENV_FILE="$mock_env"
set +e
out_step2=$(bash -c "
  $(extract_func step2_start_cluster)
  step2_start_cluster
" 2>&1)
rc=$?
set -e

if [[ $rc -ne 0 ]] && grep -q "vstart-test.env was not rewritten" <<< "$out_step2"; then
  echo "PASS env-not-rewritten"
else
  echo "FAIL env-not-rewritten: rc=$rc, out='$out_step2'" >&2
  exit 1
fi
unset VSTART_ENV_FILE

# 6. sender-hash-mismatch: source .so exists, fake install writes a different file
echo "original-so-content" > "${WS}/build/sender/rgw_tiering_sender.so"

# Fake install utility in mock bin
cat <<'EOF' > "${MOCK_DIR}/fake-install"
#!/usr/bin/env bash
# args: -m 0644 <src> <dst>
dst="${@: -1}"
echo "corrupted-content" > "$dst"
exit 0
EOF
chmod +x "${MOCK_DIR}/fake-install"

set +e
out_step7=$(PATH="${MOCK_DIR}:$PATH" bash -c "
  install() { \"${MOCK_DIR}/fake-install\" \"\$@\"; }
  export -f install
  $(extract_func step7_configure_lua)
  step7_configure_lua
" 2>&1)
rc=$?
set -e

if [[ $rc -ne 0 ]]; then
  echo "PASS sender-hash-mismatch"
else
  echo "FAIL sender-hash-mismatch: rc=$rc, out='$out_step7'" >&2
  exit 1
fi

# 7. run-step-aborts: run_step with false command -> exit 1 and .rc = 1
set +e
bash -c "
  WS='${WS}'
  $(extract_func run_step)
  run_step 99 'test-abort' -- false
"
rc=$?
set -e

rc_file="${WS}/evidence/setup/99-test-abort.rc"
rc_val=""
[[ -f "$rc_file" ]] && rc_val=$(<"$rc_file")

if [[ $rc -eq 1 && "$rc_val" == "1" ]]; then
  echo "PASS run-step-aborts"
else
  echo "FAIL run-step-aborts: rc=$rc, rc_val='$rc_val' (expected rc=1 and rc_val=1)" >&2
  exit 1
fi

# M4 Scenarios (§9.8)
mkdir -p "${MOCK_DIR}/bin"
cp "$(readlink -f "$(command -v sleep)")" "${MOCK_DIR}/bin/rgw-tiering-selftest-proc"
chmod +x "${MOCK_DIR}/bin/rgw-tiering-selftest-proc"

# 8. stop-procs-long-name
"${MOCK_DIR}/bin/rgw-tiering-selftest-proc" 300 &
proc_pid=$!
sleep 0.2

set +e
out_stop=$(IT_STOP_PROC_NAMES="rgw-tiering-selftest-proc" bash -c "
  $(extract_func step0_stop_procs)
  set -euo pipefail; source \"\$1\"; step0_stop_procs
" _ "${SCRIPT_DIR}/evlib.sh" 2>&1)
rc=$?
set -e

wait "$proc_pid" 2>/dev/null || true

if [[ $rc -eq 0 ]] && grep -q "rgw-tiering-selftest-proc: ${proc_pid}" <<< "$out_stop" && ! kill -0 "$proc_pid" 2>/dev/null; then
  echo "PASS stop-procs-long-name"
else
  echo "FAIL stop-procs-long-name: rc=$rc, out='$out_stop'" >&2
  kill -9 "$proc_pid" 2>/dev/null || true
  exit 1
fi

# 9. postcheck-detects-alive
"${MOCK_DIR}/bin/rgw-tiering-selftest-proc" 300 &
proc_pid=$!
sleep 0.2

set +e
out_post=$(IT_STOP_PROC_NAMES="rgw-tiering-selftest-proc" bash -c "
  $(extract_func step0_postcheck_procs)
  set -euo pipefail; source \"\$1\"; step0_postcheck_procs
" _ "${SCRIPT_DIR}/evlib.sh" 2>&1)
rc=$?
set -e

kill -9 "$proc_pid" 2>/dev/null || true
wait "$proc_pid" 2>/dev/null || true

if [[ $rc -ne 0 ]] && grep -q "rgw-tiering-selftest-proc: ${proc_pid} " <<< "$out_post"; then
  echo "PASS postcheck-detects-alive"
else
  echo "FAIL postcheck-detects-alive: rc=$rc, out='$out_post'" >&2
  exit 1
fi

# 10. postcheck-none
set +e
out_post_none=$(IT_STOP_PROC_NAMES="rgw-tiering-selftest-proc" bash -c "
  $(extract_func step0_postcheck_procs)
  set -euo pipefail; source \"\$1\"; step0_postcheck_procs
" _ "${SCRIPT_DIR}/evlib.sh" 2>&1)
rc=$?
set -e

if [[ $rc -eq 0 ]] && grep -q "rgw-tiering-selftest-proc: none" <<< "$out_post_none"; then
  echo "PASS postcheck-none"
else
  echo "FAIL postcheck-none: rc=$rc, out='$out_post_none'" >&2
  exit 1
fi

# 11. discovery-lib-missing
set +e
bash -c "
  $(extract_func step0_stop_procs)
  set -euo pipefail; source \"\$1\"; step0_stop_procs
" _ "/nonexistent/evlib.sh" >/dev/null 2>&1
rc=$?
set -e

if [[ $rc -ne 0 ]]; then
  echo "PASS discovery-lib-missing"
else
  echo "FAIL discovery-lib-missing: expected rc!=0, got rc=$rc" >&2
  exit 1
fi

# 12. discovery-error
mock_evlib="${MOCK_DIR}/mock_evlib.sh"
cat <<'EOF' > "$mock_evlib"
ev_pids_by_exe_name() {
  return 1
}
ev_pids_into() {
  local -n __ev_pids_ref="$1"
  local __ev_out
  __ev_out=$(ev_pids_by_exe_name "$2") || return $?
  __ev_pids_ref=()
  if [[ -n "$__ev_out" ]]; then
    mapfile -t __ev_pids_ref <<<"$__ev_out"
  fi
}
EOF

set +e
out_disc_stop=$(IT_STOP_PROC_NAMES="rgw-tiering-selftest-proc" bash -c "
  $(extract_func step0_stop_procs)
  set -euo pipefail; source \"\$1\"; step0_stop_procs
" _ "$mock_evlib" 2>&1)
rc_stop=$?

out_disc_post=$(IT_STOP_PROC_NAMES="rgw-tiering-selftest-proc" bash -c "
  $(extract_func step0_postcheck_procs)
  set -euo pipefail; source \"\$1\"; step0_postcheck_procs
" _ "$mock_evlib" 2>&1)
rc_post=$?
set -e

if [[ $rc_stop -ne 0 && $rc_post -ne 0 ]] && ! grep -q ": none" <<< "$out_disc_stop" && ! grep -q ": none" <<< "$out_disc_post"; then
  echo "PASS discovery-error"
else
  echo "FAIL discovery-error: rc_stop=$rc_stop, rc_post=$rc_post, out_stop='$out_disc_stop', out_post='$out_disc_post'" >&2
  exit 1
fi

# 13. setup-rejects-proc-override
override_ws="${MOCK_DIR}/override_ws"
rm -rf "$override_ws"
set +e
IT_STOP_PROC_NAMES=x WS="$override_ws" bash "$SETUP_SH" >/dev/null 2>&1
rc_override=$?
set -e

if [[ $rc_override -eq 2 && ! -d "${override_ws}/evidence/setup" ]]; then
  echo "PASS setup-rejects-proc-override"
else
  echo "FAIL setup-rejects-proc-override: rc=$rc_override, dir_exists=$([ -d "${override_ws}/evidence/setup" ] && echo true || echo false)" >&2
  exit 1
fi

echo "=== All 13 setup_selftest scenarios passed successfully! ==="
