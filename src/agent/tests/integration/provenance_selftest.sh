#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Selftest script for provenance.py and evlib.sh functions.
# Spec reference: docs/PLANS/gc/FIX_v2.md §6.5.
# Key Invariant: Strict assertion verification for step recording, secret scan/redaction, and report rendering.
# Boundary: Test harness verification executed before validation runs.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROV_PY="${SCRIPT_DIR}/provenance.py"
EVLIB_SH="${SCRIPT_DIR}/evlib.sh"

TEST_TMP="$(mktemp -d /tmp/provenance-selftest.XXXXXXXX)"
trap 'rm -rf "$TEST_TMP"' EXIT

# Source evlib
# shellcheck source=/dev/null
source "$EVLIB_SH"

# 1. evlib-quoting
test_evlib_quoting() {
  local step_dir="$TEST_TMP/step_quoting"
  local arg1="echo"
  local arg2="arg with space"
  local arg3="arg with 'single quote'"

  ev_step "$step_dir" qstep -- "$arg1" "$arg2" "$arg3" >/dev/null 2>&1

  for ext in cwd start end rc out err cmd; do
    if [[ ! -f "$step_dir/qstep.$ext" ]]; then
      echo "FAIL evlib-quoting: missing $step_dir/qstep.$ext"
      exit 1
    fi
  done

  # Verify quoting round-trip
  eval "set -- $(cat "$step_dir/qstep.cmd")"
  if [[ "$1" != "$arg1" || "$2" != "$arg2" || "$3" != "$arg3" || $# -ne 3 ]]; then
    echo "FAIL evlib-quoting: eval arguments do not match original"
    exit 1
  fi
  echo "PASS evlib-quoting"
}

# 2. evlib-rc
test_evlib_rc() {
  local step_dir="$TEST_TMP/step_rc"
  mkdir -p "$step_dir"

  local rc1=0
  ev_step "$step_dir" f1 -- false >/dev/null 2>&1 || rc1=$?
  if [[ $rc1 -ne 1 ]]; then
    echo "FAIL evlib-rc: expected exit 1 from false without allow-fail, got $rc1"
    exit 1
  fi

  local rc2=0
  ev_step "$step_dir" f2 --allow-fail -- false >/dev/null 2>&1 || rc2=$?
  if [[ $rc2 -ne 0 ]]; then
    echo "FAIL evlib-rc: expected exit 0 from false with allow-fail, got $rc2"
    exit 1
  fi

  if [[ "$(cat "$step_dir/f1.rc")" != "1" || "$(cat "$step_dir/f2.rc")" != "1" ]]; then
    echo "FAIL evlib-rc: .rc file did not record exit code 1"
    exit 1
  fi

  # Test merge
  ev_step "$step_dir" m1 --merge -- bash -c 'echo "to stderr" >&2' >/dev/null 2>&1
  if ! grep -q "to stderr" "$step_dir/m1.out"; then
    echo "FAIL evlib-rc: stderr not found in stdout with --merge"
    exit 1
  fi
  if [[ -s "$step_dir/m1.err" ]]; then
    echo "FAIL evlib-rc: .err file is not empty with --merge"
    exit 1
  fi

  echo "PASS evlib-rc"
}

# 3. render-empty
test_render_empty() {
  local empty_ws="$TEST_TMP/empty_ws"
  mkdir -p "$empty_ws/evidence/steps"
  touch "$empty_ws/evidence/steps/integration-TEST_EMPTY.done"

  local out
  out="$(python3 "$PROV_PY" render --ws "$empty_ws" --run-id "TEST_EMPTY")"

  if ! echo "$out" | grep -q "not evidenced"; then
    echo "FAIL render-empty: expected 'not evidenced' in empty render"
    exit 1
  fi

  # Every check in P8 must be **no**
  local p8_checks
  p8_checks="$(echo "$out" | awk '/## P8\. Checks/{flag=1; next} flag && /^- /{print}')"
  if echo "$p8_checks" | grep -q '\*\*yes\*\*'; then
    echo "FAIL render-empty: expected all checks in P8 to be **no**"
    exit 1
  fi

  local no_count
  no_count="$(echo "$p8_checks" | grep -c '\*\*no\*\*')"
  if [[ $no_count -ne 11 ]]; then
    echo "FAIL render-empty: expected exactly 11 checks with **no**, got $no_count"
    exit 1
  fi

  echo "PASS render-empty"
}

# 4. tags
test_tags() {
  local tags_ws="$TEST_TMP/tags_ws"
  mkdir -p "$tags_ws/evidence/steps/build"

  # Bad agent tags: includes testhooks
  echo -e "/bin/agent: go1.24\n\tbuild\t-tags=librados,testhooks" > "$tags_ws/evidence/steps/build/bininfo-rgw-tiering-agent.out"
  echo -e "/bin/agent-testhooks: go1.24\n\tbuild\t-tags=librados,testhooks" > "$tags_ws/evidence/steps/build/bininfo-rgw-tiering-agent-testhooks.out"
  echo -e "/bin/ingress: go1.24\n\tbuild\t-tags=librados" > "$tags_ws/evidence/steps/build/bininfo-rgw-tiering-ingress.out"
  echo -e "/bin/it-omap: go1.24\n\tbuild\t-tags=librados" > "$tags_ws/evidence/steps/build/bininfo-it-omap.out"

  local out
  out="$(python3 "$PROV_PY" render --ws "$tags_ws" --run-id "RUN_TAGS")"

  if ! echo "$out" | grep -q -- "- Go binaries have required build tags: \*\*no\*\*"; then
    echo "FAIL tags: expected build tags check to be **no**"
    exit 1
  fi

  echo "PASS tags"
}

# 5. observed
test_observed() {
  local obs_ws="$TEST_TMP/obs_ws"
  local rdir="$obs_ws/it/RUN_OBS/results"
  mkdir -p "$rdir"

  echo '{"status": "PASS"}' > "$rdir/c1.json"
  echo '{"status": "PASS"}' > "$rdir/c2.json"
  echo '{"status": "OBSERVED"}' > "$rdir/c3.json"
  echo '{"status": "FAIL"}' > "$rdir/c4.json"

  local prog_out
  prog_out="$(python3 "$PROV_PY" progress --ws "$obs_ws" --run-id "RUN_OBS")"

  if ! echo "$prog_out" | grep -q "PASS 2, OBSERVED 1, FAIL 1"; then
    echo "FAIL observed: progress line does not match expected counts: $prog_out"
    exit 1
  fi

  local render_out
  render_out="$(python3 "$PROV_PY" render --ws "$obs_ws" --run-id "RUN_OBS")"

  if ! echo "$render_out" | grep -q "| RUN_OBS | 4 | .* | 2 | 1 | 1 | 0 | 0 |"; then
    echo "FAIL observed: render table does not match expected counts"
    exit 1
  fi

  echo "PASS observed"
}

# 6. progress-stats
test_progress_stats() {
  local stat_ws="$TEST_TMP/stat_ws"
  mkdir -p "$stat_ws/evidence"

  cat <<'EOF' > "$stat_ws/evidence/progress.log"
[2026-09-30T10:00:00Z] integration RUN_ID=A: 1/32 cases with a result
[2026-09-30T10:05:00Z] integration RUN_ID=A: 2/32 cases with a result
[2026-09-30T11:00:00Z] integration RUN_ID=B: 1/32 cases with a result
[2026-09-30T11:02:00Z] integration RUN_ID=B: 2/32 cases with a result
[2026-09-30T11:04:00Z] integration RUN_ID=B: 3/32 cases with a result
EOF

  local render_out
  render_out="$(python3 "$PROV_PY" render --ws "$stat_ws" --run-id "B")"

  if ! echo "$render_out" | grep -A 5 "### RUN_ID=A" | grep -q "Lines: 2"; then
    echo "FAIL progress-stats: RUN_ID=A lines count not 2"
    exit 1
  fi
  if ! echo "$render_out" | grep -A 5 "### RUN_ID=A" | grep -q "2026-09-30T10:00:00Z"; then
    echo "FAIL progress-stats: RUN_ID=A first ts not matched"
    exit 1
  fi
  if ! echo "$render_out" | grep -A 5 "### RUN_ID=A" | grep -q "2026-09-30T10:05:00Z"; then
    echo "FAIL progress-stats: RUN_ID=A last ts not matched"
    exit 1
  fi

  if ! echo "$render_out" | grep -A 5 "### RUN_ID=B" | grep -q "Lines: 3"; then
    echo "FAIL progress-stats: RUN_ID=B lines count not 3"
    exit 1
  fi
  if ! echo "$render_out" | grep -A 5 "### RUN_ID=B" | grep -q "2026-09-30T11:00:00Z"; then
    echo "FAIL progress-stats: RUN_ID=B first ts not matched"
    exit 1
  fi
  if ! echo "$render_out" | grep -A 5 "### RUN_ID=B" | grep -q "2026-09-30T11:04:00Z"; then
    echo "FAIL progress-stats: RUN_ID=B last ts not matched"
    exit 1
  fi

  echo "PASS progress-stats"
}

# 7. wrapper
test_wrapper() {
  local wrap_ws="$TEST_TMP/wrap_ws"
  mkdir -p "$wrap_ws/evidence/steps/integration-RUN_W1"
  mkdir -p "$wrap_ws/evidence/steps/integration-RUN_W2"

  echo "bash tests/integration/run_all_fixed.sh" > "$wrap_ws/evidence/steps/integration-RUN_W1/run.cmd"
  local out1
  out1="$(python3 "$PROV_PY" render --ws "$wrap_ws" --run-id "RUN_W1")"
  if ! echo "$out1" | grep -q -- "- Integration run is tests/integration/run.sh without arguments: \*\*no\*\*"; then
    echo "FAIL wrapper: run_all_fixed.sh not rejected as wrapper"
    exit 1
  fi

  echo "bash tests/integration/run.sh I-GC-01" > "$wrap_ws/evidence/steps/integration-RUN_W2/run.cmd"
  local out2
  out2="$(python3 "$PROV_PY" render --ws "$wrap_ws" --run-id "RUN_W2")"
  if ! echo "$out2" | grep -q -- "- Integration run is tests/integration/run.sh without arguments: \*\*no\*\*"; then
    echo "FAIL wrapper: run.sh with args not rejected as wrapper"
    exit 1
  fi

  echo "PASS wrapper"
}

# 8. scan-redact
test_scan_redact() {
  local scan_dir="$TEST_TMP/scan_test"
  mkdir -p "$scan_dir"

  local target_file="$scan_dir/test.txt"
  cat <<'EOF' > "$target_file"
  secret key:  h7Ghx12345678901234567890123456789012345
"access_key": "ABCDEFGHIJKLMNOPQRST"
key = AQ12345678901234567890123456789012345678
AWS_SECRET_ACCESS_KEY=abc
EOF

  local scan_rc=0
  local scan_out
  scan_out="$(python3 "$PROV_PY" scan "$scan_dir" 2>&1)" || scan_rc=$?

  if [[ $scan_rc -ne 1 ]]; then
    echo "FAIL scan-redact: scan expected exit 1, got $scan_rc"
    exit 1
  fi
  if ! echo "$scan_out" | grep -q "matches=4"; then
    echo "FAIL scan-redact: scan expected matches=4, got: $scan_out"
    exit 1
  fi
  if echo "$scan_out" | grep -q -E "h7Ghx|ABCDEFGHIJKLMNOPQRST|AQ1234|abc"; then
    echo "FAIL scan-redact: scan output exposed secret values"
    exit 1
  fi

  python3 "$PROV_PY" redact "$scan_dir" >/dev/null

  local scan2_rc=0
  local scan2_out
  scan2_out="$(python3 "$PROV_PY" scan "$scan_dir" 2>&1)" || scan2_rc=$?

  if [[ $scan2_rc -ne 0 ]]; then
    echo "FAIL scan-redact: scan after redact expected exit 0, got $scan2_rc"
    exit 1
  fi
  if ! echo "$scan2_out" | grep -q "matches=0"; then
    echo "FAIL scan-redact: scan after redact expected matches=0, got: $scan2_out"
    exit 1
  fi

  if ! grep -q "<redacted>" "$target_file"; then
    echo "FAIL scan-redact: file does not contain <redacted>"
    exit 1
  fi

  echo "PASS scan-redact"
}

# 9. scan-negative
test_scan_negative() {
  local neg_dir="$TEST_TMP/neg_test"
  mkdir -p "$neg_dir"

  cat <<'EOF' > "$neg_dir/neg.txt"
"key_hex":"6b31c0f1e2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
secret_key: ""
e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
EOF

  local scan_rc=0
  local scan_out
  scan_out="$(python3 "$PROV_PY" scan "$neg_dir" 2>&1)" || scan_rc=$?

  if [[ $scan_rc -ne 0 ]]; then
    echo "FAIL scan-negative: expected exit 0, got $scan_rc. Output: $scan_out"
    exit 1
  fi
  if ! echo "$scan_out" | grep -q "matches=0"; then
    echo "FAIL scan-negative: expected matches=0, got: $scan_out"
    exit 1
  fi

  echo "PASS scan-negative"
}

# 10. scan-read-error
test_scan_read_error() {
  local d="$TEST_TMP/read_err_test"
  mkdir -p "$d"
  touch "$d/unreadable.txt"
  chmod 000 "$d/unreadable.txt"
  if [[ -r "$d/unreadable.txt" ]]; then
    if [[ "$(hostname)" == "build-host" || -f "/etc/ceph/ceph.conf" ]]; then
      echo "FAIL scan-read-error: running as root on build-host is not allowed"
      exit 1
    fi
    echo "SKIP scan-read-error"
    return 0
  fi
  local rc=0
  python3 "$PROV_PY" scan "$d" >/dev/null 2>&1 || rc=$?
  if [[ $rc -ne 2 ]]; then
    echo "FAIL scan-read-error: expected exit 2, got $rc"
    exit 1
  fi
  echo "PASS scan-read-error"
}

# 11. scan-missing-root
test_scan_missing_root() {
  local non_existent="$TEST_TMP/no_such_dir_12345"
  local rc=0
  python3 "$PROV_PY" scan "$non_existent" >/dev/null 2>&1 || rc=$?
  if [[ $rc -ne 2 ]]; then
    echo "FAIL scan-missing-root: expected exit 2, got $rc"
    exit 1
  fi
  echo "PASS scan-missing-root"
}

# 12. transcript-missing-each
test_transcript_missing_each() {
  local exts=(cmd cwd rc start end)
  for missing_ext in "${exts[@]}"; do
    local ws="$TEST_TMP/trans_missing_$missing_ext"
    local sdir="$ws/evidence/steps/prepare"
    mkdir -p "$sdir"
    for ext in "${exts[@]}"; do
      if [[ "$ext" != "$missing_ext" ]]; then
        echo "val_$ext" > "$sdir/s1.$ext"
      fi
    done
    local out
    out="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_T")"
    if ! echo "$out" | grep -q -- "- Every recorded step has cmd, cwd, rc, start and end: \*\*no\*\*"; then
      echo "FAIL transcript-missing-each: expected check **no** when missing .$missing_ext"
      exit 1
    fi
    if [[ "$missing_ext" == "cmd" ]]; then
      if ! echo "$out" | grep -q "| s1 |"; then
        echo "FAIL transcript-missing-each: step without .cmd did not appear in P2"
        exit 1
      fi
    fi
  done
  echo "PASS transcript-missing-each"
}

# 13. scan2-missing
test_scan2_missing() {
  local ws="$TEST_TMP/scan2_missing_ws"
  local sdir="$ws/evidence/steps/finalize-scan"
  mkdir -p "$sdir"
  for ext in cmd cwd rc start end; do
    echo "val" > "$sdir/scan-1.$ext"
    echo "val" > "$sdir/forbidden-files.$ext"
  done
  echo "0" > "$sdir/scan-1.rc"
  echo "0" > "$sdir/forbidden-files.rc"
  touch "$sdir/forbidden-files.out"

  local out
  out="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_S")"
  if ! echo "$out" | grep -q -- "- Final secret scan clean and no forbidden files: \*\*no\*\*"; then
    echo "FAIL scan2-missing: expected scan check **no** when scan-2 missing"
    exit 1
  fi
  echo "PASS scan2-missing"
}

# 14. scan2-failed
test_scan2_failed() {
  local ws="$TEST_TMP/scan2_failed_ws"
  local sdir="$ws/evidence/steps/finalize-scan"
  mkdir -p "$sdir"
  for ext in cmd cwd rc start end; do
    echo "val" > "$sdir/scan-1.$ext"
    echo "val" > "$sdir/forbidden-files.$ext"
    echo "val" > "$sdir/scan-2.$ext"
  done
  echo "0" > "$sdir/scan-1.rc"
  echo "0" > "$sdir/forbidden-files.rc"
  touch "$sdir/forbidden-files.out"
  echo "2" > "$sdir/scan-2.rc"
  echo "matches=0" > "$sdir/scan-2.out"

  local out
  out="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_S")"
  if ! echo "$out" | grep -q -- "- Final secret scan clean and no forbidden files: \*\*no\*\*"; then
    echo "FAIL scan2-failed: expected scan check **no** when scan-2.rc is 2"
    exit 1
  fi
  echo "PASS scan2-failed"
}

# 15. forbidden-out-missing
test_forbidden_out_missing() {
  local ws="$TEST_TMP/forbidden_out_ws"
  local sdir="$ws/evidence/steps/finalize-scan"
  mkdir -p "$sdir"
  for ext in cmd cwd rc start end; do
    echo "val" > "$sdir/scan-1.$ext"
    echo "val" > "$sdir/forbidden-files.$ext"
    echo "val" > "$sdir/scan-2.$ext"
  done
  echo "0" > "$sdir/scan-1.rc"
  echo "0" > "$sdir/forbidden-files.rc"
  # forbidden-files.out missing
  echo "0" > "$sdir/scan-2.rc"
  echo "matches=0" > "$sdir/scan-2.out"

  local out
  out="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_S")"
  if ! echo "$out" | grep -q -- "- Final secret scan clean and no forbidden files: \*\*no\*\*"; then
    echo "FAIL forbidden-out-missing: expected scan check **no** when forbidden-files.out is missing"
    exit 1
  fi
  echo "PASS forbidden-out-missing"
}

# 16. postcheck-out-missing
test_postcheck_out_missing() {
  local ws="$TEST_TMP/postcheck_out_ws"
  local sdir="$ws/evidence/steps/finalize"
  mkdir -p "$sdir"
  for ext in cmd cwd rc start end; do
    echo "val" > "$sdir/postcheck-procs.$ext"
  done
  echo "0" > "$sdir/postcheck-procs.rc"

  # Case 1: .out file missing
  local out1
  out1="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_P")"
  if ! echo "$out1" | grep -q -- "- No listed test process after shutdown: \*\*no\*\*"; then
    echo "FAIL postcheck-out-missing: expected check **no** when postcheck-procs.out missing"
    exit 1
  fi

  # Case 2: missing one name
  cat <<'EOF' > "$sdir/postcheck-procs.out"
ceph-mon: none
ceph-mgr: none
ceph-osd: none
ceph-mds: none
radosgw: none
rgw-tier-transitiond: none
rgw-tiering-ingress: none
rgw-tiering-agent: none
EOF
  local out2
  out2="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_P")"
  if ! echo "$out2" | grep -q -- "- No listed test process after shutdown: \*\*no\*\*"; then
    echo "FAIL postcheck-out-missing: expected check **no** when postcheck-procs.out missing a proc"
    exit 1
  fi

  echo "PASS postcheck-out-missing"
}

# 17. phase-done
test_phase_done() {
  local ws="$TEST_TMP/phase_done_ws"
  local sdir="$ws/evidence/steps"
  mkdir -p "$sdir"

  # Case 1: unit.done missing
  echo "0" > "$sdir/prepare.done"
  echo "0" > "$sdir/build.done"
  echo "0" > "$sdir/selftest.done"
  echo "0" > "$sdir/integration-RUN_PD.done"
  rm -f "$sdir/unit.done"

  local out1
  out1="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_PD")"
  if ! echo "$out1" | grep -q -- "- Phases prepare, build, unit, selftest and integration completed with rc 0: \*\*no\*\*"; then
    echo "FAIL phase-done: expected check **no** when unit.done missing"
    exit 1
  fi

  # Case 2: build.done = 1
  echo "0" > "$sdir/unit.done"
  echo "1" > "$sdir/build.done"

  local out2
  out2="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_PD")"
  if ! echo "$out2" | grep -q -- "- Phases prepare, build, unit, selftest and integration completed with rc 0: \*\*no\*\*"; then
    echo "FAIL phase-done: expected check **no** when build.done is 1"
    exit 1
  fi

  # Case 3: all 0 -> yes
  echo "0" > "$sdir/build.done"
  local out3
  out3="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_PD")"
  if ! echo "$out3" | grep -q -- "- Phases prepare, build, unit, selftest and integration completed with rc 0: \*\*yes\*\*"; then
    echo "FAIL phase-done: expected check **yes** when all phases are 0"
    exit 1
  fi

  echo "PASS phase-done"
}

# 18. runner-config
test_runner_config() {
  local ws="$TEST_TMP/runner_cfg_ws"
  local sdir="$ws/evidence/steps/integration-RUN_RC"
  mkdir -p "$sdir"

  echo "bash tests/integration/run.sh" > "$sdir/run.cmd"

  # Case 1: require_daemons=0
  echo "runner_config require_daemons=0 case_timeout=1800" > "$sdir/run.out"
  local out1
  out1="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_RC")"
  if ! echo "$out1" | grep -q -- "- Integration run is tests/integration/run.sh without arguments: \*\*no\*\*"; then
    echo "FAIL runner-config: expected **no** when require_daemons=0"
    exit 1
  fi

  # Case 2: missing header line
  echo "some other output" > "$sdir/run.out"
  local out2
  out2="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_RC")"
  if ! echo "$out2" | grep -q -- "- Integration run is tests/integration/run.sh without arguments: \*\*no\*\*"; then
    echo "FAIL runner-config: expected **no** when missing runner_config header"
    exit 1
  fi

  # Case 3: correct header
  echo "runner_config require_daemons=1 case_timeout=1800" > "$sdir/run.out"
  local out3
  out3="$(python3 "$PROV_PY" render --ws "$ws" --run-id "RUN_RC")"
  if ! echo "$out3" | grep -q -- "- Integration run is tests/integration/run.sh without arguments: \*\*yes\*\*"; then
    echo "FAIL runner-config: expected **yes** when runner_config header is correct"
    exit 1
  fi

  echo "PASS runner-config"
}

test_evlib_quoting
test_evlib_rc
test_render_empty
test_tags
test_observed
test_progress_stats
test_wrapper
test_scan_redact
test_scan_negative
test_scan_read_error
test_scan_missing_root
test_transcript_missing_each
test_scan2_missing
test_scan2_failed
test_forbidden_out_missing
test_postcheck_out_missing
test_phase_done
test_runner_config

echo "All provenance selftests passed."
