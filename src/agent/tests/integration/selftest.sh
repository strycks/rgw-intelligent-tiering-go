#!/usr/bin/env bash
# Purpose: Offline harness validation for rgw-tiering-agent integration test runner (no Ceph required).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.5 and docs/PLANS/gc/FIX_v1.md section 7.5.
# Key Invariant: Tests runner validation, exit codes, and result enforcement across all failure/success modes.
# Boundary: Pure offline shell test; runs without Ceph, RADOS, or daemon dependencies.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=== Step 1: Running itlib_selftest.py ==="
python3 "${SCRIPT_DIR}/itlib_selftest.py"
echo "itlib_selftest.py passed!"

echo "=== Step 1b: Verify run.sh and report.py registries match ==="
python3 -c '
import re, sys

with open("'"${SCRIPT_DIR}"'/run.sh") as f:
    run_content = f.read()
m_run = re.search(r"DEFAULT_REGISTRY=\(\s*([^)]+)\)", run_content)
if not m_run:
    sys.exit("Could not find DEFAULT_REGISTRY in run.sh")
run_reg = [x.strip("\x22\x27\t ") for x in m_run.group(1).split() if x.strip("\x22\x27\t ")]

with open("'"${SCRIPT_DIR}"'/report.py") as f:
    report_content = f.read()
m_rep = re.search(r"INTEGRATION_REGISTRY\s*=\s*\[([^\]]+)\]", report_content)
if not m_rep:
    sys.exit("Could not find INTEGRATION_REGISTRY in report.py")
rep_reg = [x.strip("\x22\x27\t ,") for x in m_rep.group(1).split() if x.strip("\x22\x27\t ,")]

if run_reg != rep_reg:
    sys.exit(f"Registry mismatch:\nrun.sh: {run_reg}\nreport.py: {rep_reg}")
print(f"Registry match: {len(run_reg)} cases verified.")
'

echo "=== Step 1c: Syntax check cases/gc.sh ==="
bash -n "${SCRIPT_DIR}/cases/gc.sh"
echo "cases/gc.sh syntax OK"

echo "=== Step 2: Running runner selftests ==="

TMP_WS=$(mktemp -d /tmp/agent-selftest.XXXXXX)
trap 'rm -rf "$TMP_WS"' EXIT

export WS="$TMP_WS"
export RUN_ID="selftest-$(date +%s)"
export CEPH_BUILD="/mock/ceph-build"
export RGW_ENDPOINT="http://127.0.0.1:8000"
source "${SCRIPT_DIR}/evlib.sh"
source "${SCRIPT_DIR}/lib.sh"

mkdir -p "${WS}/bin" "${WS}/run"
# Create mock it-omap binary in WS/bin if needed
touch "${WS}/bin/it-omap"
chmod +x "${WS}/bin/it-omap"

echo "=== Step 2a: Mock it-omap fault injection and helper validation ==="
cat <<'EOF' > "${WS}/bin/mock-it-omap"
#!/usr/bin/env python3
# Mock it-omap for selftest: serves one ACTIVE control ".b_inst" and fails on demand via MOCK_FAIL.
import json, os, sys
args = sys.argv[1:]
mode = args[0]
opts = dict(zip(args[1::2], args[2::2]))
pool, oid, key_hex = opts.get("--pool"), opts.get("--oid", ""), opts.get("--key-hex", "")
kind = "control" if (pool == "tiering-state" and oid == ".b_inst") else "data"
for spec in filter(None, os.environ.get("MOCK_FAIL", "").split(",")):
    parts = spec.split(":")
    if parts[0] == mode and parts[1] == pool and (len(parts) < 3 or parts[2] == kind):
        sys.stderr.write("mock rados error\n")
        sys.exit(1)
if mode == "ls":
    oids = json.loads(os.environ.get("MOCK_SCHED_OIDS", "[]")) if pool == "tiering-schedule" else []
    print(json.dumps({"oids": oids}))
    sys.exit(0)
if kind == "control":
    fields = {"bucket_name": "b", "shard_version": "0", "num_shards": "1",
              "reshard_status": "ACTIVE", "target_num_shards": "1"}
    name = bytes.fromhex(key_hex).decode()
    if name in fields:
        print(json.dumps({"object_exists": True, "key_present": True, "value_hex": fields[name].encode().hex()}))
    else:
        print(json.dumps({"object_exists": True, "key_present": False, "value_hex": ""}))
    sys.exit(0)
present = pool == "tiering-schedule" and key_hex == os.environ.get("MOCK_SCHED_KEY_HEX", "")
print(json.dumps({"object_exists": present, "key_present": present, "value_hex": "31" if present else ""}))
EOF
chmod +x "${WS}/bin/mock-it-omap"

(
  export IT_OMAP_BIN="${WS}/bin/mock-it-omap"
  export ITLIB_PY="${SCRIPT_DIR}/itlib.py"
  source "${SCRIPT_DIR}/lib.sh"
  init_case "SELFTEST"

  echo "--- Testing failure matrix F1..F8 ---"
  run_f() {
    local label="$1"
    shift
    set +e
    "$@" > /dev/null 2>&1
    local rc=$?
    set -e
    if [[ "$rc" -eq 0 ]]; then
      echo "FAIL: $label unexpectedly succeeded (rc=0)" >&2
      exit 1
    fi
    echo "  OK: $label rc=$rc"
  }

  dummy_var=""
  MOCK_FAIL="get:tiering-state:data" run_f "F1 state_raw_inst data fail" state_raw_inst dummy_var ns b_inst 6b31
  MOCK_FAIL="get:tiering-cnt" run_f "F2 cnt_raw_inst cnt fail" cnt_raw_inst dummy_var ns b_inst 6b31 1
  MOCK_FAIL="get:tiering-schedule" run_f "F3 schedule_has_inst sched fail" schedule_has_inst dummy_var ns 5 b_inst 6b31
  MOCK_FAIL="get:tiering-state:control" run_f "F4 schedule_has_inst ctrl fail" schedule_has_inst dummy_var ns 5 b_inst 6b31
  MOCK_FAIL="ls:tiering-schedule" run_f "F5 schedule_days_inst ls fail" schedule_days_inst dummy_var ns b_inst 6b31
  MOCK_SCHED_OIDS='["5..b_inst.0.0"]' MOCK_FAIL="get:tiering-schedule" run_f "F6 schedule_days_inst get fail" schedule_days_inst dummy_var ns b_inst 6b31
  MOCK_FAIL="get:tiering-state:control" run_f "F7 control_fields_inst ctrl fail" control_fields_inst dummy_var ns b_inst
  MOCK_FAIL="ls:tiering-cnt" run_f "F8 bucket_oids_inst ls fail" bucket_oids_inst dummy_var tiering-cnt ns b_inst

  echo "--- Testing success paths G1..G4 ---"
  out=""
  schedule_has_inst out ns 5 b_inst 6b31
  jq -e '.key_present == false and .oid == "5..b_inst.0.0"' <<< "$out" >/dev/null
  echo "  OK: G1 schedule_has_inst absent"

  MOCK_SCHED_KEY_HEX="6b31" schedule_has_inst out ns 5 b_inst 6b31
  jq -e '.key_present == true' <<< "$out" >/dev/null
  echo "  OK: G2 schedule_has_inst present"

  MOCK_SCHED_OIDS='["5..b_inst.0.0"]' MOCK_SCHED_KEY_HEX="6b31" schedule_days_inst out ns b_inst 6b31
  jq -e '. == [5]' <<< "$out" >/dev/null
  echo "  OK: G3 schedule_days_inst [5]"

  cnt_raw_inst out ns b_inst 6b31 1
  jq -e '.key_present == false' <<< "$out" >/dev/null
  echo "  OK: G4 cnt_raw_inst absent"

  echo "--- Testing key_jobs_summary L1..L4 ---"
  cat <<'EOF' > "${WS}/l1.log"
{"event":"job","key_hex":"6b31","path":"gc","result":"committed","state_deleted":true,"counters_deleted":1}
{"event":"job","key_hex":"6b31","path":"no_data","result":"committed"}
{"event":"job","key_hex":"6b32","path":"k0"}
{"event":"pass_summary"}
EOF
  s1=$(key_jobs_summary "${WS}/l1.log" "6b31")
  jq -e '.total == 2 and .gc_count == 1 and .first_path == "gc" and .other_not_no_data == 0 and .gc.counters_deleted == 1' <<< "$s1" >/dev/null
  echo "  OK: L1 key_jobs_summary gc committed"

  cat <<'EOF' > "${WS}/l2.log"
{"event":"job","key_hex":"6b31","path":"gc","result":"dropped"}
{"event":"job","key_hex":"6b31","path":"gc","result":"committed"}
EOF
  s2=$(key_jobs_summary "${WS}/l2.log" "6b31")
  jq -e '.gc_count == 2 and .gc == null' <<< "$s2" >/dev/null
  echo "  OK: L2 key_jobs_summary multiple gc"

  cat <<'EOF' > "${WS}/l3.log"
{"event":"job","key_hex":"6b31","path":"gc","result":"committed"}
{"event":"job","key_hex":"6b31","path":"k0","result":"committed"}
EOF
  s3=$(key_jobs_summary "${WS}/l3.log" "6b31")
  jq -e '.other_not_no_data == 1' <<< "$s3" >/dev/null
  echo "  OK: L3 key_jobs_summary other not no_data"

  cat <<'EOF' > "${WS}/l4.log"
{"event":"job","key_hex":"6b31","path":"no_data","result":"dropped"}
EOF
  s4=$(key_jobs_summary "${WS}/l4.log" "6b31")
  jq -e '.other_not_no_data == 1 and .gc_count == 0 and .first_path == "no_data"' <<< "$s4" >/dev/null
  echo "  OK: L4 key_jobs_summary no_data dropped"
)

MOCK_CASES_DIR="${WS}/mock_cases"
mkdir -p "$MOCK_CASES_DIR"

SCENARIOS_RUN=0
LAST_RUN_ID=""

run_scenario() {
  local desc="$1"
  local cid="$2"
  local case_fn_body="$3"
  local expected_status="$4"
  local expected_exit="$5"
  local run_arg="${6:-$cid}"

  SCENARIOS_RUN=$((SCENARIOS_RUN + 1))
  echo "Testing scenario: $desc..."

  # Setup fresh case file
  cat <<EOF > "${MOCK_CASES_DIR}/mock.sh"
#!/usr/bin/env bash
${cid//-/_}() {
${case_fn_body}
}
EOF

  local run_id="run-$(date -u +%s%N)"
  local out_file="${WS}/${run_id}.out"
  local actual_exit=0

  set +e
  RUN_ID="$run_id" IT_REQUIRE_DAEMONS=0 IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "$run_arg" > "$out_file" 2>&1
  actual_exit=$?
  set -e

  # Verify exit code
  if [[ "$actual_exit" -ne "$expected_exit" ]]; then
    echo "FAIL [$desc]: expected exit code $expected_exit, got $actual_exit" >&2
    cat "$out_file" >&2
    exit 1
  fi

  # Verify output status string if not an argument rejection
  if [[ -n "$expected_status" ]]; then
    if ! grep -q -- "--- ${expected_status} ${cid}" "$out_file"; then
      echo "FAIL [$desc]: expected status '--- ${expected_status} ${cid}' in output" >&2
      cat "$out_file" >&2
      exit 1
    fi
  fi

  LAST_RUN_ID="$run_id"
  echo "  OK: $desc (exit=$actual_exit, status=${expected_status:-none})"
}

# 1. Valid PASS -> --- PASS, exit 0
run_scenario "valid PASS" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  write_result "I-CAS-01" "PASS"
' "PASS" 0

# 2. FAIL (one ok=false) -> --- FAIL, exit 1
run_scenario "FAIL one ok=false" "I-CAS-01" '
  record_assertion "assert1" "1" "2" "false"
  write_result "I-CAS-01" "FAIL"
' "FAIL" 1

# 3. false command in case -> ERROR, exit 2
run_scenario "false command mid-case" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  false
  write_result "I-CAS-01" "PASS"
' "ERROR" 2

# 4. result not recorded -> ERROR, exit 2
run_scenario "no result written" "I-CAS-01" '
  :
' "ERROR" 2

# 5. Corrupt JSON -> ERROR, exit 2
run_scenario "JSON hong" "I-CAS-01" '
  mkdir -p "${WS}/it/${RUN_ID}/results"
  echo "{broken json" > "${WS}/it/${RUN_ID}/results/I-CAS-01.json"
' "ERROR" 2

# 6. wrong .id -> ERROR, exit 2
run_scenario "wrong .id" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  write_result "WRONG-ID" "PASS"
' "ERROR" 2

# 7. PASS with ok=false -> ERROR, exit 2
run_scenario "PASS but with ok=false" "I-CAS-01" '
  record_assertion "assert1" "1" "2" "false"
  # Force status to PASS despite false assertion
  CURRENT_STATUS="PASS"
  write_result "I-CAS-01" "PASS"
' "ERROR" 2

# 8. NOT_RUN without reason -> ERROR, exit 2
run_scenario "NOT_RUN without reason" "I-CAS-01" '
  write_result "I-CAS-01" "NOT_RUN" ""
' "ERROR" 2

# 9. Unknown ID on command line -> exit 2, runs no case
run_scenario "unknown ID on command line" "UNKNOWN-ID-99" '
  :
' "" 2 "UNKNOWN-ID-99"

# 10. OBSERVED for non-O-01 ID -> ERROR, exit 2
run_scenario "OBSERVED for ID other than O-01" "I-CAS-01" '
  record_assertion "obs1" "obs" "obs" "true"
  write_result "I-CAS-01" "OBSERVED"
' "ERROR" 2

# 11. helper error schedule -> ERROR, exit 2
export IT_OMAP_BIN="${WS}/bin/mock-it-omap"
export ITLIB_PY="${SCRIPT_DIR}/itlib.py"
export MOCK_FAIL="get:tiering-schedule"
run_scenario "helper schedule error" "I-GC-01" '
  init_case I-GC-01
  local s
  schedule_has_inst s ns 5 b_inst 6b31
  assert_eq x false "$(jq -r .key_present <<< "$s")"
  write_result I-GC-01 "$CURRENT_STATUS"
' "ERROR" 2

res_file="${WS}/it/${LAST_RUN_ID}/results/I-GC-01.json"
if [[ -f "$res_file" ]]; then
  if jq -e '.assertions[]? | select(.name == "x" and .ok == true)' "$res_file" >/dev/null 2>&1; then
    echo "FAIL [helper schedule error]: result file contains assertion x with ok=true" >&2
    exit 1
  fi
fi
unset MOCK_FAIL

# 12. drain error listing -> ERROR, exit 2
cat <<'EOF' > "${WS}/bin/rgw-tiering-agent"
#!/usr/bin/env bash
echo '{"event":"job","key_hex":"6b31","path":"gc","result":"committed"}'
exit 0
EOF
chmod +x "${WS}/bin/rgw-tiering-agent"

export MOCK_FAIL="ls:tiering-schedule"
run_scenario "drain listing error" "I-GC-01" '
  init_case I-GC-01
  gc_drain drain b_inst 6b31 5 4
  write_result I-GC-01 PASS
' "ERROR" 2
unset MOCK_FAIL

# 13. dependency not PASS -> dependent case NOT_RUN
SCENARIOS_RUN=$((SCENARIOS_RUN + 1))
echo "Testing scenario: dependency not PASS..."
run_id="run-dep-$(date -u +%s%N)"
cat <<EOF > "${MOCK_CASES_DIR}/mock.sh"
#!/usr/bin/env bash
I_E2E_01() {
  record_assertion "a" "1" "2" "false"
  write_result "I-E2E-01" "FAIL"
}
I_E2E_02() {
  record_assertion "a" "1" "1" "true"
  write_result "I-E2E-02" "PASS"
}
EOF
out_dep="${WS}/dep.out"
set +e
RUN_ID="$run_id" IT_REQUIRE_DAEMONS=0 IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "I-E2E-01" "I-E2E-02" > "$out_dep" 2>&1
dep_exit=$?
set -e
if ! grep -q -- "--- NOT_RUN I-E2E-02" "$out_dep"; then
  echo "FAIL [dependency not PASS]: expected '--- NOT_RUN I-E2E-02' in output" >&2
  cat "$out_dep" >&2
  exit 1
fi
echo "  OK: dependency not PASS (status=NOT_RUN)"

echo "=== Step 3: Running new M6 selftest scenarios (§8.8) ==="

# S1. cleanup-runs-on-error
TMP_T="${WS}/cleanup_test_dir"
mkdir -p "$TMP_T"
run_scenario "cleanup-runs-on-error" "I-CAS-01" "
  register_cleanup c1 -- touch '${TMP_T}/c1'
  false
  write_result I-CAS-01 PASS
" "ERROR" 2

if [[ -f "${TMP_T}/c1" ]]; then
  cl_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-c1.rc")
  if [[ "$cl_rc" -eq 0 ]]; then
    echo "OK: cleanup-runs-on-error"
  else
    echo "FAIL: cleanup-runs-on-error: 01-c1.rc=$cl_rc != 0" >&2
    exit 1
  fi
else
  echo "FAIL: cleanup-runs-on-error: ${TMP_T}/c1 does not exist" >&2
  exit 1
fi

# S2. cleanup-failure-is-error
run_scenario "cleanup-failure-is-error" "I-CAS-01" "
  register_cleanup c1 -- false
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
if [[ "$err_reason" == "cleanup failed" ]]; then
  echo "OK: cleanup-failure-is-error"
else
  echo "FAIL: cleanup-failure-is-error: error_reason='$err_reason' (expected 'cleanup failed')" >&2
  exit 1
fi

# S3. bg-leak-detected
cp /bin/sleep "${WS}/bin/rgw-tiering-agent"
chmod +x "${WS}/bin/rgw-tiering-agent"
run_scenario "bg-leak-detected" "I-CAS-01" "
  local bg_p
  start_bg agent_leak bg_p --keep -- '${WS}/bin/rgw-tiering-agent' 300
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
rem_pids=($(ev_pids_by_exe_name "rgw-tiering-agent"))
if [[ "$err_reason" == "leaked process"* && ${#rem_pids[@]} -eq 0 ]]; then
  echo "OK: bg-leak-detected"
else
  echo "FAIL: bg-leak-detected: error_reason='$err_reason', rem_pids='${rem_pids[*]}'" >&2
  exit 1
fi

# S4. timeout-runs-cleanup
TMP_TIMEOUT_CLEAN="${TMP_T}/timeout_cleaned"
rm -f "$TMP_TIMEOUT_CLEAN"
run_id="run-timeout-$(date -u +%s%N)"
cat <<EOF > "${MOCK_CASES_DIR}/mock.sh"
#!/usr/bin/env bash
I_CAS_01() {
  register_cleanup c_timeout -- touch '${TMP_TIMEOUT_CLEAN}'
  sleep 30
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
}
EOF
out_timeout="${WS}/timeout.out"
set +e
RUN_ID="$run_id" IT_REQUIRE_DAEMONS=0 IT_CASE_TIMEOUT=2 IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "I-CAS-01" > "$out_timeout" 2>&1
timeout_exit=$?
set -e

if grep -q -- "--- ERROR I-CAS-01" "$out_timeout" && [[ -f "$TMP_TIMEOUT_CLEAN" ]]; then
  echo "OK: timeout-runs-cleanup"
else
  echo "FAIL: timeout-runs-cleanup: timeout_cleaned file missing or not ERROR" >&2
  cat "$out_timeout" >&2
  exit 1
fi

# S5. pids-by-exe-long-name
cp /bin/sleep "${WS}/bin/rgw-tier-transitiond"
chmod +x "${WS}/bin/rgw-tier-transitiond"
"${WS}/bin/rgw-tier-transitiond" 30 &
trans_pid=$!
sleep 0.2

found_pids=($(ev_pids_by_exe_name "rgw-tier-transitiond"))
trunc_pids=($(ev_pids_by_exe_name "rgw-tier-transi"))
stop_pid "$trans_pid" "${WS}/bin/rgw-tier-transitiond"

if [[ "${found_pids[*]}" == *"$trans_pid"* && ${#trunc_pids[@]} -eq 0 ]]; then
  echo "OK: pids-by-exe-long-name"
else
  echo "FAIL: pids-by-exe-long-name: found='${found_pids[*]}', trunc='${trunc_pids[*]}'" >&2
  exit 1
fi

# S6. capture-raw-evidence
(
  source "${SCRIPT_DIR}/lib.sh"
  init_case "I-CAS-01"
  v=""
  capture v c1 -- bash -c 'echo dummy > "$ITLIB_RAW_DIR/01-x.out"; echo hi'
  found_raw=0
  for ev in "${CURRENT_EVIDENCE[@]}"; do
    if [[ "$ev" == "results/I-CAS-01/01-c1.raw/01-x.out" ]]; then
      found_raw=1
      break
    fi
  done
  if [[ "$v" == "hi" && -f "${CURRENT_CASE_DIR}/01-c1.cmd" && -f "${CURRENT_CASE_DIR}/01-c1.out" && -f "${CURRENT_CASE_DIR}/01-c1.err" && -f "${CURRENT_CASE_DIR}/01-c1.rc" && -f "${CURRENT_CASE_DIR}/01-c1.raw/01-x.out" && $found_raw -eq 1 ]]; then
    echo "OK: capture-raw-evidence"
  else
    echo "FAIL: capture-raw-evidence: v='$v', evidence count=${#CURRENT_EVIDENCE[@]}, found_raw=$found_raw" >&2
    exit 1
  fi
)

# S7. no-helper-substitution
sub_matches=$(grep -nE '\$\((bucket_id|identity|cnt_total|schedule_has|schedule_days|bucket_oids|ing_cnt|state_raw_inst|cnt_raw_inst|schedule_has_inst|schedule_days_inst|control_fields_inst|bucket_oids_inst)\b' "${SCRIPT_DIR}"/cases/*.sh "${SCRIPT_DIR}"/lib.sh || true)
forbidden_matches=$(grep -nE '\|\| true|/dev/null|pgrep|pidof|pkill' "${SCRIPT_DIR}"/cases/*.sh "${SCRIPT_DIR}"/run.sh "${SCRIPT_DIR}"/setup.sh || true)

if [[ -z "$sub_matches" && -z "$forbidden_matches" ]]; then
  echo "OK: no-helper-substitution"
else
  echo "FAIL: no-helper-substitution:" >&2
  [[ -n "$sub_matches" ]] && echo "  substitutions: $sub_matches" >&2
  [[ -n "$forbidden_matches" ]] && echo "  forbidden: $forbidden_matches" >&2
  exit 1
fi

# M4 Scenarios (§9.8)
# restore-mode-set-fails
cat <<'EOF' > "${WS}/bin/rgw-tiering-agent"
#!/usr/bin/env bash
exit 3
EOF
chmod +x "${WS}/bin/rgw-tiering-agent"

ingress_started_file="${TMP_T}/ingress-started"
rm -f "$ingress_started_file"
cat <<EOF > "${WS}/bin/rgw-tiering-ingress"
#!/usr/bin/env bash
touch "$ingress_started_file"
exit 0
EOF
chmod +x "${WS}/bin/rgw-tiering-ingress"
touch "${WS}/agent.json"

run_scenario "restore-mode-set-fails" "I-CAS-01" "
  register_cleanup restore_mode -- restore_mode_60
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
cl_rc=""
[[ -f "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-restore_mode.rc" ]] && cl_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-restore_mode.rc")

if [[ "$err_reason" == "cleanup failed" && "$cl_rc" == "3" && ! -f "$ingress_started_file" ]]; then
  echo "OK: restore-mode-set-fails"
else
  echo "FAIL: restore-mode-set-fails: err_reason='$err_reason', cl_rc='$cl_rc', ingress_started=$([ -f "$ingress_started_file" ] && echo true || echo false)" >&2
  exit 1
fi

# restart-stop-fails
cat <<'EOF' > "${WS}/bin/rgw-tiering-agent"
#!/usr/bin/env bash
exit 0
EOF
chmod +x "${WS}/bin/rgw-tiering-agent"

rm -f "$ingress_started_file"
sleep 300 &
sleep_pid=$!

mkdir -p "${WS}/run"
echo "$sleep_pid" > "${WS}/run/ingress.pid"
touch "${WS}/run/access.sock" "${WS}/run/ingress.lock"

run_scenario "restart-stop-fails" "I-CAS-01" "
  register_cleanup restore_mode -- restore_mode_60
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
sock_exists=$([ -f "${WS}/run/access.sock" ] && echo true || echo false)
lock_exists=$([ -f "${WS}/run/ingress.lock" ] && echo true || echo false)

kill -9 "$sleep_pid" 2>/dev/null || true
wait "$sleep_pid" 2>/dev/null || true

if [[ "$err_reason" == "cleanup failed" && ! -f "$ingress_started_file" && "$sock_exists" == "true" && "$lock_exists" == "true" ]]; then
  echo "OK: restart-stop-fails"
else
  echo "FAIL: restart-stop-fails: err_reason='$err_reason', ingress_started=$([ -f "$ingress_started_file" ] && echo true || echo false), sock=$sock_exists, lock=$lock_exists" >&2
  exit 1
fi
rm -f "${WS}/run/access.sock" "${WS}/run/ingress.lock" "${WS}/run/ingress.pid"

# cleanup-continues-after-failure
marker_file="${TMP_T}/marker"
touch "$marker_file"

run_scenario "cleanup-continues-after-failure" "I-CAS-01" "
  register_cleanup rm_marker -- rm -f '${marker_file}'
  register_cleanup fail -- python3 -c 'import sys; sys.exit(4)'
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

fail_rc=""
rm_rc=""
[[ -f "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-fail.rc" ]] && fail_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-fail.rc")
[[ -f "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/02-rm_marker.rc" ]] && rm_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/02-rm_marker.rc")

if [[ "$fail_rc" == "4" && "$rm_rc" == "0" && ! -f "$marker_file" ]]; then
  echo "OK: cleanup-continues-after-failure"
else
  echo "FAIL: cleanup-continues-after-failure: fail_rc='$fail_rc', rm_rc='$rm_rc', marker_exists=$([ -f "$marker_file" ] && echo true || echo false)" >&2
  exit 1
fi

# no-pid-substitution
pid_sub_matches=$(grep -nE '<\(ev_pids_by_exe_name|\(\$\(ev_pids_by_exe_name' "${SCRIPT_DIR}/run.sh" "${SCRIPT_DIR}/setup.sh" "${SCRIPT_DIR}/lib.sh" "${SCRIPT_DIR}/validate_buildhost.sh" "${SCRIPT_DIR}"/cases/*.sh || true)
if [[ -z "$pid_sub_matches" ]]; then
  echo "OK: no-pid-substitution"
else
  echo "FAIL: no-pid-substitution: $pid_sub_matches" >&2
  exit 1
fi

echo "=== All selftest scenarios passed successfully! ==="
exit 0
