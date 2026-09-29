#!/usr/bin/env bash
# Purpose: Offline harness validation for rgw-tiering-agent integration test runner (no Ceph required).
# Spec reference: docs/PLANS/agent/FIX_v1.md §8.5.
# Key Invariant: Tests runner validation, exit codes, and result enforcement across all 11 failure/success modes.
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

echo "=== Step 2: Running runner selftests across 11 scenarios ==="

TMP_WS=$(mktemp -d /tmp/agent-selftest.XXXXXX)
trap 'rm -rf "$TMP_WS"' EXIT

export WS="$TMP_WS"
export CEPH_BUILD="/mock/ceph-build"
export RGW_ENDPOINT="http://127.0.0.1:8000"

mkdir -p "${WS}/bin" "${WS}/run"
# Create mock it-omap binary in WS/bin if needed
touch "${WS}/bin/it-omap"
chmod +x "${WS}/bin/it-omap"

echo "=== Step 2a: Verify *_inst helpers exit != 0 when it-omap fails ==="
cat <<'EOF' > "${WS}/bin/failing-it-omap"
#!/bin/sh
echo "mock rados error" >&2
exit 1
EOF
chmod +x "${WS}/bin/failing-it-omap"

(
  export IT_OMAP_BIN="${WS}/bin/failing-it-omap"
  export ITLIB_PY="${SCRIPT_DIR}/itlib.py"
  source "${SCRIPT_DIR}/lib.sh"

  for helper_call in \
    "state_raw_inst ns b_inst 00" \
    "cnt_raw_inst ns b_inst 00 ing1" \
    "schedule_has_inst ns 1 b_inst 00" \
    "control_fields_inst ns b_inst" \
    "bucket_oids_inst pool ns b_inst"
  do
    set +e
    $helper_call > /dev/null 2>&1
    rc=$?
    set -e
    if [[ "$rc" -eq 0 ]]; then
      echo "FAIL: $helper_call unexpectedly succeeded with failing it-omap" >&2
      exit 1
    fi
    echo "  OK: $helper_call exited $rc on it-omap failure"
  done
)

MOCK_CASES_DIR="${WS}/mock_cases"
mkdir -p "$MOCK_CASES_DIR"

run_scenario() {
  local desc="$1"
  local cid="$2"
  local case_fn_body="$3"
  local expected_status="$4"
  local expected_exit="$5"
  local run_arg="${6:-$cid}"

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
  RUN_ID="$run_id" IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "$run_arg" > "$out_file" 2>&1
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

  echo "  OK: $desc (exit=$actual_exit, status=${expected_status:-none})"
}

# 1. valid PASS -> --- PASS, exit 0
run_scenario "valid PASS" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  write_result "I-CAS-01" "PASS"
' "PASS" 0

# 2. FAIL (one ok=false) -> --- FAIL, exit 1
run_scenario "FAIL one ok=false" "I-CAS-01" '
  record_assertion "assert1" "1" "2" "false"
  write_result "I-CAS-01" "FAIL"
' "FAIL" 1

# 3. a false command in the middle of a case -> ERROR, exit 2
run_scenario "false command mid-case" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  false
  write_result "I-CAS-01" "PASS"
' "ERROR" 2

# 4. no result written -> ERROR, exit 2
run_scenario "no result written" "I-CAS-01" '
  :
' "ERROR" 2

# 5. broken JSON -> ERROR, exit 2
run_scenario "JSON hong" "I-CAS-01" '
  mkdir -p "${WS}/it/${RUN_ID}/results"
  echo "{broken json" > "${WS}/it/${RUN_ID}/results/I-CAS-01.json"
' "ERROR" 2

# 6. wrong .id -> ERROR, exit 2
run_scenario "wrong .id" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  write_result "WRONG-ID" "PASS"
' "ERROR" 2

# 7. PASS but with ok=false -> ERROR, exit 2
run_scenario "PASS but with ok=false" "I-CAS-01" '
  record_assertion "assert1" "1" "2" "false"
  # Force status to PASS despite false assertion
  CURRENT_STATUS="PASS"
  write_result "I-CAS-01" "PASS"
' "ERROR" 2

# 8. NOT_RUN without a reason -> ERROR, exit 2
run_scenario "NOT_RUN without reason" "I-CAS-01" '
  write_result "I-CAS-01" "NOT_RUN" ""
' "ERROR" 2

# 9. unknown ID on the command line -> exit 2, runs no case
run_scenario "unknown ID on command line" "UNKNOWN-ID-99" '
  :
' "" 2 "UNKNOWN-ID-99"

# 10. OBSERVED for an ID other than O-01 -> ERROR, exit 2
run_scenario "OBSERVED for ID other than O-01" "I-CAS-01" '
  record_assertion "obs1" "obs" "obs" "true"
  write_result "I-CAS-01" "OBSERVED"
' "ERROR" 2

# 11. dependency not PASS -> dependent case NOT_RUN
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
RUN_ID="$run_id" IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "I-E2E-01" "I-E2E-02" > "$out_dep" 2>&1
dep_exit=$?
set -e
if ! grep -q -- "--- NOT_RUN I-E2E-02" "$out_dep"; then
  echo "FAIL [dependency not PASS]: expected '--- NOT_RUN I-E2E-02' in output" >&2
  cat "$out_dep" >&2
  exit 1
fi
echo "  OK: dependency not PASS (status=NOT_RUN)"

echo "=== All selftest scenarios passed successfully! ==="
exit 0
