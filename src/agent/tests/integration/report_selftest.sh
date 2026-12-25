#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Offline validation for report.py (FIX_v1 section 9.2).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 9.2.
# Key Invariant: Verifies that report.py correctly renders missing, failing, skipping, and invalid states without fabrication.
# Boundary: Runs report.py against mock workspaces and validates output with grep.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPORT_PY="${SCRIPT_DIR}/report.py"

TMP_WS=$(mktemp -d /tmp/agent-report-selftest.XXXXXX)
trap 'rm -rf "$TMP_WS"' EXIT

echo "=== Running report_selftest.sh ==="

# 1. Empty workspace test
echo "Testing empty workspace..."
out_empty="${TMP_WS}/out_empty.md"
python3 "$REPORT_PY" --ws "$TMP_WS" --run-id "empty-run" > "$out_empty"

# Checks must be "no"
if ! grep -q -- "- All unit tests PASS (normal and race): \*\*no\*\*" "$out_empty"; then
  echo "FAIL: expected 'All unit tests PASS: no' on empty workspace" >&2
  exit 1
fi
if ! grep -q -- "- All integration tests PASS or OBSERVED: \*\*no\*\*" "$out_empty"; then
  echo "FAIL: expected 'All integration tests PASS: no' on empty workspace" >&2
  exit 1
fi
if ! grep -q -- "- Ceph commit MATCH: \*\*no\*\*" "$out_empty"; then
  echo "FAIL: expected 'Ceph commit MATCH: no' on empty workspace" >&2
  exit 1
fi
# Empty workspace must show NOT_RUN for units and integration
if ! grep -q "NOT_RUN" "$out_empty"; then
  echo "FAIL: expected NOT_RUN in empty workspace report" >&2
  exit 1
fi
# Must not contain PASS for any test ID
if grep -qE '\| +PASS +\|' "$out_empty"; then
  echo "FAIL: empty workspace report contains unexpected PASS" >&2
  exit 1
fi
echo "  OK: empty workspace"

# 2. Manifest missing Ceph SHA -> "unknown"
echo "Testing manifest without Ceph SHA..."
mkdir -p "${TMP_WS}/evidence"
cat <<EOF > "${TMP_WS}/evidence/manifest.json"
{
  "host_git_head": "123456",
  "host_git_dirty": false,
  "go_version": "go1.22",
  "cmake_version": "3.28",
  "os_version": "Ubuntu 22.04"
}
EOF
out_no_ceph="${TMP_WS}/out_no_ceph.md"
python3 "$REPORT_PY" --ws "$TMP_WS" --run-id "no-ceph-run" > "$out_no_ceph"
if ! grep -q "unknown" "$out_no_ceph"; then
  echo "FAIL: expected 'unknown' for missing Ceph commit" >&2
  exit 1
fi
echo "  OK: missing Ceph SHA -> unknown"

# 3. Unit test FAIL and SKIP and duplicate name ERROR
echo "Testing unit fail, skip, and duplicate..."
mkdir -p "${TMP_WS}/evidence/unit"
cat <<EOF > "${TMP_WS}/evidence/unit/agent.json"
{"Time":"2026-09-27T00:00:00Z","Action":"fail","Package":"github.com/strycks/rgw-tiering-agent/internal/state","Test":"TestU_ST_01"}
{"Time":"2026-09-27T00:00:00Z","Action":"skip","Package":"github.com/strycks/rgw-tiering-agent/internal/state","Test":"TestU_ST_02"}
{"Time":"2026-09-27T00:00:00Z","Action":"pass","Package":"github.com/strycks/rgw-tiering-agent/internal/state","Test":"TestU_ST_03"}
{"Time":"2026-09-27T00:00:00Z","Action":"fail","Package":"github.com/strycks/rgw-tiering-agent/internal/state","Test":"TestU_ST_03"}
EOF
cp "${TMP_WS}/evidence/unit/agent.json" "${TMP_WS}/evidence/unit/agent-race.json"

out_unit="${TMP_WS}/out_unit.md"
python3 "$REPORT_PY" --ws "$TMP_WS" --run-id "unit-run" > "$out_unit"

if ! grep -q "FAIL" "$out_unit"; then
  echo "FAIL: expected FAIL status for failing unit test" >&2
  exit 1
fi
if ! grep -q "SKIP" "$out_unit"; then
  echo "FAIL: expected SKIP status for skipping unit test" >&2
  exit 1
fi
if ! grep -q "ERROR" "$out_unit"; then
  echo "FAIL: expected ERROR status for duplicate unit test events" >&2
  exit 1
fi
echo "  OK: unit fail, skip, and duplicate ERROR"

# 4. Integration result FAIL
echo "Testing integration result FAIL..."
mkdir -p "${TMP_WS}/it/int-fail-run/results"
cat <<EOF > "${TMP_WS}/it/int-fail-run/results/I-CAS-01.json"
{
  "id": "I-CAS-01",
  "status": "FAIL",
  "assertions": [
    {"name": "step1", "expected": "true", "actual": "false", "ok": false}
  ],
  "evidence": []
}
EOF
cat <<EOF > "${TMP_WS}/it/int-fail-run/results/I-GC-01.json"
{
  "id": "I-GC-01",
  "status": "FAIL",
  "assertions": [
    {"name": "gc_step1", "expected": "true", "actual": "false", "ok": false}
  ],
  "evidence": []
}
EOF
echo "1" > "${TMP_WS}/it/int-fail-run/runner_exit.txt"

out_int_fail="${TMP_WS}/out_int_fail.md"
python3 "$REPORT_PY" --ws "$TMP_WS" --run-id "int-fail-run" > "$out_int_fail"
if ! grep -q "| I-CAS-01 | FAIL |" "$out_int_fail"; then
  echo "FAIL: expected '| I-CAS-01 | FAIL |' in report" >&2
  exit 1
fi
if ! grep -q "| I-GC-01 | FAIL |" "$out_int_fail"; then
  echo "FAIL: expected '| I-GC-01 | FAIL |' in report" >&2
  exit 1
fi
echo "  OK: integration FAIL reflected in report"

# 5. Transition module unit test
echo "Testing transition module unit test events..."
cat <<EOF > "${TMP_WS}/evidence/unit/transition-client.json"
{"Time":"2026-09-27T00:00:00Z","Action":"fail","Package":"github.com/strycks/rgw-tiering-transition/protocol","Test":"TestU_TPB_01"}
EOF
cp "${TMP_WS}/evidence/unit/transition-client.json" "${TMP_WS}/evidence/unit/transition-client-race.json"

out_trans="${TMP_WS}/out_trans.md"
python3 "$REPORT_PY" --ws "$TMP_WS" --run-id "trans-run" > "$out_trans"
if ! grep -q "| U-TPB-01 | \`protocol\` | \`TestU_TPB_01\` | FAIL | FAIL |" "$out_trans"; then
  echo "FAIL: expected transition unit test U-TPB-01 FAIL status in report" >&2
  cat "$out_trans" >&2
  exit 1
fi
echo "  OK: transition module unit events covered"

# 6. Title and spec options
echo "Testing title and spec options..."
out_custom="${TMP_WS}/out_custom.md"
python3 "$REPORT_PY" --ws "$TMP_WS" --run-id "custom-run" --title "Custom Validation Title" --spec "/path/to/spec.md" > "$out_custom"
if ! grep -q "# Custom Validation Title (\`custom-run\`)" "$out_custom"; then
  echo "FAIL: expected custom title in report header" >&2
  exit 1
fi
if ! grep -q -- "- \*\*Spec:\*\* \`/path/to/spec.md\`" "$out_custom"; then
  echo "FAIL: expected spec path in report environment" >&2
  exit 1
fi
# 7a. U-LUA-PUT-01 normal pass, no race file -> NOT_RUN in race, race check no, all pass no
echo "Testing U-LUA-PUT-01 without race file..."
ws_7a="${TMP_WS}/ws_7a"
mkdir -p "${ws_7a}/evidence/unit"
cat <<EOF > "${ws_7a}/evidence/unit/sender-capture.json"
{"Time":"2026-09-27T00:00:00Z","Action":"pass","Package":"github.com/strycks/rgw-tiering-ingress/protocol","Test":"TestU_LUA_PUT_01"}
EOF
out_7a="${ws_7a}/out_7a.md"
python3 "$REPORT_PY" --ws "$ws_7a" --run-id "run7a" > "$out_7a"
if ! grep -q "NOT_RUN (missing sender-capture-race.json)" "$out_7a"; then
  echo "FAIL 7a: expected NOT_RUN (missing sender-capture-race.json)" >&2
  exit 1
fi
if ! grep -q -- "- Every unit ID has a race result: \*\*no\*\*" "$out_7a"; then
  echo "FAIL 7a: expected 'Every unit ID has a race result: no'" >&2
  exit 1
fi
if ! grep -q -- "- All unit tests PASS (normal and race): \*\*no\*\*" "$out_7a"; then
  echo "FAIL 7a: expected 'All unit tests PASS (normal and race): no'" >&2
  exit 1
fi
echo "  OK: 7a missing race file handled correctly"

# 7b. Race fail -> All unit tests PASS no
echo "Testing unit race fail..."
cp "${ws_7a}/evidence/unit/sender-capture.json" "${ws_7a}/evidence/unit/sender-capture-race.json"
sed -i 's/"Action":"pass"/"Action":"fail"/' "${ws_7a}/evidence/unit/sender-capture-race.json"
out_7b="${ws_7a}/out_7b.md"
python3 "$REPORT_PY" --ws "$ws_7a" --run-id "run7b" > "$out_7b"
if ! grep -q "| U-LUA-PUT-01 | \`protocol\` | \`TestU_LUA_PUT_01\` | PASS | FAIL |" "$out_7b"; then
  echo "FAIL 7b: expected U-LUA-PUT-01 to have PASS for normal and FAIL for race" >&2
  exit 1
fi
if ! grep -q -- "- All unit tests PASS (normal and race): \*\*no\*\*" "$out_7b"; then
  echo "FAIL 7b: expected 'All unit tests PASS: no' on race fail" >&2
  exit 1
fi
echo "  OK: 7b unit race fail handled correctly"

# 7c. Same test name in ingress/protocol and transition/protocol
echo "Testing same test name across ingress and transition modules..."
ws_7c="${TMP_WS}/ws_7c"
mkdir -p "${ws_7c}/src/agent/tests" "${ws_7c}/evidence/unit"
cat <<EOF > "${ws_7c}/src/agent/tests/unit_registry.tsv"
U-TEST-ING	ingress	protocol	TestSameName	Ingress test
U-TEST-TRANS	transition	protocol	TestSameName	Transition test
EOF
cat <<EOF > "${ws_7c}/evidence/unit/ingress.json"
{"Time":"2026-09-27T00:00:00Z","Action":"pass","Package":"github.com/strycks/rgw-tiering-ingress/protocol","Test":"TestSameName"}
EOF
cp "${ws_7c}/evidence/unit/ingress.json" "${ws_7c}/evidence/unit/ingress-race.json"
cat <<EOF > "${ws_7c}/evidence/unit/transition-client.json"
{"Time":"2026-09-27T00:00:00Z","Action":"pass","Package":"github.com/strycks/rgw-tiering-transition/protocol","Test":"TestSameName"}
EOF
cp "${ws_7c}/evidence/unit/transition-client.json" "${ws_7c}/evidence/unit/transition-client-race.json"
out_7c="${ws_7c}/out_7c.md"
python3 "$REPORT_PY" --ws "$ws_7c" --run-id "run7c" > "$out_7c"
if ! grep -q "| U-TEST-ING | \`protocol\` | \`TestSameName\` | PASS | PASS |" "$out_7c" || \
   ! grep -q "| U-TEST-TRANS | \`protocol\` | \`TestSameName\` | PASS | PASS |" "$out_7c"; then
  echo "FAIL 7c: expected both U-TEST-ING and U-TEST-TRANS to resolve PASS" >&2
  cat "$out_7c" >&2
  exit 1
fi
echo "  OK: 7c module package disambiguation verified"

# 7d. Case with 6 assertions and 9 evidence files
echo "Testing case with 6 assertions and 9 evidence files..."
ws_7d="${TMP_WS}/ws_7d"
mkdir -p "${ws_7d}/it/run7d/results"
cat <<EOF > "${ws_7d}/it/run7d/results/I-CAS-01.json"
{
  "id": "I-CAS-01",
  "status": "PASS",
  "assertions": [
    {"name": "assert_1", "expected": "e1", "actual": "e1", "ok": true},
    {"name": "assert_2", "expected": "e2", "actual": "e2", "ok": true},
    {"name": "assert_3", "expected": "e3", "actual": "e3", "ok": true},
    {"name": "assert_4", "expected": "e4", "actual": "e4", "ok": true},
    {"name": "assert_5", "expected": "e5", "actual": "e5", "ok": true},
    {"name": "assert_6", "expected": "e6", "actual": "e6", "ok": true}
  ],
  "evidence": [
    "results/I-CAS-01/01-ev1.txt",
    "results/I-CAS-01/02-ev2.txt",
    "results/I-CAS-01/03-ev3.txt",
    "results/I-CAS-01/04-ev4.txt",
    "results/I-CAS-01/05-ev5.txt",
    "results/I-CAS-01/06-ev6.txt",
    "results/I-CAS-01/07-ev7.txt",
    "results/I-CAS-01/08-ev8.txt",
    "results/I-CAS-01/09-ev9.txt"
  ]
}
EOF
out_7d="${ws_7d}/out_7d.md"
python3 "$REPORT_PY" --ws "$ws_7d" --run-id "run7d" > "$out_7d"
for i in {1..6}; do
  if ! grep -q "| assert_${i} | e${i} | e${i} | true |" "$out_7d"; then
    echo "FAIL 7d: missing assertion assert_${i} in report output" >&2
    exit 1
  fi
done
for i in {1..9}; do
  if ! grep -q -- "- \`results/I-CAS-01/0${i}-ev${i}.txt\`" "$out_7d"; then
    echo "FAIL 7d: missing evidence file 0${i}-ev${i}.txt in report output" >&2
    exit 1
  fi
done
echo "  OK: 7d full assertions and evidence rendered"

# 7e. Unknown module in registry -> ERROR (unknown module)
echo "Testing unknown module in registry..."
ws_7e="${TMP_WS}/ws_7e"
mkdir -p "${ws_7e}/src/agent/tests" "${ws_7e}/evidence/unit"
cat <<EOF > "${ws_7e}/src/agent/tests/unit_registry.tsv"
U-TEST-UNK	unknown_module	pkg	TestFunc	Desc
EOF
touch "${ws_7e}/evidence/unit/agent.json" "${ws_7e}/evidence/unit/agent-race.json"
out_7e="${ws_7e}/out_7e.md"
python3 "$REPORT_PY" --ws "$ws_7e" --run-id "run7e" > "$out_7e"
if ! grep -q "ERROR (unknown module)" "$out_7e"; then
  echo "FAIL 7e: expected ERROR (unknown module) in report" >&2
  cat "$out_7e" >&2
  exit 1
fi
echo "  OK: 7e unknown module detected"

echo "=== All report_selftest tests passed successfully! ==="
exit 0
