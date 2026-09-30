#!/usr/bin/env bash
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
echo "  OK: title and spec options rendered correctly"

echo "=== All report_selftest tests passed successfully! ==="
exit 0
