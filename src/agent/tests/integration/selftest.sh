#!/usr/bin/env bash
# Purpose: Offline harness validation for rgw-tiering-agent integration test runner (no Ceph required).
# Spec reference: PLAN_v1.md §21.5.
# Key Invariant: Verifies test runner dispatching, JSON result generation, and exit codes.
# Boundary: Pure offline shell test; runs without Ceph, RADOS, or daemon dependencies.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_WS=$(mktemp -d /tmp/agent-selftest.XXXXXX)
trap 'rm -rf "$TMP_WS"' EXIT

export WS="$TMP_WS"
export CEPH_BUILD="/mock/ceph-build"
export RGW_ENDPOINT="http://127.0.0.1:8000"

source "${SCRIPT_DIR}/lib.sh"

echo "Running selftest..."

# Test 1: Record assertions and write result
reset_assertions
record_assertion "test_true" "foo" "foo" "true"
record_assertion "test_float" "2.0" "2.0" "true"
write_result "SELFTEST-01" "PASS"

res_file="${WS}/tests/integration/results/SELFTEST-01.json"
if [[ ! -f "$res_file" ]]; then
  echo "FAIL: result file not created" >&2
  exit 1
fi

status=$(jq -r .status "$res_file")
if [[ "$status" != "PASS" ]]; then
  echo "FAIL: expected PASS status, got $status" >&2
  exit 1
fi

# Test 2: Failed assertion records FAIL
reset_assertions
record_assertion "test_fail" "expected" "actual" "false"
write_result "SELFTEST-02"

status2=$(jq -r .status "${WS}/tests/integration/results/SELFTEST-02.json")
if [[ "$status2" != "FAIL" ]]; then
  echo "FAIL: expected FAIL status, got $status2" >&2
  exit 1
fi

# Test 3: Key hex encoding
hex_out=$(key_hex "myobject" "v123")
expected_hex=$(python3 -c 'print((b"myobject\xffv123").hex())')
if [[ "$hex_out" != "$expected_hex" ]]; then
  echo "FAIL: key_hex mismatch: got $hex_out, expected $expected_hex" >&2
  exit 1
fi

echo "selftest passed!"
exit 0
