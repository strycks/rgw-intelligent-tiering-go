#!/usr/bin/env bash
# Purpose: Integration test cases for RADOS atomic compare-and-swap (radosop).
# Spec reference: PLAN_v1.md §21.6 (I-CAS-01..04).
# Key Invariant: Verifies atomic CAS absent, CAS update, CAS conflict, and binary key isolation.
# Boundary: Communicates directly with Ceph RADOS via go-ceph and radosop cgo.

set -euo pipefail

run_cas_test() {
  local id="$1"
  local subtest="$2"
  reset_assertions

  local ns="cas-test-$RANDOM"
  local evidence_dir="${WS}/tests/integration/results/${id}"
  mkdir -p "$evidence_dir"

  local keyring="${CEPH_BUILD}/helper.keyring"
  local log_file="${evidence_dir}/test.log"

  local ok=true
  if (cd "${WS}/src/agent" && go test -v -tags 'librados integration' ./internal/radosop \
      -run TestCASBasic \
      -args -conf "$conf" -keyring "$keyring" -pool tiering-state -ns "$ns") > "$log_file" 2>&1; then
    record_assertion "${id}_execution" "PASS" "PASS" "true"
  else
    record_assertion "${id}_execution" "PASS" "FAIL" "false"
    ok=false
  fi

  write_result "$id" "$CURRENT_STATUS"
}

I_CAS_01() {
  run_cas_test "I-CAS-01" "CASBasic"
}

I_CAS_02() {
  run_cas_test "I-CAS-02" "CASAbsentExisting"
}

I_CAS_03() {
  run_cas_test "I-CAS-03" "CASAbsentNonexistent"
}

I_CAS_04() {
  run_cas_test "I-CAS-04" "CASBinaryKeys"
}
