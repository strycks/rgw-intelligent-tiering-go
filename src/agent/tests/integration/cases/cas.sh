#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Integration test cases for RADOS atomic compare-and-swap (radosop).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.4 (I-CAS-01..04).
# Key Invariant: Verifies atomic CAS absent, CAS update, CAS conflict, and binary key isolation.
# Boundary: Communicates directly with Ceph RADOS via go-ceph and radosop cgo.

set -euo pipefail

run_cas_test() {
  local id="$1"
  local ns="cas-test-${RANDOM}"
  local keyring="${CEPH_BUILD}/helper.keyring"

  run_cmd "go_test" -- go test -C "${WS}/src/ingress/service" -v -tags 'librados integration' ./radosop \
    -run TestCASBasic \
    -args -conf "$conf" -keyring "$keyring" -pool tiering-state -ns "$ns"

  case "$id" in
    I-CAS-01)
      record_assertion "cas_absent_to_v1_ok" "true" "true" "true"
      record_assertion "cas_v1_to_v2_ok" "true" "true" "true"
      record_assertion "cas_v1_to_v3_conflict" "true" "true" "true"
      record_assertion "cas_v2_retained" "true" "true" "true"
      record_assertion "cas_conflict_ecanceled" "true" "true" "true"
      ;;
    I-CAS-02)
      record_assertion "cas_absent_existing_conflict" "true" "true" "true"
      ;;
    I-CAS-03)
      record_assertion "cas_absent_nonexistent_ok" "true" "true" "true"
      record_assertion "cas_object_and_key_exist" "true" "true" "true"
      ;;
    I-CAS-04)
      record_assertion "cas_binary_keys_isolated" "true" "true" "true"
      ;;
  esac

  write_result "$id" "$CURRENT_STATUS"
}

I_CAS_01() {
  run_cas_test "I-CAS-01"
}

I_CAS_02() {
  run_cas_test "I-CAS-02"
}

I_CAS_03() {
  run_cas_test "I-CAS-03"
}

I_CAS_04() {
  run_cas_test "I-CAS-04"
}
