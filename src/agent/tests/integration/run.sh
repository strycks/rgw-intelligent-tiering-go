#!/usr/bin/env bash
# Purpose: Test runner and dispatcher for rgw-tiering-agent integration tests.
# Spec reference: PLAN_v1.md §21.5, §21.6.
# Key Invariant: Static dispatch table; executes cases in deterministic order; returns 0 on PASS, 1 on FAIL, 2 on harness error.
# Boundary: Test harness orchestration; dispatches to cases/*.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${WS:?WS environment variable must be set}"

# Source lib and test case modules
source "${SCRIPT_DIR}/lib.sh"
for c in "${SCRIPT_DIR}"/cases/*.sh; do
  if [[ -f "$c" ]]; then
    source "$c"
  fi
done

DEFAULT_CASES=(
  "I-CAS-01"
  "I-CAS-02"
  "I-CAS-03"
  "I-CAS-04"
  "I-ING-01"
  "I-ING-02"
  "I-ING-03"
  "I-ING-04"
  "O-01"
  "I-MODE-01"
  "I-E2E-01"
  "I-E2E-02"
  "I-E2E-03"
  "I-E2E-04"
  "I-E2E-05"
  "I-WK-03"
  "I-WK-04"
  "I-WK-05"
  "I-WK-07"
  "I-WK-08"
  "I-SCH-01"
  "I-SCH-02"
  "I-SCH-03"
  "I-SCH-04"
  "I-REC-01"
  "I-MODE-02"
)

# Static dispatch map
dispatch() {
  local id="$1"
  case "$id" in
    I-CAS-01) I_CAS_01 ;;
    I-CAS-02) I_CAS_02 ;;
    I-CAS-03) I_CAS_03 ;;
    I-CAS-04) I_CAS_04 ;;
    I-ING-01) I_ING_01 ;;
    I-ING-02) I_ING_02 ;;
    I-ING-03) I_ING_03 ;;
    I-ING-04) I_ING_04 ;;
    O-01)      O_01 ;;
    I-MODE-01) I_MODE_01 ;;
    I-E2E-01)  I_E2E_01 ;;
    I-E2E-02)  I_E2E_02 ;;
    I-E2E-03)  I_E2E_03 ;;
    I-E2E-04)  I_E2E_04 ;;
    I-E2E-05)  I_E2E_05 ;;
    I-WK-03)   I_WK_03 ;;
    I-WK-04)   I_WK_04 ;;
    I-WK-05)   I_WK_05 ;;
    I-WK-07)   I_WK_07 ;;
    I-WK-08)   I_WK_08 ;;
    I-SCH-01)  I_SCH_01 ;;
    I-SCH-02)  I_SCH_02 ;;
    I-SCH-03)  I_SCH_03 ;;
    I-SCH-04)  I_SCH_04 ;;
    I-REC-01)  I_REC_01 ;;
    I-MODE-02) I_MODE_02 ;;
    *)
      echo "Unknown test case ID: $id" >&2
      return 2
      ;;
  esac
}

declare -a TARGET_CASES=()
if [[ $# -gt 0 ]]; then
  TARGET_CASES=("$@")
else
  TARGET_CASES=("${DEFAULT_CASES[@]}")
fi

mkdir -p "${WS}/tests/integration/results"

any_failed=false

for cid in "${TARGET_CASES[@]}"; do
  printf '=== RUN %s\n' "$cid"
  set +e
  dispatch "$cid"
  res=$?
  set -e

  if [[ $res -eq 2 ]]; then
    exit 2
  elif [[ $res -ne 0 ]]; then
    any_failed=true
    printf -- '--- FAIL %s (exit code %d)\n' "$cid" "$res"
  else
    # Check status in result file
    res_file="${WS}/tests/integration/results/${cid}.json"
    status="UNKNOWN"
    if [[ -f "$res_file" ]]; then
      status=$(jq -r .status "$res_file" 2>/dev/null || echo "UNKNOWN")
    fi

    if [[ "$status" == "FAIL" ]]; then
      any_failed=true
      printf -- '--- FAIL %s\n' "$cid"
    elif [[ "$status" == "OBSERVED" ]]; then
      printf -- '--- OBSERVED %s\n' "$cid"
    else
      printf -- '--- PASS %s\n' "$cid"
    fi
  fi
done

if [[ "$any_failed" == "true" ]]; then
  exit 1
fi
exit 0
