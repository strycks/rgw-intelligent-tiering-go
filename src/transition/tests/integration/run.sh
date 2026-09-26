#!/usr/bin/env bash
# run.sh — Entry point for rgw-tier-transition integration test harness.
#
# Responsibility: Orchestrates execution of integration test cases and produces manifest evidence.
# Inputs/Outputs: CLI arguments -> test execution -> $IT_WS/evidence/manifest.json.
# Ownership: Main test harness runner.
# What it does NOT do: Does not spin up Ceph cluster (managed externally or via vstart script).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
source "$SCRIPT_DIR/cases/null_v2.sh"
source "$SCRIPT_DIR/cases/already_v2.sh"
source "$SCRIPT_DIR/cases/race_v1.sh"
source "$SCRIPT_DIR/cases/ops_v2.sh"
source "$SCRIPT_DIR/cases/spike_v2.sh"
source "$SCRIPT_DIR/cases/matrix.sh"

ALL_CASES=(
  N1 N1t N2 N3 N4 N5 N6 N7
  A1 A2 A3
  R0 R1 R2 R3 R4 R5 R6 R2x R3x
  L1 L2 L3 S1 T1
  SP1 SP2 SP3 SP4
  F01 F02 F03 F04 F05 F06 F07 F08 F09a F09b F10 F11 F12 F13 F14 F15 F16 F17 F18 F19 F20 F21
)

if [ "${1:-}" = "--list" ]; then
  echo "Available integration test cases (${#ALL_CASES[@]} total):"
  for c in "${ALL_CASES[@]}"; do
    echo "  $c"
  done
  exit 0
fi

check_env

SELECTED_CASES=("$@")
if [ ${#SELECTED_CASES[@]} -eq 0 ]; then
  SELECTED_CASES=("${ALL_CASES[@]}")
fi

echo "=========================================================="
echo " Starting rgw-tier-transition Integration Test Harness"
echo " Execution Workspace : $IT_WS"
echo " Test Cases Selected : ${#SELECTED_CASES[@]}"
echo "=========================================================="

mkdir -p "$IT_WS/evidence"

run_single_case() {
  local target="$1"
  case "$target" in
    N1|N1t|N2|N3|N4|N5|N6|N7)
      # Run specific null case
      run_null_v2_tests
      ;;
    A1|A2|A3)
      run_already_v2_tests
      ;;
    R0|R1|R2|R3|R4|R5|R6|R2x|R3x)
      run_race_v1_tests
      ;;
    L1|L2|L3|S1|T1)
      run_ops_v2_tests
      ;;
    SP1|SP2|SP3|SP4)
      run_spike_v2_tests
      ;;
    F*)
      run_matrix_tests
      ;;
    *)
      echo "Unknown test case: $target" >&2
      return 1
      ;;
  esac
}

# Run selected suites
# If all cases were selected, run suite by suite directly
if [ ${#SELECTED_CASES[@]} -eq ${#ALL_CASES[@]} ]; then
  echo "--- Running Null Identity Suite (null_v2.sh) ---"
  run_null_v2_tests
  echo "--- Running ALREADY_IN_TARGET Suite (already_v2.sh) ---"
  run_already_v2_tests
  echo "--- Running Race Suite (race_v1.sh) ---"
  run_race_v1_tests
  echo "--- Running Ops Suite (ops_v2.sh) ---"
  run_ops_v2_tests
  echo "--- Running Spike D7 Suite (spike_v2.sh) ---"
  run_spike_v2_tests
  echo "--- Running Functional Matrix Suite (matrix.sh) ---"
  run_matrix_tests
else
  # Run individual suites requested
  seen_null=false seen_already=false seen_race=false seen_ops=false seen_spike=false seen_matrix=false
  for c in "${SELECTED_CASES[@]}"; do
    case "$c" in
      N*)
        if [ "$seen_null" = false ]; then run_null_v2_tests; seen_null=true; fi
        ;;
      A*)
        if [ "$seen_already" = false ]; then run_already_v2_tests; seen_already=true; fi
        ;;
      R*)
        if [ "$seen_race" = false ]; then run_race_v1_tests; seen_race=true; fi
        ;;
      L*|S1|T1)
        if [ "$seen_ops" = false ]; then run_ops_v2_tests; seen_ops=true; fi
        ;;
      SP*)
        if [ "$seen_spike" = false ]; then run_spike_v2_tests; seen_spike=true; fi
        ;;
      F*)
        if [ "$seen_matrix" = false ]; then run_matrix_tests; seen_matrix=true; fi
        ;;
    esac
  done
fi

# Generate manifest.json
MANIFEST="$IT_WS/evidence/manifest.json"
echo "Generating test execution manifest: $MANIFEST..."

# Calculate binary hashes if present
DAEMON_SHA="$(sha256sum "$DAEMON_BIN" 2>/dev/null | cut -d' ' -f1 || echo "missing")"
TESTHOOKS_SHA="$(sha256sum "$DAEMON_TESTHOOKS_BIN" 2>/dev/null | cut -d' ' -f1 || echo "missing")"
CLI_SHA="$(sha256sum "$CLI_BIN" 2>/dev/null | cut -d' ' -f1 || echo "missing")"
RAMP_SHA="$(sha256sum "$RAMP_BIN" 2>/dev/null | cut -d' ' -f1 || echo "missing")"
CEPH_VER="$("$CEPH_BIN/ceph" --version 2>/dev/null || echo "unknown")"

# Build JSON case status array
RESULTS_JSON="["
first=true
for c in "${SELECTED_CASES[@]}"; do
  status_file="$IT_WS/evidence/$c/status"
  status="NOT_RUN"
  if [ -f "$status_file" ]; then
    status="$(cat "$status_file")"
  fi
  if [ "$first" = true ]; then
    first=false
  else
    RESULTS_JSON="$RESULTS_JSON,"
  fi
  RESULTS_JSON="$RESULTS_JSON{\"case\":\"$c\",\"status\":\"$status\"}"
done
RESULTS_JSON="$RESULTS_JSON]"

jq -n \
  --arg timestamp "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" \
  --arg source_rev "$IT_SOURCE_REV" \
  --arg daemon_sha "$DAEMON_SHA" \
  --arg testhooks_sha "$TESTHOOKS_SHA" \
  --arg cli_sha "$CLI_SHA" \
  --arg ramp_sha "$RAMP_SHA" \
  --arg ceph_version "$CEPH_VER" \
  --argjson results "$RESULTS_JSON" \
  '{
    timestamp_utc: $timestamp,
    source_revision: $source_rev,
    ceph_version: $ceph_version,
    binary_checksums: {
      rgw_tier_transitiond: $daemon_sha,
      rgw_tier_transitiond_testhooks: $testhooks_sha,
      rgw_tier_transition_cli: $cli_sha,
      rgw_tier_transition_ramp: $ramp_sha
    },
    results: $results
  }' > "$MANIFEST"

echo "=========================================================="
echo " Execution Summary:"
pass_cnt=0 fail_cnt=0 notrun_cnt=0 inconcl_cnt=0
for c in "${SELECTED_CASES[@]}"; do
  s="NOT_RUN"
  if [ -f "$IT_WS/evidence/$c/status" ]; then
    s="$(cat "$IT_WS/evidence/$c/status")"
  fi
  printf "  %-6s : %s\n" "$c" "$s"
  case "$s" in
    PASS) pass_cnt=$((pass_cnt + 1)) ;;
    FAIL) fail_cnt=$((fail_cnt + 1)) ;;
    INCONCLUSIVE) inconcl_cnt=$((inconcl_cnt + 1)) ;;
    *) notrun_cnt=$((notrun_cnt + 1)) ;;
  esac
done
echo "----------------------------------------------------------"
echo " PASS: $pass_cnt | FAIL: $fail_cnt | INCONCLUSIVE: $inconcl_cnt | NOT_RUN: $notrun_cnt"
echo " Manifest written to: $MANIFEST"
echo "=========================================================="
