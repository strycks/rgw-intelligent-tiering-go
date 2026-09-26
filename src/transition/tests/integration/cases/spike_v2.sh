#!/usr/bin/env bash
# spike_v2.sh — Spike D7 probe tests (SP1..SP4) per FIX_v2.md Section 5.8 and 9.5.
#
# Responsibility: Executes read-only head probe on non-current null versions via test-hooks daemon.
# Inputs/Outputs: Environment from lib.sh -> evidence under $IT_WS/evidence/SP*/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not alter daemon production path outcomes.

set -euo pipefail

extract_probe_line() {
  local err_file="$CURRENT_CASE_DIR/daemon.stderr"
  if [ -f "$err_file" ]; then
    grep "null-raw-head-probe" "$err_file" | tail -n1 || true
  fi
}

run_spike_v2_tests() {
  local cfg="$IT_WS/run/config_spike.json"
  it_config "$cfg"

  # SP1: unversioned PUT k (null) -> enable versioning -> PUT k (v1). DISCOVER k.
  case_begin "SP1"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp1"
  echo "content-sp1-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp1-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_sp1" || true

  local probe
  probe="$(extract_probe_line)"
  echo "Probe output: $probe" >> "$CURRENT_CASE_DIR/assertions.txt"
  echo "$probe" > "$CURRENT_CASE_DIR/probe.txt"

  if [ -n "$probe" ]; then
    echo "[PASS] SP1 probe line captured" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] SP1 probe line missing from daemon stderr" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  daemon_stop
  case_end

  # SP2: unversioned PUT k -> enable versioning -> DELETE k (delete marker with ID). DISCOVER k.
  case_begin "SP2"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp2"
  echo "content-sp2-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_sp2" || true

  local probe
  probe="$(extract_probe_line)"
  echo "Probe output: $probe" >> "$CURRENT_CASE_DIR/assertions.txt"
  echo "$probe" > "$CURRENT_CASE_DIR/probe.txt"

  if [ -n "$probe" ]; then
    echo "[PASS] SP2 probe line captured" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] SP2 probe line missing from daemon stderr" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  daemon_stop
  case_end

  # SP3: unversioned PUT k -> TRANSITION k -> COLD (null current) -> enable -> PUT v1. DISCOVER k.
  case_begin "SP3"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp3"
  echo "content-sp3-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_transition"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp3-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_sp3" || true

  local probe
  probe="$(extract_probe_line)"
  echo "Probe output: $probe" >> "$CURRENT_CASE_DIR/assertions.txt"
  echo "$probe" > "$CURRENT_CASE_DIR/probe.txt"

  if [ -n "$probe" ]; then
    echo "[PASS] SP3 probe line captured" >> "$CURRENT_CASE_DIR/assertions.txt"
    if [[ "$probe" =~ head_class=COLD ]]; then
      echo "[PASS] SP3 probe confirmed head_class=COLD" >> "$CURRENT_CASE_DIR/assertions.txt"
    else
      echo "[INFO] SP3 probe head_class was not COLD" >> "$CURRENT_CASE_DIR/assertions.txt"
    fi
  else
    echo "[FAIL] SP3 probe line missing from daemon stderr" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  daemon_stop
  case_end

  # SP4: SP1 followed by multiple OLH ops: PUT v2, DELETE v2, PUT v3, DELETE marker.
  case_begin "SP4"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "env" "RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp4"
  echo "content-sp4-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp4-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Step 1: PUT v2
  echo "content-sp4-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v2
  v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '.Versions[] | select(.IsLatest==true) | .VersionId')"

  # Step 2: DELETE v2
  s3 delete-object --bucket "$b" --key "$k" --version-id "$v2" >/dev/null

  # Step 3: PUT v3
  echo "content-sp4-v3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Step 4: DELETE marker
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "discover_sp4" || true

  local probe
  probe="$(extract_probe_line)"
  echo "Probe output: $probe" >> "$CURRENT_CASE_DIR/assertions.txt"
  echo "$probe" > "$CURRENT_CASE_DIR/probe.txt"

  if [ -n "$probe" ]; then
    echo "[PASS] SP4 probe line captured" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] SP4 probe line missing from daemon stderr" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  daemon_stop
  case_end
}
