#!/usr/bin/env bash
# spike_v2.sh — Spike D7 probe tests SP1–SP4 per FIX_v4 §7.6.
#
# Responsibility: Collects read-only head probe lines for non-current null versions
# under various OLH mutations, saving structured records to probe.jsonl.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/probe.jsonl.
# Ownership: Integration test suite component.
# What it does NOT do: Does not alter production transition behavior.

set -euo pipefail

extract_and_record_probe() {
  local step_name="$1"
  local err_file="$CURRENT_CASE_DIR/daemon.stderr"
  local probe_line=""
  if [ -f "$err_file" ]; then
    probe_line="$(grep 'null-raw-head-probe' "$err_file" | tail -n1 || true)"
  fi

  if [ -z "$probe_line" ]; then
    record_assertion "FAIL" "probe_$step_name" "missing" "captured" "$err_file"
    return 1
  fi

  python3 -c '
import sys, json
line = sys.argv[1]
step = sys.argv[2]
data = {"step": step}
for part in line.split():
    if "=" in part:
        k, v = part.split("=", 1)
        data[k] = v
print(json.dumps(data))
' "$probe_line" "$step_name" >> "$CURRENT_CASE_DIR/probe.jsonl"

  record_assertion "PASS" "probe_$step_name" "captured" "captured" "$CURRENT_CASE_DIR/probe.jsonl"
  return 0
}

case_SP1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp1"
  echo "content-sp1-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp1-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "main" || true
  extract_and_record_probe "sp1_initial"

  daemon_stop
}

case_SP2() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp2"
  echo "content-sp2-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  cli_discover "$b" "$bid" "$k" "" "main" || true
  extract_and_record_probe "sp2_deleted_dm"

  daemon_stop
}

case_SP3() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp3"
  echo "content-sp3-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_trans"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp3-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "main" || true
  extract_and_record_probe "sp3_cold_noncurrent"

  daemon_stop
}

case_SP4() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-sp4"
  echo "content-sp4-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp4-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Mutation 1: PUT v2
  echo "content-sp4-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v2
  v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  cli_discover "$b" "$bid" "$k" "" "disc_v2" || true
  extract_and_record_probe "sp4_put_v2"

  # Mutation 2: DELETE v2
  s3 delete-object --bucket "$b" --key "$k" --version-id "$v2" >/dev/null
  cli_discover "$b" "$bid" "$k" "" "disc_del_v2" || true
  extract_and_record_probe "sp4_del_v2"

  # Mutation 3: PUT v3
  echo "content-sp4-v3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  cli_discover "$b" "$bid" "$k" "" "disc_v3" || true
  extract_and_record_probe "sp4_put_v3"

  # Mutation 4: DELETE marker
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  cli_discover "$b" "$bid" "$k" "" "disc_dm" || true
  extract_and_record_probe "sp4_del_marker"

  daemon_stop
}
