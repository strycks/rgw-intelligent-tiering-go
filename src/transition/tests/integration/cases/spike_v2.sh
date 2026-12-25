#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# spike_v2.sh — Spike D7 probe tests SP1–SP4 per FIX_v4 §7.6.
#
# Responsibility: Collects read-only head probe lines for non-current null versions
# under various OLH mutations, saving structured records to probe.jsonl.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/probe.jsonl.
# Ownership: Integration test suite component.
# What it does NOT do: Does not alter production transition behavior.

set -euo pipefail

get_stderr_line_count() {
  local err_file="$CURRENT_CASE_DIR/daemon.stderr"
  if [ -f "$err_file" ]; then
    wc -l < "$err_file"
  else
    echo 0
  fi
}

extract_and_record_probe() {
  local step_name="$1"
  local start_offset="${2:-0}"
  local err_file="$CURRENT_CASE_DIR/daemon.stderr"

  if [ ! -f "$err_file" ]; then
    record_assertion "FAIL" "probe_$step_name" "probe_missing" "captured" "$err_file"
    return 1
  fi

  local current_lines
  current_lines="$(wc -l < "$err_file")"
  if [ "$current_lines" -le "$start_offset" ]; then
    record_assertion "FAIL" "probe_$step_name" "probe_missing" "lines_increased" "$err_file"
    return 1
  fi

  # Extract lines strictly after start_offset, search for null-raw-head-probe without tail -n1
  local new_probe_lines=()
  while IFS= read -r line; do
    if [[ "$line" == *"null-raw-head-probe"* ]]; then
      new_probe_lines+=("$line")
    fi
  done < <(sed -n "$((start_offset + 1)),\$p" "$err_file")

  if [ "${#new_probe_lines[@]}" -eq 0 ]; then
    record_assertion "FAIL" "probe_$step_name" "probe_missing" "new_probe_line" "$err_file"
    return 1
  fi

  local probe_line="${new_probe_lines[-1]}"

  local py_res=0
  python3 -c '
import sys, json

line = sys.argv[1]
step = sys.argv[2]
data = {"step": step}

for part in line.split():
    if "=" in part:
        k, v = part.split("=", 1)
        data[k] = v

# Validate required fields and types per FIX_v5 §7.6:
# r, exists, is_olh, head_mtime_ns, index_mtime_ns, head_size, index_size, head_class, index_class
required_int_fields = ["r", "exists", "is_olh", "head_mtime_ns", "index_mtime_ns", "head_size", "index_size"]
required_str_fields = ["head_class", "index_class"]

for f in required_int_fields:
    if f not in data:
        sys.stderr.write(f"Missing field {f}\n")
        sys.exit(2)
    try:
        int(data[f])
    except ValueError:
        sys.stderr.write(f"Invalid integer field {f}={data[f]}\n")
        sys.exit(3)

for f in required_str_fields:
    if f not in data:
        sys.stderr.write(f"Missing field {f}\n")
        sys.exit(2)

print(json.dumps(data))
' "$probe_line" "$step_name" >> "$CURRENT_CASE_DIR/probe.jsonl" || py_res=$?

  if [ $py_res -ne 0 ]; then
    record_assertion "FAIL" "probe_$step_name" "probe_missing" "valid_fields" "$CURRENT_CASE_DIR/probe.jsonl"
    return 1
  fi

  record_assertion "PASS" "probe_$step_name" "captured" "captured" "$CURRENT_CASE_DIR/probe.jsonl"
  return 0
}

case_SP1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-sp1"
  echo "content-sp1-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp1-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local off
  off="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "main" || true
  extract_and_record_probe "sp1_initial" "$off"

  daemon_stop
}

case_SP2() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-sp2"
  echo "content-sp2-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  s3 delete-object --bucket "$b" --key "$k" >/dev/null

  local off
  off="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "main" || true
  extract_and_record_probe "sp2_deleted_dm" "$off"

  daemon_stop
}

case_SP3() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-sp3"
  echo "content-sp3-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init_trans"

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp3-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local off
  off="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "main" || true
  extract_and_record_probe "sp3_cold_noncurrent" "$off"

  daemon_stop
}

case_SP4() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  export RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-sp4"
  echo "content-sp4-null" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  s3 put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled >/dev/null
  echo "content-sp4-v1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Mutation 1: PUT v2
  echo "content-sp4-v2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local v2
  v2="$(s3 list-object-versions --bucket "$b" --prefix "$k" | jq -r '((.Versions // [])[] | select(.IsLatest == true)) | .VersionId')"
  local off1
  off1="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "disc_v2" || true
  extract_and_record_probe "sp4_put_v2" "$off1"

  # Mutation 2: DELETE v2
  s3 delete-object --bucket "$b" --key "$k" --version-id "$v2" >/dev/null
  local off2
  off2="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "disc_del_v2" || true
  extract_and_record_probe "sp4_del_v2" "$off2"

  # Mutation 3: PUT v3
  echo "content-sp4-v3" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local off3
  off3="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "disc_v3" || true
  extract_and_record_probe "sp4_put_v3" "$off3"

  # Mutation 4: DELETE marker
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  local off4
  off4="$(get_stderr_line_count)"
  cli_discover "$b" "$bid" "$k" "" "disc_dm" || true
  extract_and_record_probe "sp4_del_marker" "$off4"

  daemon_stop
}
