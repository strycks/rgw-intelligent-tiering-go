#!/usr/bin/env bash
# extra_cases.sh — Protocol robustness and edge-case tests X01–X06 per FIX_v4 §7.9.
#
# Responsibility: Verifies wire header validation, payload limits, config parsing,
# socket safety, and pretransition race conditions.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

case_X01() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-x01"
  echo "content-x01" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local sock="$(case_run_dir)/transition.sock"

  # Send 12-byte header with invalid magic "BADM"
  local py_client="$CURRENT_CASE_DIR/bad_magic.py"
  cat <<'EOF' > "$py_client"
import socket, sys

sock_path = sys.argv[1]
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sock_path)
# 12-byte header: magic(4) + ver(1) + msg_type(1) + reserved(2) + payload_len(4)
bad_header = b"BADM\x01\x01\x00\x00\x00\x00\x00\x00"
s.sendall(bad_header)

resp = b""
while True:
    chunk = s.recv(1024)
    if not chunk:
        break
    resp += chunk
s.close()

# Parse response header: magic(4) + ver(1) + msg_type(1) + reserved(2) + payload_len(4)
# followed by response payload: outcome(1 byte at offset 12)
if len(resp) >= 13:
    outcome_val = resp[12]
    # Outcome::InvalidRequest = 10
    print(f"outcome={outcome_val} len={len(resp)}")
else:
    print(f"invalid len={len(resp)}")
EOF

  local py_out
  py_out="$(python3 "$py_client" "$sock")"
  echo "X01 bad magic response: $py_out" >> "$CURRENT_CASE_DIR/assertions.txt"

  if echo "$py_out" | grep -q "outcome=10"; then
    record_assertion "PASS" "bad_magic_invalid_request" "outcome_10" "outcome_10" "$py_client"
  else
    record_assertion "FAIL" "bad_magic_invalid_request" "$py_out" "outcome_10" "$py_client"
  fi

  # Daemon still serves valid DISCOVER
  cli_discover "$b" "$bid" "$k" "" "main"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="DISCOVERED"

  daemon_stop
}

case_X02() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-x02"
  echo "content-x02" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local sock="$(case_run_dir)/transition.sock"

  # Send valid header with payload_len > 8192 (e.g. 65536), send 1 KiB, then wait
  local py_client="$CURRENT_CASE_DIR/oversize_payload.py"
  cat <<'EOF' > "$py_client"
import socket, sys, time

sock_path = sys.argv[1]
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sock_path)

# Magic: RGWT(4) + ver(1) + op(1) + res(2) + payload_len(4: 65536)
hdr = b"RGWT\x01\x01\x00\x00\x00\x01\x00\x00"
s.sendall(hdr)

# Send 1 KiB of garbage
s.sendall(b"A" * 1024)

# Daemon should reject immediately without reading remaining 64 KiB
resp = b""
s.settimeout(3.0)
try:
    while True:
        chunk = s.recv(1024)
        if not chunk:
            break
        resp += chunk
except Exception:
    pass
s.close()

if len(resp) >= 13:
    print(f"outcome={resp[12]} len={len(resp)}")
else:
    print(f"invalid len={len(resp)}")
EOF

  local py_out
  py_out="$(python3 "$py_client" "$sock")"
  echo "X02 oversize payload response: $py_out" >> "$CURRENT_CASE_DIR/assertions.txt"

  if echo "$py_out" | grep -q "outcome=10"; then
    record_assertion "PASS" "oversize_invalid_request" "outcome_10" "outcome_10" "$py_client"
  else
    record_assertion "FAIL" "oversize_invalid_request" "$py_out" "outcome_10" "$py_client"
  fi

  # Daemon still serves valid DISCOVER
  cli_discover "$b" "$bid" "$k" "" "main"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="DISCOVERED"

  daemon_stop
}

case_X03() {
  # Configuration validation checks — does not require Ceph or daemon startup
  local bin="$DAEMON_BIN"

  # 1. Missing config file -> exit 2
  local rc1=0
  local err1="$CURRENT_CASE_DIR/x03_missing.err"
  "$bin" --config "$CURRENT_CASE_DIR/nonexistent.json" >/dev/null 2> "$err1" || rc1=$?
  assert_eq "missing_config_exit" "$rc1" "2"

  # 2. Invalid JSON -> exit 2
  local bad_json="$CURRENT_CASE_DIR/bad.json"
  echo "NOT_JSON" > "$bad_json"
  local rc2=0
  local err2="$CURRENT_CASE_DIR/x03_badjson.err"
  "$bin" --config "$bad_json" >/dev/null 2> "$err2" || rc2=$?
  assert_eq "invalid_json_exit" "$rc2" "2"

  # 3. Unknown CLI flag -> exit 2
  local rc3=0
  local err3="$CURRENT_CASE_DIR/x03_flag.err"
  "$bin" --invalid-flag-xyz >/dev/null 2> "$err3" || rc3=$?
  assert_eq "unknown_flag_exit" "$rc3" "2"

  # 4. Out of range request_read_timeout_ms -> exit 2
  local cfg_range="$CURRENT_CASE_DIR/config_range.json"
  it_config "$cfg_range" "request_read_timeout_ms=100000000"
  local rc4=0
  local err4="$CURRENT_CASE_DIR/x03_range.err"
  "$bin" --config "$cfg_range" >/dev/null 2> "$err4" || rc4=$?
  assert_eq "timeout_range_exit" "$rc4" "2"
}

case_X04() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  local sock_f="$(case_run_dir)/transition.sock"

  # (a) Real Unix socket at socket_path -> daemon replaces with new socket (different inode)
  python3 -c "import socket; s = socket.socket(socket.AF_UNIX); s.bind('$sock_f'); s.close()"
  ln "$sock_f" "$sock_f.holder"
  local orig_sock_inode
  orig_sock_inode="$(stat -c '%i' "$sock_f")"

  daemon_start "$DAEMON_BIN" "$cfg"
  local new_sock_inode
  new_sock_inode="$(stat -c '%i' "$sock_f")"
  rm -f "$sock_f.holder"

  if [ "$orig_sock_inode" != "$new_sock_inode" ]; then
    record_assertion "PASS" "stale_socket_replaced" "inode_changed" "inode_changed" "$sock_f"
  else
    record_assertion "FAIL" "stale_socket_replaced" "same_inode" "inode_changed" "$sock_f"
  fi
  daemon_stop
  rm -f "$sock_f"

  # (b) Regular file at socket_path -> daemon refuses to start, file untouched
  echo "regular file content" > "$sock_f"
  local orig_file_inode
  orig_file_inode="$(stat -c '%i' "$sock_f")"
  local b_code=0
  "$DAEMON_BIN" --config "$cfg" >/dev/null 2>&1 || b_code=$?

  local cur_file_inode
  cur_file_inode="$(stat -c '%i' "$sock_f" 2>/dev/null || echo "0")"
  local cur_content
  cur_content="$(cat "$sock_f" 2>/dev/null || echo "")"

  if [ $b_code -ne 0 ] && [ "$orig_file_inode" = "$cur_file_inode" ] && [ "$cur_content" = "regular file content" ]; then
    record_assertion "PASS" "regular_file_rejected_untouched" "rejected" "rejected" "$sock_f"
  else
    record_assertion "FAIL" "regular_file_rejected_untouched" "rc=$b_code" "rejected" "$sock_f"
  fi
  rm -f "$sock_f"

  # (c) Symlink at socket_path -> daemon refuses to start, symlink untouched
  ln -s "/tmp" "$sock_f"
  local orig_link_target
  orig_link_target="$(readlink "$sock_f")"
  local c_code=0
  "$DAEMON_BIN" --config "$cfg" >/dev/null 2>&1 || c_code=$?

  local cur_link_target
  cur_link_target="$(readlink "$sock_f" 2>/dev/null || echo "")"
  if [ $c_code -ne 0 ] && [ "$orig_link_target" = "$cur_link_target" ]; then
    record_assertion "PASS" "symlink_rejected_untouched" "rejected" "rejected" "$sock_f"
  else
    record_assertion "FAIL" "symlink_rejected_untouched" "rc=$c_code" "rejected" "$sock_f"
  fi
  rm -f "$sock_f"
}

case_X05() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-x05"
  echo "content-x05" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1
  c1="$(md5_of "$b" "$k")"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "pretransition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "pretransition" 30
  s3 delete-object --bucket "$b" --key "$k" >/dev/null
  hook_release "pretransition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="NOT_FOUND"
  assert_decision "$(jq -r .job_id "$resp")" "row3"

  assert_s3_absent "$b" "$k" version=-
  daemon_stop
}

case_X06() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-x06"
  echo "content-x06-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  hook_arm "pretransition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "pretransition" 30
  echo "content-x06-g2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c2
  c2="$(md5_of "$b" "$k")"
  echo "c2 $c2" > "$CURRENT_CASE_DIR/md5.txt"
  hook_release "pretransition"

  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  local out
  out="$(jq -r .outcome "$resp")"

  # Mandatory assertion: outcome NOT in {COMPLETED, ALREADY_IN_TARGET, NOT_FOUND}
  if [ "$out" = "COMPLETED" ] || [ "$out" = "ALREADY_IN_TARGET" ] || [ "$out" = "NOT_FOUND" ]; then
    record_assertion "FAIL" "outcome_not_success_or_notfound" "$out" "NOT_in_COMPLETED_ALREADY_NOTFOUND" "$resp"
  else
    record_assertion "PASS" "outcome_not_success_or_notfound" "$out" "NOT_in_COMPLETED_ALREADY_NOTFOUND" "$resp"
  fi

  # S3 G2 STANDARD c2 intact
  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c2"

  # Retry expected G1 -> STALE pre_expected_mtime_mismatch
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="STALE"
  assert_decision "$(jq -r .job_id "$resp_ret")" "pre_expected_mtime_mismatch"

  daemon_stop
}
