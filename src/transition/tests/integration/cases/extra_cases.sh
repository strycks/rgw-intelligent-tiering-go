#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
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

  bucket_new none b bid
  local k="obj-x01"
  echo "content-x01" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local sock="$(case_run_dir)/transition.sock"

  # Send 12-byte header with invalid magic "BADM"
  local py_client="$CURRENT_CASE_DIR/bad_magic.py"
  cat <<'EOF' > "$py_client"
import socket, sys, json, os
sys.path.insert(0, sys.argv[3])
from wire_decode import decode_response

sock_path = sys.argv[1]
evidence_dir = sys.argv[2]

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

with open(os.path.join(evidence_dir, "x01_response.hex"), "w") as f:
    f.write(resp.hex())

decoded = decode_response(resp)
with open(os.path.join(evidence_dir, "x01_decoded.json"), "w") as f:
    json.dump(decoded, f, indent=2)

print(json.dumps(decoded))
EOF

  local py_rc=0
  local py_out
  py_out="$(python3 "$py_client" "$sock" "$CURRENT_CASE_DIR" "$SCRIPT_DIR")" || py_rc=$?
  if [ $py_rc -ne 0 ]; then
    case_error "x01_wire_decode_failed"
    return 1
  fi
  echo "X01 bad magic response: $py_out" >> "$CURRENT_CASE_DIR/assertions.txt"

  local outcome_val job_id_val flags_val
  outcome_val="$(jq -r .outcome "$CURRENT_CASE_DIR/x01_decoded.json")"
  job_id_val="$(jq -r .job_id "$CURRENT_CASE_DIR/x01_decoded.json")"
  flags_val="$(jq -r .snapshot_flags "$CURRENT_CASE_DIR/x01_decoded.json")"
  assert_eq "x01_outcome_invalid_request" "$outcome_val" "10" "$CURRENT_CASE_DIR/x01_decoded.json"
  assert_eq "x01_job_id_empty" "$job_id_val" "" "$CURRENT_CASE_DIR/x01_decoded.json"
  assert_eq "x01_snapshot_flags_zero" "$flags_val" "0" "$CURRENT_CASE_DIR/x01_decoded.json"

  # Daemon still serves valid DISCOVER
  cli_discover "$b" "$bid" "$k" "" "main"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="DISCOVERED"

  daemon_stop

  # Assert delta requests_invalid == 1 per FIX_v5 §7.5
  local inv_out
  inv_out="$(cat "$CURRENT_CASE_DIR/daemon/$CURRENT_DAEMON_INV_ID/stdout" 2>/dev/null || cat "$CURRENT_CASE_DIR/daemon/01-main/stdout" 2>/dev/null || true)"
  local last_m
  last_m="$(grep '"event":"metrics"' <<< "$inv_out" | tail -n1 || true)"
  local req_inv=0
  if [ -n "$last_m" ]; then
    req_inv="$(echo "$last_m" | jq -r '.requests_invalid // 0' 2>/dev/null || echo 0)"
  fi
  assert_eq "x01_delta_requests_invalid" "$req_inv" "1" "metrics"
}

case_X02() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-x02"
  echo "content-x02" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local sock="$(case_run_dir)/transition.sock"

  # Send valid header with payload_len > 8192 (e.g. 65536), send 1 KiB, then wait
  local py_client="$CURRENT_CASE_DIR/oversize_payload.py"
  cat <<'EOF' > "$py_client"
import socket, sys, time, json, os
sys.path.insert(0, sys.argv[3])
from wire_decode import decode_response

sock_path = sys.argv[1]
evidence_dir = sys.argv[2]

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
t_resp = 0
try:
    while True:
        chunk = s.recv(1024)
        if not chunk:
            break
        if not resp:
            t_resp = time.monotonic()
        resp += chunk
except Exception:
    pass

t_client_close = time.monotonic()
s.close()

with open(os.path.join(evidence_dir, "x02_response.hex"), "w") as f:
    f.write(resp.hex())

decoded = decode_response(resp)
decoded["t_resp"] = t_resp
decoded["t_client_close"] = t_client_close

with open(os.path.join(evidence_dir, "x02_decoded.json"), "w") as f:
    json.dump(decoded, f, indent=2)

print(json.dumps(decoded))
EOF

  local py_rc=0
  local py_out
  py_out="$(python3 "$py_client" "$sock" "$CURRENT_CASE_DIR" "$SCRIPT_DIR")" || py_rc=$?
  if [ $py_rc -ne 0 ]; then
    case_error "x02_wire_decode_failed"
    return 1
  fi
  echo "X02 oversize payload response: $py_out" >> "$CURRENT_CASE_DIR/assertions.txt"

  local outcome_val job_id_val flags_val
  outcome_val="$(jq -r .outcome "$CURRENT_CASE_DIR/x02_decoded.json")"
  job_id_val="$(jq -r .job_id "$CURRENT_CASE_DIR/x02_decoded.json")"
  flags_val="$(jq -r .snapshot_flags "$CURRENT_CASE_DIR/x02_decoded.json")"
  assert_eq "x02_outcome_invalid_request" "$outcome_val" "10" "$CURRENT_CASE_DIR/x02_decoded.json"
  assert_eq "x02_job_id_empty" "$job_id_val" "" "$CURRENT_CASE_DIR/x02_decoded.json"
  assert_eq "x02_snapshot_flags_zero" "$flags_val" "0" "$CURRENT_CASE_DIR/x02_decoded.json"

  local t_resp
  t_resp="$(jq -r .t_resp "$CURRENT_CASE_DIR/x02_decoded.json")"
  local t_close
  t_close="$(jq -r .t_client_close "$CURRENT_CASE_DIR/x02_decoded.json")"
  local t_diff
  t_diff="$(awk -v r="$t_resp" -v c="$t_close" 'BEGIN { print (r > 0 && r < c) ? 1 : 0 }')"
  if [ "$t_diff" -eq 1 ]; then
    record_assertion "PASS" "x02_resp_before_client_close" "t_resp < t_close" "t_resp < t_close" "$CURRENT_CASE_DIR/x02_decoded.json"
  else
    record_assertion "FAIL" "x02_resp_before_client_close" "t_resp=$t_resp t_close=$t_close" "t_resp < t_close" "$CURRENT_CASE_DIR/x02_decoded.json"
  fi

  # Daemon still serves valid DISCOVER
  cli_discover "$b" "$bid" "$k" "" "main"
  assert_response "$CURRENT_CASE_DIR/responses/main.json" outcome="DISCOVERED"

  daemon_stop

  # Assert delta requests_invalid == 1 per FIX_v5 §7.5
  local inv_out
  inv_out="$(cat "$CURRENT_CASE_DIR/daemon/$CURRENT_DAEMON_INV_ID/stdout" 2>/dev/null || cat "$CURRENT_CASE_DIR/daemon/01-main/stdout" 2>/dev/null || true)"
  local last_m
  last_m="$(grep '"event":"metrics"' <<< "$inv_out" | tail -n1 || true)"
  local req_inv=0
  if [ -n "$last_m" ]; then
    req_inv="$(echo "$last_m" | jq -r '.requests_invalid // 0' 2>/dev/null || echo 0)"
  fi
  assert_eq "x02_delta_requests_invalid" "$req_inv" "1" "metrics"
}

case_X03() {
  local bin="$DAEMON_BIN"

  # 1. Missing config file -> exit 2 and stderr contains 'failed to open config file'
  local rc1=0
  local err1="$CURRENT_CASE_DIR/x03_missing.err"
  record_cmd "x03_missing" -- "$bin" --config "$CURRENT_CASE_DIR/nonexistent.json" || rc1=$?
  local f1; f1="$(ls -t "${CURRENT_CASE_DIR}/commands"/*-x03_missing.err 2>/dev/null | head -n1 || true)"; [ -f "$f1" ] && cp "$f1" "$err1" 2>/dev/null || true
  assert_cli_exit "$rc1" "2"
  if grep -q "failed to open config file" "$err1"; then
    record_assertion "PASS" "x03_missing_stderr_matched" "matched" "failed to open config file" "$err1"
  else
    record_assertion "FAIL" "x03_missing_stderr_matched" "missing" "failed to open config file" "$err1"
  fi
  if [ ! -e "$CURRENT_CASE_DIR/nonexistent.sock" ] && [ ! -e "$CURRENT_CASE_DIR/nonexistent.lock" ]; then
    record_assertion "PASS" "x03_missing_no_sock_lock" "none" "none" "$CURRENT_CASE_DIR"
  else
    record_assertion "FAIL" "x03_missing_no_sock_lock" "created" "none" "$CURRENT_CASE_DIR"
  fi

  # 2. Invalid JSON -> exit 2 and stderr contains "expected '{' at start of JSON object"
  local bad_json="$CURRENT_CASE_DIR/bad.json"
  echo "NOT_JSON" > "$bad_json"
  local rc2=0
  local err2="$CURRENT_CASE_DIR/x03_badjson.err"
  record_cmd "x03_badjson" -- "$bin" --config "$bad_json" || rc2=$?
  local f2; f2="$(ls -t "${CURRENT_CASE_DIR}/commands"/*-x03_badjson.err 2>/dev/null | head -n1 || true)"; [ -f "$f2" ] && cp "$f2" "$err2" 2>/dev/null || true
  assert_cli_exit "$rc2" "2"
  if grep -q "expected '{' at start of JSON object" "$err2"; then
    record_assertion "PASS" "x03_badjson_stderr_matched" "matched" "expected '{' at start of JSON object" "$err2"
  else
    record_assertion "FAIL" "x03_badjson_stderr_matched" "missing" "expected '{' at start of JSON object" "$err2"
  fi
  if [ ! -e "$CURRENT_CASE_DIR/bad.sock" ] && [ ! -e "$CURRENT_CASE_DIR/bad.lock" ]; then
    record_assertion "PASS" "x03_badjson_no_sock_lock" "none" "none" "$CURRENT_CASE_DIR"
  else
    record_assertion "FAIL" "x03_badjson_no_sock_lock" "created" "none" "$CURRENT_CASE_DIR"
  fi

  # 3. Unknown CLI flag -> exit 2 and stderr contains 'Usage: rgw-tier-transitiond'
  local rc3=0
  local err3="$CURRENT_CASE_DIR/x03_flag.err"
  record_cmd "x03_flag" -- "$bin" --invalid-flag-xyz || rc3=$?
  local f3; f3="$(ls -t "${CURRENT_CASE_DIR}/commands"/*-x03_flag.err 2>/dev/null | head -n1 || true)"; [ -f "$f3" ] && cp "$f3" "$err3" 2>/dev/null || true
  assert_cli_exit "$rc3" "2"
  if grep -q "Usage: rgw-tier-transitiond --config <absolute-path-to-config.json>" "$err3"; then
    record_assertion "PASS" "x03_flag_stderr_matched" "matched" "Usage: rgw-tier-transitiond" "$err3"
  else
    record_assertion "FAIL" "x03_flag_stderr_matched" "missing" "Usage: rgw-tier-transitiond" "$err3"
  fi
  if [ ! -e "$CURRENT_CASE_DIR/flag.sock" ] && [ ! -e "$CURRENT_CASE_DIR/flag.lock" ]; then
    record_assertion "PASS" "x03_flag_no_sock_lock" "none" "none" "$CURRENT_CASE_DIR"
  else
    record_assertion "FAIL" "x03_flag_no_sock_lock" "created" "none" "$CURRENT_CASE_DIR"
  fi

  # 4. Out of range request_read_timeout_ms -> exit 2 and stderr contains 'invalid request_read_timeout_ms'
  local cfg_range="$CURRENT_CASE_DIR/config_range.json"
  it_config "$cfg_range" \
    socket_path="$CURRENT_CASE_DIR/x03_range.sock" \
    lock_path="$CURRENT_CASE_DIR/x03_range.lock" \
    request_read_timeout_ms=100000000
  local rc4=0
  local err4="$CURRENT_CASE_DIR/x03_range.err"
  record_cmd "x03_range" -- "$bin" --config "$cfg_range" || rc4=$?
  local f4; f4="$(ls -t "${CURRENT_CASE_DIR}/commands"/*-x03_range.err 2>/dev/null | head -n1 || true)"; [ -f "$f4" ] && cp "$f4" "$err4" 2>/dev/null || true
  assert_cli_exit "$rc4" "2"
  if grep -q "invalid request_read_timeout_ms: must be between 100 and 600000" "$err4"; then
    record_assertion "PASS" "x03_range_stderr_matched" "matched" "invalid request_read_timeout_ms" "$err4"
  else
    record_assertion "FAIL" "x03_range_stderr_matched" "missing" "invalid request_read_timeout_ms" "$err4"
  fi
  if [ ! -e "$CURRENT_CASE_DIR/x03_range.sock" ] && [ ! -e "$CURRENT_CASE_DIR/x03_range.lock" ]; then
    record_assertion "PASS" "x03_range_no_sock_lock" "none" "none" "$CURRENT_CASE_DIR"
  else
    record_assertion "FAIL" "x03_range_no_sock_lock" "created" "none" "$CURRENT_CASE_DIR"
  fi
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

  bucket_new none b bid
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
  assert_response "$resp" outcome="UNKNOWN" error_code=-2
  assert_decision "$(jq -r .job_id "$resp")" "rc_enoent"

  assert_s3_absent "$b" "$k" version=-
  daemon_stop
}

case_X06() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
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
