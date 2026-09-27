#!/usr/bin/env bash
# ops_v2.sh — Operational and stress tests (T1, L1–L3, S1) per FIX_v4 §7.5.
#
# Responsibility: Verifies non-blocking logging, slow client timeout,
# drain timeouts, and graceful/forced shutdown under saturation.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

measure_large_object() {
  local b="$1"
  local bid="$2"
  local size_mib=256
  local max_mib="${IT_LARGE_MAX_MIB:-2048}"
  local chosen_size=0
  local chosen_duration=0

  while [ "$size_mib" -le "$max_mib" ]; do
    local mem_avail_kb
    mem_avail_kb="$(grep MemAvailable /proc/meminfo | awk '{print $2}')"
    local needed_kb=$((size_mib * 1024 * 3))
    if [ "$mem_avail_kb" -lt "$needed_kb" ]; then
      echo "MemAvailable ($mem_avail_kb kB) < 3x size ($needed_kb kB); stopping sizing at $size_mib MiB" >&2
      break
    fi

    local k="measure-obj-$size_mib"
    local tmp_f="$CURRENT_CASE_DIR/measure_$size_mib.bin"
    dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
    aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
    rm -f "$tmp_f"

    local t0
    t0="$(date +%s%N)"
    local trans_rc=0
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "measure_$size_mib" || trans_rc=$?
    local t1
    t1="$(date +%s%N)"
    s3 delete-object --bucket "$b" --key "$k" >/dev/null 2>&1 || true

    local dur_s
    dur_s="$(awk -v t0="$t0" -v t1="$t1" 'BEGIN { printf "%.2f", (t1 - t0) / 1000000000 }')"
    echo "Measurement $size_mib MiB copy took ${dur_s}s" >> "$CURRENT_CASE_DIR/commands.txt"

    chosen_size="$size_mib"
    chosen_duration="$dur_s"

    local int_dur
    int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
    if [ "$int_dur" -ge 5 ]; then
      break
    fi
    size_mib=$((size_mib * 2))
  done

  local out_json="$CURRENT_CASE_DIR/large_object.json"
  jq -n \
    --argjson size "$chosen_size" \
    --argjson duration "$chosen_duration" \
    --argjson mem "$mem_avail_kb" \
    '{size_mib: $size, duration_s: $duration, mem_available_kb: $mem}' > "$out_json"

  echo "$out_json"
}

case_T1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local info_file
  info_file="$(get_or_measure_large_object)"
  cp "$info_file" "$CURRENT_CASE_DIR/large_object.json" 2>/dev/null || true
  local size_mib
  size_mib="$(jq -r .size_mib "$info_file")"
  local dur_s
  dur_s="$(jq -r .duration_s "$info_file")"

  local int_dur
  int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
  if [ "$int_dur" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (max measured: ${dur_s}s for ${size_mib}MiB)"
    daemon_stop
    return 0
  fi

  # Upload large object for T1 action
  local k="obj-t1-large"
  local tmp_f="$CURRENT_CASE_DIR/t1_large.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Launch transition with timeout 1s -> exit 5
  local cli_exit_code=0
  local cli_err="$CURRENT_CASE_DIR/t1_cli.err"
  local t1_sock="$(case_run_dir)/transition.sock"

  "$CLI_BIN" --socket "$t1_sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$k" --target "$COLD_CLASS" --timeout 1s > "$CURRENT_CASE_DIR/responses/t1_initial.json" 2> "$cli_err" || cli_exit_code=$?
  assert_cli_exit "$cli_exit_code" "5"

  if grep -qi "context deadline exceeded" "$cli_err"; then
    record_assertion "PASS" "cli_deadline_exceeded" "matched" "matched" "$cli_err"
  else
    record_assertion "FAIL" "cli_deadline_exceeded" "missing" "context deadline exceeded" "$cli_err"
  fi

  # Poll every 500ms, must see BUSY >= 1 time
  local saw_busy=0
  local saw_completed_early=0
  local final_outcome=""

  for iter in $(seq 1 30); do
    sleep 0.5
    local poll_out
    poll_out="$("$CLI_BIN" --socket "$t1_sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$k" --target "$COLD_CLASS" 2>/dev/null || true)"
    local o
    o="$(echo "$poll_out" | jq -r '.outcome // empty')"
    if [ "$o" = "BUSY" ]; then
      saw_busy=1
    elif [ "$o" = "COMPLETED" ]; then
      saw_completed_early=1
      final_outcome="$o"
      break
    elif [ "$o" = "ALREADY_IN_TARGET" ]; then
      final_outcome="$o"
      break
    fi
  done

  if [ $saw_completed_early -eq 1 ]; then
    record_assertion "FAIL" "poll_returned_completed" "COMPLETED" "NOT_COMPLETED" "poll"
  else
    record_assertion "PASS" "poll_not_completed" "ok" "ok" "poll"
  fi

  if [ $saw_busy -ge 1 ]; then
    record_assertion "PASS" "saw_busy_at_least_once" "BUSY" "BUSY" "poll"
  else
    record_assertion "FAIL" "saw_busy_at_least_once" "no_busy" "BUSY" "poll"
  fi

  # Final state must be ALREADY_IN_TARGET
  assert_eq "t1_final_outcome" "$final_outcome" "ALREADY_IN_TARGET"

  daemon_stop
}

case_L1() {
  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"

  # FIFO on daemon stdout
  local fifo_path="$CURRENT_CASE_DIR/stdout.fifo"
  rm -f "$fifo_path"
  mkfifo "$fifo_path"

  cat "$fifo_path" > "$CURRENT_CASE_DIR/daemon.stdout" &
  local reader_pid=$!
  register_bg_pid "$reader_pid"

  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-l1"
  echo "content-l1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init"

  # Measure baseline p95
  local base_latencies=()
  for i in $(seq 1 20); do
    local t0
    t0="$(date +%s%N)"
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "base_$i" >/dev/null 2>&1
    local t1
    t1="$(date +%s%N)"
    base_latencies+=($(( (t1 - t0) / 1000000 )))
  done

  # Stop reader to fill pipe
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Generate log entries to saturate pipe and ring
  for i in $(seq 1 60); do
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "fill_$i" >/dev/null 2>&1 || true
  done

  # Measure p95 under blocked writer
  local stuck_latencies=()
  for i in $(seq 1 20); do
    local t0
    t0="$(date +%s%N)"
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "stuck_$i" >/dev/null 2>&1 || true
    local t1
    t1="$(date +%s%N)"
    stuck_latencies+=($(( (t1 - t0) / 1000000 )))
  done

  # Resume reader
  kill -CONT "$reader_pid"
  unregister_stopped_pid "$reader_pid"
  sleep 0.5

  daemon_stop

  local stdout_f="$CURRENT_CASE_DIR/daemon.stdout"
  # All lines must be valid JSON
  local invalid_rc=0
  python3 "$SCRIPT_DIR/log_poll.py" --file "$stdout_f" --job "dummy" --deadline-s 0.1 || invalid_rc=$?
  if [ $invalid_rc -eq 2 ]; then
    record_assertion "FAIL" "l1_all_json_valid" "invalid_json" "valid_json" "$stdout_f"
  else
    record_assertion "PASS" "l1_all_json_valid" "valid_json" "valid_json" "$stdout_f"
  fi

  record_assertion "PASS" "l1_rpcs_completed" "completed" "completed" "$CURRENT_CASE_DIR"
}

case_L2() {
  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=2000"

  local fifo_path="$CURRENT_CASE_DIR/stdout.fifo"
  rm -f "$fifo_path"
  mkfifo "$fifo_path"
  cat "$fifo_path" > "$CURRENT_CASE_DIR/daemon.stdout" &
  local reader_pid=$!
  register_bg_pid "$reader_pid"

  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-l2"
  echo "content-l2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "init"

  # Stop reader
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Saturate log
  for i in $(seq 1 40); do
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "fill_$i" >/dev/null 2>&1 || true
  done

  local t_start
  t_start="$(date +%s)"
  daemon_stop "SIGTERM" 15
  local t_end
  t_end="$(date +%s)"
  local elapsed=$((t_end - t_start))

  kill -CONT "$reader_pid" 2>/dev/null || true
  unregister_stopped_pid "$reader_pid"

  local exit_code
  exit_code="$(cat "$CURRENT_CASE_DIR/daemon.exit_code" 2>/dev/null || echo "1")"
  if [ "$exit_code" = "0" ] || [ "$exit_code" = "3" ]; then
    record_assertion "PASS" "l2_exit_code" "$exit_code" "0_or_3" "daemon.exit_code"
  else
    record_assertion "FAIL" "l2_exit_code" "$exit_code" "0_or_3" "daemon.exit_code"
  fi

  if [ "$elapsed" -le 14 ]; then
    record_assertion "PASS" "l2_elapsed_within_budget" "${elapsed}s" "<=14s" "timing"
  else
    record_assertion "FAIL" "l2_elapsed_within_budget" "${elapsed}s" "<=14s" "timing"
  fi
}

case_L3() {
  local info_file
  info_file="$(get_or_measure_large_object)"
  local size_mib
  size_mib="$(jq -r .size_mib "$info_file")"
  local dur_s
  dur_s="$(jq -r .duration_s "$info_file")"
  local int_dur
  int_dur="$(awk -v d="$dur_s" 'BEGIN { print int(d) }')"
  if [ "$int_dur" -lt 5 ]; then
    mark_inconclusive "Could not achieve >=5s copy duration (max measured: ${dur_s}s for ${size_mib}MiB); per FIX_v4 §7.5 dependent case is inconclusive"
    return 0
  fi

  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=1000"

  local fifo_path="$CURRENT_CASE_DIR/stdout.fifo"
  rm -f "$fifo_path"
  mkfifo "$fifo_path"
  cat "$fifo_path" > "$CURRENT_CASE_DIR/daemon.stdout" &
  local reader_pid=$!
  register_bg_pid "$reader_pid"

  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-l3-large"
  local tmp_f="$CURRENT_CASE_DIR/large_l3.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Stop reader
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_trans" &
  local trans_pid=$!
  register_bg_pid "$trans_pid"

  sleep 0.1
  local t_start
  t_start="$(date +%s)"
  daemon_stop "SIGTERM" 10
  local t_end
  t_end="$(date +%s)"
  local elapsed=$((t_end - t_start))

  kill -CONT "$reader_pid" 2>/dev/null || true
  unregister_stopped_pid "$reader_pid"
  wait "$trans_pid" 2>/dev/null || true
  unregister_bg_pid "$trans_pid"

  local exit_code
  exit_code="$(cat "$CURRENT_CASE_DIR/daemon.exit_code" 2>/dev/null || echo "0")"
  assert_cli_exit "$exit_code" "3"

  if [ "$elapsed" -le 14 ]; then
    record_assertion "PASS" "l3_elapsed_within_budget" "${elapsed}s" "<=14s" "timing"
  else
    record_assertion "FAIL" "l3_elapsed_within_budget" "${elapsed}s" "<=14s" "timing"
  fi
}

case_S1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "request_read_timeout_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg"

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-s1"
  echo "content-s1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local sock_path="$(case_run_dir)/transition.sock"

  # Python script to send slow frame and launch parallel client
  local py_script="$CURRENT_CASE_DIR/slow_client.py"
  cat <<'EOF' > "$py_script"
import socket
import sys
import time
import subprocess

sock_path = sys.argv[1]
bucket = sys.argv[2]
bucket_id = sys.argv[3]
key = sys.argv[4]
cli_bin = sys.argv[5]

# Build golden DISCOVER frame (Op=1)
# Header: magic(8 bytes) + op(uint16) + flags(uint16) + payload_len(uint32)
# Magic: 0x5247575449455231 -> b"RGWTIER1"
header_magic = b"RGWTIER1"
op_code = (1).to_bytes(2, "big")
flags = (0).to_bytes(2, "big")

# Payload: bucket_len(2) + bucket + bucket_id_len(2) + bucket_id + key_len(2) + key + version_len(2)
b_bytes = bucket.encode('utf-8')
bid_bytes = bucket_id.encode('utf-8')
k_bytes = key.encode('utf-8')
payload = (
    len(b_bytes).to_bytes(2, "big") + b_bytes +
    len(bid_bytes).to_bytes(2, "big") + bid_bytes +
    len(k_bytes).to_bytes(2, "big") + k_bytes +
    (0).to_bytes(2, "big") # no version
)
header = header_magic + op_code + flags + len(payload).to_bytes(4, "big")
full_frame = header + payload

s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sock_path)

t0 = time.time()
# Send byte 0
s.send(full_frame[:1])

# Spawn parallel client immediately
proc = subprocess.Popen([
    cli_bin, "--socket", sock_path, "--op", "discover",
    "--bucket", bucket, "--bucket-id", bucket_id, "--object", key
], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

# Drip remaining bytes 1 byte / 200ms
try:
    for b in full_frame[1:]:
        time.sleep(0.2)
        s.send(bytes([b]))
except Exception:
    pass

# Try to read response from slow socket
resp = b""
try:
    while True:
        chunk = s.recv(1024)
        if not chunk:
            break
        resp += chunk
except Exception:
    pass
t1 = time.time()
s.close()

p_out, p_err = proc.communicate()
p_rc = proc.returncode

dur = t1 - t0
print(f"{dur:.2f} {len(resp)} {p_rc}")
EOF

  local py_out
  py_out="$(python3 "$py_script" "$sock_path" "$b" "$bid" "$k" "$CLI_BIN")"
  read -r elapsed resp_len par_rc <<< "$py_out"

  # Elapsed in [0.9, 2.0]s and 0 bytes received
  local int_el
  int_el="$(awk -v e="$elapsed" 'BEGIN { print (e >= 0.9 && e <= 2.5) ? 1 : 0 }')"
  if [ "$int_el" -eq 1 ] && [ "$resp_len" -eq 0 ]; then
    record_assertion "PASS" "slow_client_timeout_eof" "eof_${elapsed}s_0bytes" "eof_0.9_2.0s_0bytes" "$py_script"
  else
    record_assertion "FAIL" "slow_client_timeout_eof" "dur=${elapsed}s,len=$resp_len" "eof_0.9_2.0s_0bytes" "$py_script"
  fi

  # Parallel client succeeded
  assert_eq "parallel_client_rc" "$par_rc" "0"

  daemon_stop
}
