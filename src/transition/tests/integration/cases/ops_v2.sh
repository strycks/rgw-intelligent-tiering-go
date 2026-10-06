#!/usr/bin/env bash
# ops_v2.sh — Operational and stress tests (T1, L1–L3, S1) per FIX_v4 §7.5.
#
# Responsibility: Verifies non-blocking logging, slow client timeout,
# drain timeouts, and graceful/forced shutdown under saturation.
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail


case_T1() {
  local size_mib="" duration_ns=""
  local prep_rc=0
  large_object_prepare size_mib duration_ns || prep_rc=$?
  if [ $prep_rc -eq 3 ]; then
    mark_inconclusive "copy_under_5s"
    return 0
  elif [ $prep_rc -ne 0 ]; then
    case_error "large_object_measure_failed"
    return 1
  fi
  local dur_s=$(( duration_ns / 1000000000 ))

  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "metrics_interval_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-t1-large"
  local tmp_f="$CURRENT_CASE_DIR/t1_large.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Pre-set Job ID per FIX_v5 §7.2
  local t1_job_id="job_t1_$(date +%s%N)"
  local cli_exit_code=0
  local cli_err="$CURRENT_CASE_DIR/t1_cli.err"
  local t1_sock="$(case_run_dir)/transition.sock"
  local t_send_ns
  t_send_ns="$(date +%s%N)"
  echo "$t1_job_id" > "$CURRENT_CASE_DIR/responses/t1_initial.job_id"
  echo "$t_send_ns" > "$CURRENT_CASE_DIR/responses/t1_initial.t_send"

  "$CLI_BIN" --socket "$t1_sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$k" --target "$COLD_CLASS" --job-id "$t1_job_id" --timeout 1s > "$resp_initial" 2> "$cli_err" || cli_exit_code=$?
  assert_cli_exit "$cli_exit_code" "5"

  if grep -qi "context deadline exceeded" "$cli_err"; then
    record_assertion "PASS" "cli_deadline_exceeded" "matched" "matched" "$cli_err"
  else
    record_assertion "FAIL" "cli_deadline_exceeded" "missing" "context deadline exceeded" "$cli_err"
  fi

  # Prove copy in progress before first poll per §7.4
  if ! poll_copy_in_progress "t1_initial" "$duration_ns"; then
    mark_inconclusive "copy_not_in_progress"
    daemon_stop
    return 0
  fi

  timing_record_action "poll_start"

  # Poll every 500ms, save all responses + timestamps, saw BUSY >= 1
  local saw_busy=0
  local saw_completed_early=0
  local final_outcome=""
  mkdir -p "$CURRENT_CASE_DIR/t1_polls"

  local max_iters=$(( dur_s * 3 ))
  [ "$max_iters" -lt 80 ] && max_iters=80
  for iter in $(seq 1 "$max_iters"); do
    sleep 0.5
    local poll_t
    poll_t="$(date +%s%N)"
    local poll_file="$CURRENT_CASE_DIR/t1_polls/poll_${iter}.json"
    local poll_rc=0
    "$CLI_BIN" --socket "$t1_sock" --op transition --bucket "$b" --bucket-id "$bid" --object "$k" --target "$COLD_CLASS" > "$poll_file" 2>/dev/null || poll_rc=$?
    echo "t_recv=$poll_t rc=$poll_rc" > "$CURRENT_CASE_DIR/t1_polls/poll_${iter}.meta"
    local o
    o="$(jq -r '.outcome // empty' "$poll_file" 2>/dev/null || true)"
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

  # Assert decision log for timed out request is row5 and outcome is COMPLETED
  assert_decision "main" "$t1_job_id" "row5"
  local main_stdout="$CURRENT_CASE_DIR/daemon/01-main/stdout"
  local t1_completed=0
  if [ -f "$main_stdout" ]; then
    while IFS= read -r line; do
      if echo "$line" | jq -e --arg j "$t1_job_id" 'select(.job_id == $j and .outcome == "COMPLETED")' >/dev/null 2>&1; then
        t1_completed=1
        break
      fi
    done < <(grep '"event":"transition"' "$main_stdout" 2>/dev/null || true)
  fi
  if [ $t1_completed -eq 1 ]; then
    record_assertion "PASS" "t1_outcome_log_completed" "COMPLETED" "COMPLETED" "$main_stdout"
  else
    record_assertion "FAIL" "t1_outcome_log_completed" "missing" "COMPLETED" "$main_stdout"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
}

case_L1() {
  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"

  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg"
  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local reader_pid
  reader_pid="$(cat "$inv_dir/fifo_reader.pid")"
  local fifo_path="$inv_dir/stdout.fifo"

  # Measure pipe capacity via fcntl(fd, 1032)
  local pipe_size
  pipe_size="$(python3 -c "import fcntl, os; fd = os.open('$fifo_path', os.O_RDONLY | os.O_NONBLOCK); print(fcntl.fcntl(fd, 1032)); os.close(fd)")"
  echo "pipe_size=$pipe_size" > "$CURRENT_CASE_DIR/pipe_size.txt"

  bucket_new none b bid

  # 1. Baseline: create 20 objects, transition to COLD, measure baseline latency per request
  local n_objs=20
  for i in $(seq 1 $n_objs); do
    echo "content-l1-$i" | s3 put-object --bucket "$b" --key "obj-l1-$i" --body /dev/stdin >/dev/null
    cli_transition "$b" "$bid" "obj-l1-$i" "$COLD_CLASS" "" "" "init_$i" >/dev/null 2>&1
  done

  # Measure baseline latencies sequentially
  local base_latencies=()
  for i in $(seq 1 $n_objs); do
    cli_transition "$b" "$bid" "obj-l1-$i" "$COLD_CLASS" "" "" "base_$i" >/dev/null 2>&1
    local meta="$CURRENT_CASE_DIR/responses/base_${i}.meta.json"
    local lat=0
    if [ -f "$meta" ]; then
      lat="$(jq -r '((.t_recv_ns // 0) - (.t_send_ns // 0))' "$meta")"
    fi
    base_latencies+=("$lat")
  done

  # Calculate p95 baseline
  local p95_base
  p95_base="$(python3 -c "import sys; lats = sorted([int(x) for x in sys.argv[1:]]); idx = int(len(lats)*0.95); print(lats[min(idx, len(lats)-1)])" "${base_latencies[@]}")"
  echo "p95_base_ns=$p95_base" > "$CURRENT_CASE_DIR/p95_baseline.txt"

  # Calculate avg_line_len from stdout
  local avg_line_len
  avg_line_len="$(python3 -c "
with open('$inv_dir/stdout', 'rb') as f:
    lines = f.readlines()
total_bytes = sum(len(l) for l in lines)
print(max(1, total_bytes // max(1, len(lines))))
")"
  echo "avg_line_len=$avg_line_len" >> "$CURRENT_CASE_DIR/pipe_size.txt"

  # 2. Stop reader
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Target requests to fill: 4096 + pipe_size / avg_line_len + 20%
  local fill_reqs
  fill_reqs="$(python3 -c "import math; sz = $pipe_size; l = $avg_line_len; print(int((4096 + sz / l) * 1.2))")"
  echo "fill_reqs=$fill_reqs" >> "$CURRENT_CASE_DIR/pipe_size.txt"

  # Send requests to saturate pipe
  for i in $(seq 1 "$fill_reqs"); do
    local idx=$(( (i % n_objs) + 1 ))
    cli_transition "$b" "$bid" "obj-l1-$idx" "$COLD_CLASS" "" "" "fill" >/dev/null 2>&1 || true
  done

  # 3. Prove writer blocked: check wchan contains pipe_write/pipe_wait_writable OR FIONREAD >= pipe_size
  local blocked_proven=0
  local wchan_file="$CURRENT_CASE_DIR/wchan_tasks.txt"
  : > "$wchan_file"
  for sf in /proc/"$DAEMON_PID"/task/*/wchan; do
    [ -f "$sf" ] || continue
    cat "$sf" >> "$wchan_file"
    echo "" >> "$wchan_file"
  done
  if grep -E -q 'pipe_write|pipe_wait_writable' "$wchan_file" 2>/dev/null; then
    blocked_proven=1
  fi

  local fionread=0
  fionread="$(python3 -c "
import fcntl, os, termios, array
try:
    fd = os.open('$fifo_path', os.O_RDONLY | os.O_NONBLOCK)
    buf = array.array('i', [0])
    fcntl.ioctl(fd, termios.FIONREAD, buf)
    os.close(fd)
    print(buf[0])
except Exception:
    print(0)
")"
  echo "fionread=$fionread pipe_size=$pipe_size" >> "$CURRENT_CASE_DIR/pipe_size.txt"
  if [ "$fionread" -ge "$pipe_size" ]; then
    blocked_proven=1
  fi

  if [ $blocked_proven -ne 1 ]; then
    kill -CONT "$reader_pid" 2>/dev/null || true
    unregister_stopped_pid "$reader_pid"
    mark_inconclusive "writer_not_blocked"
    daemon_stop
    return 0
  fi
  record_assertion "PASS" "l1_writer_blocked" "blocked" "blocked" "$wchan_file"

  # 4. In stuck state: 20 RPCs must exit 0 with ALREADY_IN_TARGET, measure latencies
  local stuck_latencies=()
  local stuck_all_already=1
  for i in $(seq 1 $n_objs); do
    local s_rc=0
    local rname="stuck_$i"
    [ "$i" -eq 1 ] && rname="main"
    cli_transition "$b" "$bid" "obj-l1-$i" "$COLD_CLASS" "" "" "$rname" || s_rc=$?
    local meta="$CURRENT_CASE_DIR/responses/${rname}.meta.json"
    local lat=0
    if [ -f "$meta" ]; then
      lat="$(jq -r '((.t_recv_ns // 0) - (.t_send_ns // 0))' "$meta")"
    fi
    stuck_latencies+=("$lat")

    local s_resp="$CURRENT_CASE_DIR/responses/$rname.json"
    local s_out
    s_out="$(jq -r '.outcome // empty' "$s_resp" 2>/dev/null || true)"
    if [ "$s_rc" -ne 0 ] || [ "$s_out" != "ALREADY_IN_TARGET" ]; then
      stuck_all_already=0
    fi
  done

  if [ $stuck_all_already -eq 1 ]; then
    record_assertion "PASS" "l1_stuck_all_already_in_target" "ALREADY_IN_TARGET" "ALREADY_IN_TARGET" "$CURRENT_CASE_DIR"
  else
    record_assertion "FAIL" "l1_stuck_all_already_in_target" "not_all_already" "ALREADY_IN_TARGET" "$CURRENT_CASE_DIR"
  fi

  local p95_stuck
  p95_stuck="$(python3 -c "import sys; lats = sorted([int(x) for x in sys.argv[1:]]); idx = int(len(lats)*0.95); print(lats[min(idx, len(lats)-1)])" "${stuck_latencies[@]}")"
  echo "p95_stuck_ns=$p95_stuck" > "$CURRENT_CASE_DIR/p95_stuck.txt"

  # p95_stuck <= 2 * p95_base
  local max_allowed=$(( p95_base * 2 ))
  if [ "$p95_stuck" -le "$max_allowed" ]; then
    record_assertion "PASS" "l1_p95_not_degraded" "$p95_stuck" "<=$max_allowed" "$CURRENT_CASE_DIR/p95_stuck.txt"
  else
    record_assertion "FAIL" "l1_p95_not_degraded" "$p95_stuck" "<=$max_allowed" "$CURRENT_CASE_DIR/p95_stuck.txt"
  fi

  # 5. Resume reader, stop daemon, assert drop
  kill -CONT "$reader_pid"
  unregister_stopped_pid "$reader_pid"
  sleep 0.5

  daemon_stop

  local final_out
  final_out="$(cat "$inv_dir/stdout" 2>/dev/null || true)"
  local final_m
  final_m="$(grep '"event":"metrics"' <<< "$final_out" | tail -n1 || true)"
  local dropped=0
  if [ -n "$final_m" ]; then
    dropped="$(echo "$final_m" | jq -r '.log_records_dropped // 0' 2>/dev/null || echo 0)"
  fi

  if [ "$dropped" -gt 0 ]; then
    record_assertion "PASS" "l1_log_records_dropped" "$dropped" ">0" "metrics"
  else
    record_assertion "FAIL" "l1_log_records_dropped" "$dropped" ">0" "metrics"
  fi

  local invalid_rc=0
  python3 "$SCRIPT_DIR/log_poll.py" --file "$inv_dir/stdout" --job "dummy" --deadline-s 0.1 || invalid_rc=$?
  if [ $invalid_rc -eq 2 ]; then
    record_assertion "FAIL" "l1_all_json_valid" "invalid_json" "valid_json" "$inv_dir/stdout"
  else
    record_assertion "PASS" "l1_all_json_valid" "valid_json" "valid_json" "$inv_dir/stdout"
  fi
}

case_L2() {
  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=2000"

  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg"
  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local reader_pid
  reader_pid="$(cat "$inv_dir/fifo_reader.pid")"
  local fifo_path="$inv_dir/stdout.fifo"

  bucket_new none b bid
  local k="obj-l2"
  echo "content-l2" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main"

  local pipe_size
  pipe_size="$(python3 -c "import fcntl, os; fd = os.open('$fifo_path', os.O_RDONLY | os.O_NONBLOCK); print(fcntl.fcntl(fd, 1032)); os.close(fd)")"

  # Stop reader
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Calculate avg_line_len from stdout
  local avg_line_len
  avg_line_len="$(python3 -c "
with open('$inv_dir/stdout', 'rb') as f:
    lines = f.readlines()
total_bytes = sum(len(l) for l in lines)
print(max(1, total_bytes // max(1, len(lines))))
" 2>/dev/null || echo 100)"
  [ -z "$avg_line_len" ] || [ "$avg_line_len" -le 0 ] && avg_line_len=100

  # Target requests to fill: 4096 + pipe_size / avg_line_len + 20%
  local fill_reqs
  fill_reqs="$(python3 -c "import math; sz = $pipe_size; l = $avg_line_len; print(int((4096 + sz / l) * 1.2))")"
  echo "fill_reqs=$fill_reqs" >> "$CURRENT_CASE_DIR/pipe_size.txt"

  # Saturate pipe
  for i in $(seq 1 "$fill_reqs"); do
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "fill" >/dev/null 2>&1 || true
  done

  # Prove writer blocked
  local blocked_proven=0
  local wchan_file="$CURRENT_CASE_DIR/wchan_tasks.txt"
  : > "$wchan_file"
  for sf in /proc/"$DAEMON_PID"/task/*/wchan; do
    [ -f "$sf" ] || continue
    cat "$sf" >> "$wchan_file"
    echo "" >> "$wchan_file"
  done
  if grep -E -q 'pipe_write|pipe_wait_writable' "$wchan_file" 2>/dev/null; then
    blocked_proven=1
  fi
  local fionread=0
  fionread="$(python3 -c "
import fcntl, os, termios, array
try:
    fd = os.open('$fifo_path', os.O_RDONLY | os.O_NONBLOCK)
    buf = array.array('i', [0])
    fcntl.ioctl(fd, termios.FIONREAD, buf)
    os.close(fd)
    print(buf[0])
except Exception:
    print(0)
")"
  if [ "$fionread" -ge "$pipe_size" ]; then
    blocked_proven=1
  fi

  if [ $blocked_proven -ne 1 ]; then
    kill -CONT "$reader_pid" 2>/dev/null || true
    unregister_stopped_pid "$reader_pid"
    mark_inconclusive "writer_not_blocked"
    daemon_stop
    return 0
  fi
  record_assertion "PASS" "l2_writer_blocked" "blocked" "blocked" "$wchan_file"

  # Daemon is idle -> SIGTERM
  local t_start
  t_start="$(date +%s)"
  daemon_stop "SIGTERM" 15
  local t_end
  t_end="$(date +%s)"
  local elapsed=$((t_end - t_start))

  kill -CONT "$reader_pid" 2>/dev/null || true
  unregister_stopped_pid "$reader_pid"

  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  local exit_code=""
  exit_code="$(daemon_exit_code "$inv_id")" || case_error "daemon_exit_code_missing"
  if [ "$exit_code" = "0" ] || [ "$exit_code" = "3" ]; then
    record_assertion "PASS" "l2_exit_code" "$exit_code" "0_or_3" "daemon exit code"
  else
    record_assertion "FAIL" "l2_exit_code" "$exit_code" "0_or_3" "daemon exit code"
  fi

  # elapsed <= grace(2s) + 10s + 2s = 14s
  if [ "$elapsed" -le 14 ]; then
    record_assertion "PASS" "l2_elapsed_within_budget" "${elapsed}s" "<=14s" "timing"
  else
    record_assertion "FAIL" "l2_elapsed_within_budget" "${elapsed}s" "<=14s" "timing"
  fi
}

case_L3() {
  local size_mib="" duration_ns=""
  local prep_rc=0
  large_object_prepare size_mib duration_ns || prep_rc=$?
  if [ $prep_rc -eq 3 ]; then
    mark_inconclusive "copy_under_5s"
    return 0
  elif [ $prep_rc -ne 0 ]; then
    case_error "large_object_measure_failed"
    return 1
  fi
  local dur_s=$(( duration_ns / 1000000000 ))

  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "worker_threads=4" "metrics_interval_ms=1000" "shutdown_grace_ms=1000"

  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg"
  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local reader_pid
  reader_pid="$(cat "$inv_dir/fifo_reader.pid")"
  local fifo_path="$inv_dir/stdout.fifo"

  bucket_new none b bid
  local k="obj-l3-large"
  local tmp_f="$CURRENT_CASE_DIR/large_l3.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$size_mib" status=none
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Stop reader
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Large copy in background per §6.6
  local pid_main=""
  local timing_main=""
  cli_transition_async "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main_trans" pid_main timing_main

  # Prove copy in progress per (1)-(2) §6.6
  if ! poll_copy_in_progress "$timing_main" "$dur_s"; then
    kill -CONT "$reader_pid" 2>/dev/null || true
    unregister_stopped_pid "$reader_pid"
    kill -9 "$pid_main" 2>/dev/null || true
    daemon_stop
    mark_inconclusive "copy_in_progress_not_proven"
    return 0
  fi

  local t_start
  t_start="$(date +%s)"
  daemon_stop "SIGTERM" 10
  local t_end
  t_end="$(date +%s)"
  local elapsed=$((t_end - t_start))

  kill -CONT "$reader_pid" 2>/dev/null || true
  unregister_stopped_pid "$reader_pid"
  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  local exit_code=""
  exit_code="$(daemon_exit_code "01-main")" || case_error "daemon_exit_code_missing"
  assert_cli_exit "$exit_code" "3"

  # elapsed <= grace(1s) + 10s + 2s = 13s
  if [ "$elapsed" -le 13 ]; then
    record_assertion "PASS" "l3_elapsed_within_budget" "${elapsed}s" "<=13s" "timing"
  else
    record_assertion "FAIL" "l3_elapsed_within_budget" "${elapsed}s" "<=13s" "timing"
  fi
}

case_S1() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "request_read_timeout_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-s1"
  echo "content-s1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  local sock_path="$(case_run_dir)/transition.sock"

  local py_script="$CURRENT_CASE_DIR/s1_client.py"
  cat <<'EOF' > "$py_script"
import socket, sys, time, json, subprocess

sock_path = sys.argv[1]
b = sys.argv[2]
bid = sys.argv[3]
k = sys.argv[4]
cli_bin = sys.argv[5]
evidence_dir = sys.argv[6]

# Golden bytes from protocol.md §5.2 (Vector V2 - DISCOVER Request):
# 524757540101000000000046000000056a6f622d320000000774656e616e74310000000a7a6f6e652e3132332e3400000004646f63730000000b74c3a0692d6c69e1bb877500000000000000000000000000
golden_hex = "524757540101000000000046000000056a6f622d320000000774656e616e74310000000a7a6f6e652e3132332e3400000004646f63730000000b74c3a0692d6c69e1bb877500000000000000000000000000"
golden_bytes = bytes.fromhex(golden_hex)

# Pre-validation: Decode frame and compare with golden specification
magic = golden_bytes[0:4]
ver = golden_bytes[4]
msg_type = golden_bytes[5]
flags = int.from_bytes(golden_bytes[6:8], 'big')
payload_len = int.from_bytes(golden_bytes[8:12], 'big')

if magic != b"RGWT" or ver != 1 or msg_type != 1 or payload_len != 70:
    sys.stderr.write("Golden frame decode mismatch in header\n")
    sys.exit(1)

# Connect
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sock_path)
t_connect = time.monotonic()

# Send byte 0
s.sendall(golden_bytes[:1])
t_send_0 = time.monotonic()

# Launch parallel client immediately after byte 0
par_proc = subprocess.Popen([
    cli_bin, "--socket", sock_path, "--op", "discover",
    "--bucket", b, "--bucket-id", bid, "--object", k
], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

import threading
t_done = None
par_out = b""
par_err = b""
par_rc = -1

def wait_par():
    global t_done, par_out, par_err, par_rc
    par_out, par_err = par_proc.communicate()
    t_done = time.monotonic()
    par_rc = par_proc.returncode

th = threading.Thread(target=wait_par)
th.start()

# Drip remaining bytes slowly (1 byte every 150ms) to trigger 1000ms read timeout
t_eof = None
try:
    for b_byte in golden_bytes[1:]:
        time.sleep(0.15)
        sent = s.send(bytes([b_byte]))
        if sent == 0:
            t_eof = time.monotonic()
            break
except (BrokenPipeError, ConnectionResetError, OSError):
    t_eof = time.monotonic()

if t_eof is None:
    # Try reading from socket until EOF
    try:
        s.settimeout(2.0)
        data = s.recv(1024)
        if not data:
            t_eof = time.monotonic()
    except Exception:
        t_eof = time.monotonic()

if t_eof is None:
    t_eof = time.monotonic()

s.close()
th.join()

# Parse parallel client response
par_json = {}
if par_out:
    try:
        par_json = json.loads(par_out.decode('utf-8'))
    except Exception:
        pass

out_record = {
    "t_connect": t_connect,
    "t_send_0": t_send_0,
    "t_eof": t_eof,
    "t_done": t_done,
    "eof_duration": t_eof - t_connect,
    "parallel_rc": par_rc,
    "parallel_outcome": par_json.get("outcome", "")
}
with open(evidence_dir + "/s1_record.json", "w") as f:
    json.dump(out_record, f, indent=2)

print(json.dumps(out_record))
EOF

  local py_pid=""
  python3 "$py_script" "$sock_path" "$b" "$bid" "$k" "$CLI_BIN" "$CURRENT_CASE_DIR" > "$CURRENT_CASE_DIR/s1_out.json" &
  py_pid=$!
  register_bg_pid "$py_pid"

  wait "$py_pid" 2>/dev/null || true
  unregister_bg_pid "$py_pid"

  local rec="$CURRENT_CASE_DIR/s1_record.json"
  local eof_dur
  eof_dur="$(jq -r .eof_duration "$rec")"
  local t_done
  t_done="$(jq -r .t_done "$rec")"
  local t_eof
  t_eof="$(jq -r .t_eof "$rec")"
  local par_rc
  par_rc="$(jq -r .parallel_rc "$rec")"
  local par_out
  par_out="$(jq -r .parallel_outcome "$rec")"

  # Assert t_done < t_eof
  local t_check
  t_check="$(awk -v d="$t_done" -v e="$t_eof" 'BEGIN { print (d < e) ? 1 : 0 }')"
  if [ "$t_check" -eq 1 ]; then
    record_assertion "PASS" "s1_parallel_done_before_eof" "t_done < t_eof" "t_done < t_eof" "$rec"
  else
    record_assertion "FAIL" "s1_parallel_done_before_eof" "t_done=$t_done >= t_eof=$t_eof" "t_done < t_eof" "$rec"
  fi

  # Bound EOF duration [0.9, 2.0]s
  local dur_bound
  dur_bound="$(awk -v d="$eof_dur" 'BEGIN { print (d >= 0.9 && d <= 2.0) ? 1 : 0 }')"
  if [ "$dur_bound" -eq 1 ]; then
    record_assertion "PASS" "s1_eof_bound_0.9_2.0" "${eof_dur}s" "[0.9, 2.0]s" "$rec"
  else
    record_assertion "FAIL" "s1_eof_bound_0.9_2.0" "${eof_dur}s" "[0.9, 2.0]s" "$rec"
  fi

  assert_eq "s1_parallel_client_rc" "$par_rc" "0" "$rec"
  assert_eq "s1_parallel_outcome" "$par_out" "DISCOVERED" "$rec"

  daemon_stop

  # Assert delta requests_timed_out == 1
  local inv_out
  inv_out="$(cat "$CURRENT_CASE_DIR/daemon.stdout" 2>/dev/null || true)"
  local last_m
  last_m="$(grep '"event":"metrics"' <<< "$inv_out" | tail -n1 || true)"
  local timed_out=0
  if [ -n "$last_m" ]; then
    timed_out="$(echo "$last_m" | jq -r '.requests_timed_out // 0' 2>/dev/null || echo 0)"
  fi
  assert_eq "s1_delta_requests_timed_out" "$timed_out" "1" "metrics"
}
