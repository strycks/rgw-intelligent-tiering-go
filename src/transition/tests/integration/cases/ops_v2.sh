#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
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
  s3 put-object --bucket "$b" --key "$k" --body "$tmp_f" >/dev/null
  rm -f "$tmp_f"

  # Pre-set Job ID per FIX_v5 §7.2 and FIX_v6 §11.2
  local t1_job_id="job_t1_$(date +%s%N)"
  local cli_exit_code=0
  local cli_err="$CURRENT_CASE_DIR/t1_cli.err"

  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" "1s" "$t1_job_id" || cli_exit_code=$?
  assert_cli_exit "$cli_exit_code" "5"

  local last_err=""
  last_err="$(ls -t "$CURRENT_CASE_DIR/commands"/*-transition.err 2>/dev/null | head -n1 || true)"
  [ -f "$last_err" ] && cp "$last_err" "$cli_err" 2>/dev/null || true

  if grep -qi "context deadline exceeded" "$cli_err" 2>/dev/null; then
    record_assertion "PASS" "cli_deadline_exceeded" "matched" "matched" "$cli_err"
  else
    record_assertion "FAIL" "cli_deadline_exceeded" "missing" "context deadline exceeded" "$cli_err"
  fi

  # Prove copy in progress before first poll per §7.4
  if ! poll_copy_in_progress "main" "$duration_ns"; then
    mark_inconclusive "copy_not_in_progress"
    daemon_stop
    return 0
  fi

  timing_record_action "poll_start"

  # Poll every 500ms via cli_transition, save all responses, saw BUSY >= 1
  local saw_busy=0
  local saw_completed_early=0
  local final_outcome=""

  local max_iters=$(( dur_s * 3 ))
  [ "$max_iters" -lt 80 ] && max_iters=80
  for iter in $(seq 1 "$max_iters"); do
    sleep 0.5
    local poll_rc=0
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "poll_${iter}" || poll_rc=$?
    local poll_file="$CURRENT_CASE_DIR/responses/poll_${iter}.json"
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

  # Assert decision log for timed out request is rc_ok and outcome is COMPLETED
  assert_decision "main" "$t1_job_id" "rc_ok"
  local t1_completed=0
  local found_stdout=""
  for out_f in "$CURRENT_CASE_DIR"/daemon/*/stdout; do
    [ -f "$out_f" ] || continue
    while IFS= read -r line; do
      if echo "$line" | jq -e --arg j "$t1_job_id" 'select(.job_id == $j and .outcome == "COMPLETED")' >/dev/null 2>&1; then
        t1_completed=1
        found_stdout="$out_f"
        break 2
      fi
    done < <(grep '"event":"transition"' "$out_f" 2>/dev/null || true)
  done
  if [ $t1_completed -eq 1 ]; then
    record_assertion "PASS" "t1_outcome_log_completed" "COMPLETED" "COMPLETED" "$found_stdout"
  else
    record_assertion "FAIL" "t1_outcome_log_completed" "missing" "COMPLETED" "$CURRENT_CASE_DIR/daemon"
  fi

  assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
}

case_L1() {
  CASE_ALLOW_LOG_DROP=1
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "worker_threads=4"

  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg"
  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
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
" 2>/dev/null || echo 100)"
  [ -z "$avg_line_len" ] || [ "$avg_line_len" -le 0 ] && avg_line_len=100
  echo "avg_line_len=$avg_line_len" >> "$CURRENT_CASE_DIR/pipe_size.txt"

  # 2. Stop reader
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Target requests to fill: 4096 + pipe_size / avg_line_len + 20%
  local fill_reqs
  fill_reqs="$(python3 -c "import math; sz = $pipe_size; l = $avg_line_len; print(math.ceil((4096 + sz / l) * 1.2))")"
  echo "fill_reqs=$fill_reqs" >> "$CURRENT_CASE_DIR/pipe_size.txt"

  local -a l1_objs=()
  for i in $(seq 1 $n_objs); do
    l1_objs+=("obj-l1-$i")
  done

  # Send requests to saturate pipe via ramp per §8.1
  fill_log_records "$inv_id" "$b" "$bid" "${l1_objs[@]}" "$fill_reqs" 3 "l1_fill"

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
  it_config "$cfg" "worker_threads=4" "shutdown_grace_ms=2000"

  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg"
  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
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
  fill_reqs="$(python3 -c "import math; sz = $pipe_size; l = $avg_line_len; print(math.ceil((4096 + sz / l) * 1.2))")"
  echo "fill_reqs=$fill_reqs" >> "$CURRENT_CASE_DIR/pipe_size.txt"

  # Saturate pipe via ramp per §8.1
  fill_log_records "$inv_id" "$b" "$bid" "$k" "$fill_reqs" 3 "l2_fill"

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
  CASE_ALLOW_LOG_DROP=1

  # 1. large_object_prepare (§6)
  local selected_mib="" sample_dur_ns=""
  local prep_rc=0
  large_object_prepare selected_mib sample_dur_ns || prep_rc=$?
  if [ $prep_rc -eq 3 ]; then
    mark_inconclusive "copy_under_5s"
    return 0
  elif [ $prep_rc -ne 0 ]; then
    case_error "large_object_measure_failed"
    return 1
  fi

  # L3 size = smallest doubling of selected_mib (<= IT_LARGE_MAX_MIB)
  # whose duration, estimated linearly from the chosen sample, is >= 90 s.
  local max_mib="${IT_LARGE_MAX_MIB:-4096}"
  local calc_json
  calc_json="$(python3 -c "
import json, sys
sel_mib = int(sys.argv[1])
sample_dur_ns = int(sys.argv[2])
max_mib = int(sys.argv[3])
target_ns = 90 * 1_000_000_000

rate = sample_dur_ns / float(sel_mib) # ns per MiB
cur_mib = sel_mib
found = False
chosen_mib = cur_mib
est_dur_ns = int(cur_mib * rate)

while cur_mib <= max_mib:
    est = int(cur_mib * rate)
    if est >= target_ns:
        chosen_mib = cur_mib
        est_dur_ns = est
        found = True
        break
    cur_mib *= 2

res = {
    'selected_mib': sel_mib,
    'sample_duration_ns': sample_dur_ns,
    'max_mib': max_mib,
    'rate_ns_per_mib': rate,
    'found': found,
    'chosen_mib': chosen_mib if found else None,
    'est_duration_ns': est_dur_ns if found else None
}
print(json.dumps(res))
" "$selected_mib" "$sample_dur_ns" "$max_mib")"

  echo "$calc_json" > "$CURRENT_CASE_DIR/l3_size_calc.json"
  local calc_found chosen_mib est_dur_ns
  calc_found="$(jq -r '.found' <<< "$calc_json")"
  if [ "$calc_found" != "true" ]; then
    mark_inconclusive "copy_too_short_for_fill"
    return 0
  fi
  chosen_mib="$(jq -r '.chosen_mib' <<< "$calc_json")"
  est_dur_ns="$(jq -r '.est_duration_ns' <<< "$calc_json")"

  # 2. daemon_start --stdout-fifo (main). The reader is running.
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "worker_threads=4" "metrics_interval_ms=1000" "shutdown_grace_ms=1000"

  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg" "main"
  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  local reader_pid
  reader_pid="$(cat "$inv_dir/fifo_reader.pid")"
  local fifo_path="$inv_dir/stdout.fifo"

  bucket_new none b bid
  local -a init_objs=()
  for i in $(seq 1 20); do
    local oi="obj-l3-init-$i"
    init_objs+=("$oi")
    echo "content-l3-$i" | s3 put-object --bucket "$b" --key "$oi" --body /dev/stdin >/dev/null
    cli_transition "$b" "$bid" "$oi" "$COLD_CLASS" "" "" "init_$i" >/dev/null 2>&1
  done

  local pipe_size
  pipe_size="$(python3 -c "import fcntl, os; fd = os.open('$fifo_path', os.O_RDONLY | os.O_NONBLOCK); print(fcntl.fcntl(fd, 1032)); os.close(fd)")"
  local avg_line_len
  avg_line_len="$(python3 -c "
with open('$inv_dir/stdout', 'rb') as f:
    lines = f.readlines()
total_bytes = sum(len(l) for l in lines)
print(max(1, total_bytes // max(1, len(lines))))
" 2>/dev/null || echo 100)"
  [ -z "$avg_line_len" ] || [ "$avg_line_len" -le 0 ] && avg_line_len=100

  # 3. PUT a large object (recorder), main request in the background (§7.1, named main)
  local k="obj-l3-large"
  local tmp_f="$CURRENT_CASE_DIR/large_l3.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count="$chosen_mib" status=none
  s3 put-object --bucket "$b" --key "$k" --body "$tmp_f" >/dev/null
  rm -f "$tmp_f"

  local pid_main=""
  cli_transition_async "$b" "$bid" "$k" "$COLD_CLASS" "" "" "main" pid_main

  # 4. poll_copy_in_progress while the reader is running. Not satisfied -> INCONCLUSIVE per §7.2
  if ! poll_copy_in_progress "main" "$est_dur_ns" "$inv_id"; then
    cancel_transition_async "main"
    daemon_stop
    mark_inconclusive "copy_in_progress_not_proven"
    return 0
  fi

  # 5. kill -STOP the reader (register in stopped_pids), write t_reader_stopped_ns
  local t_reader_stopped_ns
  t_reader_stopped_ns="$(date +%s%N)"
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # 6. fill_log_records (§8.1, concurrency 3)
  local fill_start_ns
  fill_start_ns="$(date +%s%N)"
  local fill_reqs
  fill_reqs="$(python3 -c "import math; sz = $pipe_size; l = $avg_line_len; print(math.ceil((4096 + sz / l) * 1.2))")"
  fill_log_records "$inv_id" "$b" "$bid" "${init_objs[@]}" "$fill_reqs" 3 "l3_fill"
  local fill_end_ns
  fill_end_ns="$(date +%s%N)"

  # 7. Prove the writer is stuck: wchan of every task (saved verbatim) contains pipe_write or pipe_wait_writable, or FIONREAD >= pipe_size.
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
" 2>/dev/null || echo 0)"
  echo "fionread=$fionread pipe_size=$pipe_size" >> "$CURRENT_CASE_DIR/pipe_size.txt"
  if [ "$fionread" -ge "$pipe_size" ]; then
    blocked_proven=1
  fi

  if [ $blocked_proven -ne 1 ]; then
    kill -CONT "$reader_pid" 2>/dev/null || true
    unregister_stopped_pid "$reader_pid"
    cancel_transition_async "main"
    daemon_stop
    mark_inconclusive "writer_not_blocked"
    return 0
  fi
  record_assertion "PASS" "l3_writer_blocked" "blocked" "blocked" "$wchan_file"

  # 8. Right before SIGTERM: the CLI PID of the main request is alive and main.rc does not exist yet; write t_action_ns (action fill_and_sigterm)
  local cli_pid
  cli_pid="$(cat "$CURRENT_CASE_DIR/responses/main.cli_pid" 2>/dev/null || echo 0)"
  if [ -f "$CURRENT_CASE_DIR/responses/main.rc" ] || ! kill -0 "$cli_pid" 2>/dev/null; then
    kill -CONT "$reader_pid" 2>/dev/null || true
    unregister_stopped_pid "$reader_pid"
    daemon_stop
    mark_inconclusive "completed_before_action"
    return 0
  fi
  timing_record_action "fill_and_sigterm"

  # 9. SIGTERM through daemon_stop with deadline grace + 10 s; measure elapsed in ns. Then SIGCONT the reader, wait for reader EOF (deadline 10 s).
  local t_stop_start_ns
  t_stop_start_ns="$(date +%s%N)"
  daemon_stop "SIGTERM" 11
  local t_stop_end_ns
  t_stop_end_ns="$(date +%s%N)"
  local elapsed_ns=$(( t_stop_end_ns - t_stop_start_ns ))

  kill -CONT "$reader_pid" 2>/dev/null || true
  unregister_stopped_pid "$reader_pid"

  # Wait for reader EOF (deadline 10s)
  local r_wait=0
  while kill -0 "$reader_pid" 2>/dev/null && [ $r_wait -lt 100 ]; do
    sleep 0.1
    r_wait=$((r_wait + 1))
  done
  unregister_bg_pid "$reader_pid"

  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  # 10. Assert (only after 4, 7, 8 all pass):
  # exit code invocation main = 3
  local exit_code=""
  exit_code="$(daemon_exit_code "$inv_id")" || case_error "daemon_exit_code_missing"
  if [ "$exit_code" = "3" ]; then
    record_assertion "PASS" "l3_daemon_exit_code_3" "$exit_code" "3" "$inv_dir/exit_code"
  else
    record_assertion "FAIL" "l3_daemon_exit_code_3" "$exit_code" "3" "$inv_dir/exit_code"
  fi

  # elapsed <= grace + 10 s + 2 s = 13 s (13_000_000_000 ns)
  local max_elapsed_ns=13000000000
  if [ "$elapsed_ns" -le "$max_elapsed_ns" ]; then
    record_assertion "PASS" "l3_elapsed_within_budget" "$elapsed_ns" "<=$max_elapsed_ns" "timing"
  else
    record_assertion "FAIL" "l3_elapsed_within_budget" "$elapsed_ns" "<=$max_elapsed_ns" "timing"
  fi

  # stdout after drain has shutdown_forced with inflight >= 1
  local stdout_file="$inv_dir/stdout"
  local forced_inflight=0
  if [ -f "$stdout_file" ]; then
    forced_inflight="$(python3 -c "
import json, sys
inf = 0
found = False
with open(sys.argv[1], 'r', errors='replace') as f:
    for line in f:
        line = line.strip()
        if not line: continue
        try:
            d = json.loads(line)
            if d.get('event') == 'shutdown_forced':
                inf = d.get('inflight', 0)
                found = True
        except Exception:
            pass
if found and inf >= 1:
    print(inf)
else:
    print(0)
" "$stdout_file" 2>/dev/null || echo 0)"
  fi
  if [ "$forced_inflight" -ge 1 ]; then
    record_assertion "PASS" "l3_shutdown_forced_inflight" "$forced_inflight" ">=1" "$stdout_file"
  else
    record_assertion "FAIL" "l3_shutdown_forced_inflight" "$forced_inflight" ">=1" "$stdout_file"
  fi

  # overlap per §7.3 is correct
  local ov_rc=0
  verify_copy_overlap "main" || ov_rc=$?
  if [ $ov_rc -eq 3 ]; then
    return 0
  elif [ $ov_rc -ne 0 ]; then
    return 1
  fi

  # log_poll.py --check-file does not return 2
  local chk_rc=0
  python3 "$SCRIPT_DIR/log_poll.py" --check-file "$stdout_file" || chk_rc=$?
  if [ $chk_rc -ne 2 ]; then
    record_assertion "PASS" "l3_log_poll_check_file" "$chk_rc" "!=2" "$stdout_file"
  else
    record_assertion "FAIL" "l3_log_poll_check_file" "$chk_rc" "!=2" "$stdout_file"
  fi

  # 11. Save l3_timeline.json
  local proof_m_line=""
  if [ -f "$CURRENT_CASE_DIR/timing.json" ]; then
    proof_m_line="$(jq -r '.proof.metrics_line // empty' "$CURRENT_CASE_DIR/timing.json" 2>/dev/null || echo "")"
  fi
  local t_send_ns t_recv_ns t_action_ns
  t_send_ns="$(jq -r '.t_send_ns // 0' "$CURRENT_CASE_DIR/responses/main.meta.json" 2>/dev/null || echo 0)"
  t_recv_ns="$(jq -r '.t_recv_ns // 0' "$CURRENT_CASE_DIR/responses/main.meta.json" 2>/dev/null || echo 0)"
  t_action_ns="$(jq -r '.t_action_ns // 0' "$CURRENT_CASE_DIR/timing.json" 2>/dev/null || echo 0)"

  jq -n \
    --argjson send "$t_send_ns" \
    --arg proof "$proof_m_line" \
    --argjson r_stop "$t_reader_stopped_ns" \
    --argjson f_start "$fill_start_ns" \
    --argjson f_end "$fill_end_ns" \
    --arg blk "$wchan_file" \
    --argjson act "$t_action_ns" \
    --argjson recv "$t_recv_ns" \
    --argjson elapsed "$elapsed_ns" \
    --arg ec "$exit_code" \
    '{
      t_send_ns: $send,
      proof_metrics_line: $proof,
      t_reader_stopped_ns: $r_stop,
      fill_start_ns: $f_start,
      fill_end_ns: $f_end,
      blocked_proof_path: $blk,
      t_action_ns: $act,
      t_recv_ns: $recv,
      elapsed_ns: $elapsed,
      exit_code: $ec
    }' > "$CURRENT_CASE_DIR/l3_timeline.json"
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
import socket, sys, time, json, os, subprocess, threading, struct
sys.path.insert(0, sys.argv[7])
from wire_decode import decode_request, decode_response, encode_request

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

# Pre-validation: Decode frame using decode_request and compare every field with protocol.md §5.2
try:
    req = decode_request(golden_bytes)
except Exception as e:
    sys.stderr.write(f"Golden frame decode failed: {e}\n")
    sys.exit(42)

if (req.get("op") != "DISCOVER" or
    req.get("job_id") != "job-2" or
    req.get("tenant") != "tenant1" or
    req.get("bucket_instance_id") != "zone.123.4" or
    req.get("bucket_name") != "docs" or
    req.get("storage_key_K") != "tài-liệu" or
    req.get("target_storage_class") != "" or
    req.get("request_flags") != 0 or
    req.get("expected_mtime_ns") != "0"):
    sys.stderr.write(f"Golden request field mismatch: {req}\n")
    sys.exit(42)

# Connect
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sock_path)
t_connect = time.monotonic()

bytes_sent = []

# Send byte 0
s.sendall(golden_bytes[:1])
t_send_0 = time.monotonic()
bytes_sent.append({"byte_index": 0, "val": golden_bytes[0], "t": t_send_0})

# Launch parallel client immediately after byte 0
t_done = None
par_rc = -1
par_json = {}

def run_parallel():
    global t_done, par_rc, par_json
    psock = None
    try:
        psock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        psock.connect(sock_path)
        p_req = encode_request(
            op="DISCOVER",
            job_id="job-s1-parallel",
            tenant="",
            bucket_instance_id=bid,
            bucket_name=b,
            storage_key_K=k,
        )
        psock.sendall(p_req)
        resp_buf = bytearray()
        while len(resp_buf) < 12:
            chunk = psock.recv(12 - len(resp_buf))
            if not chunk:
                break
            resp_buf.extend(chunk)
        if len(resp_buf) == 12:
            plen = struct.unpack(">I", resp_buf[8:12])[0]
            target_len = 12 + plen
            while len(resp_buf) < target_len:
                chunk = psock.recv(target_len - len(resp_buf))
                if not chunk:
                    break
                resp_buf.extend(chunk)
        t_done = time.monotonic()

        raw_resp = bytes(resp_buf)
        with open(os.path.join(evidence_dir, "s1_parallel_response.hex"), "w") as f:
            f.write(raw_resp.hex() + "\n")

        par_json = decode_response(raw_resp)
        with open(os.path.join(evidence_dir, "s1_parallel_decoded.json"), "w") as f:
            json.dump(par_json, f, indent=2)
        par_rc = 0
    except Exception as e:
        sys.stderr.write(f"Parallel client error: {e}\n")
        t_done = time.monotonic()
        par_rc = 1
    finally:
        if psock:
            try:
                psock.close()
            except Exception:
                pass

th = threading.Thread(target=run_parallel)
th.start()

# Drip remaining bytes slowly (1 byte every 150ms) to trigger 1000ms read timeout
t_eof = None
try:
    for idx, b_byte in enumerate(golden_bytes[1:], start=1):
        time.sleep(0.15)
        sent = s.send(bytes([b_byte]))
        t_now = time.monotonic()
        if sent == 0:
            t_eof = t_now
            break
        bytes_sent.append({"byte_index": idx, "val": b_byte, "t": t_now})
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

out_record = {
    "t_connect": t_connect,
    "t_send_0": t_send_0,
    "t_eof": t_eof,
    "t_done": t_done,
    "eof_duration": t_eof - t_connect,
    "bytes_sent": bytes_sent,
    "parallel_rc": par_rc,
    "parallel_outcome": par_json.get("outcome_name", par_json.get("outcome", ""))
}
with open(evidence_dir + "/s1_record.json", "w") as f:
    json.dump(out_record, f, indent=2)

print(json.dumps(out_record))
EOF

  local py_pid=""
  python3 "$py_script" "$sock_path" "$b" "$bid" "$k" "$CLI_BIN" "$CURRENT_CASE_DIR" "$SCRIPT_DIR" > "$CURRENT_CASE_DIR/s1_out.json" &
  py_pid=$!
  register_bg_pid "$py_pid"

  local py_rc=0
  wait "$py_pid" 2>/dev/null || py_rc=$?
  unregister_bg_pid "$py_pid"

  if [ "$py_rc" -ne 0 ]; then
    case_error "s1_client_failed"
    return 1
  fi

  local rec="$CURRENT_CASE_DIR/s1_record.json"
  if [ ! -f "$rec" ]; then
    case_error "s1_record_missing"
    return 1
  fi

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
  inv_out="$(cat "${CURRENT_DAEMON_INV_DIR:-$CURRENT_CASE_DIR/daemon/01-main}/stdout" 2>/dev/null || cat "$CURRENT_CASE_DIR/daemon.stdout" 2>/dev/null || true)"
  local last_m
  last_m="$(grep '"event":"metrics"' <<< "$inv_out" | tail -n1 || true)"
  local timed_out=0
  if [ -n "$last_m" ]; then
    timed_out="$(echo "$last_m" | jq -r '.requests_timed_out // 0' 2>/dev/null || echo 0)"
  fi
  assert_eq "s1_delta_requests_timed_out" "$timed_out" "1" "metrics"
}
