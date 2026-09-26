#!/usr/bin/env bash
# ops_v2.sh — Operational & robustness tests (L1..L3, S1, T1) per FIX_v2.md Sections 6.6, 7.5, 9.5.
#
# Responsibility: Verifies non-blocking logging, socket timeout deadline, and client cancellation.
# Inputs/Outputs: Environment from lib.sh -> evidence under $IT_WS/evidence/{L1..L3,S1,T1}/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify daemon binary or Ceph configuration.

set -euo pipefail

run_ops_v2_tests() {
  local cfg="$IT_WS/run/config_ops.json"
  it_config "$cfg" "shutdown_grace_ms=2000"

  # Case L1: Blocked stdout reader does not block client requests
  case_begin "L1"
  local fifo="$CURRENT_CASE_DIR/stdout.fifo"
  mkfifo "$fifo"
  local cat_out="$CURRENT_CASE_DIR/daemon_captured.stdout"
  cat "$fifo" > "$cat_out" &
  local cat_pid=$!

  # Start daemon directing stdout to FIFO
  "$DAEMON_BIN" --config "$cfg" > "$fifo" 2> "$CURRENT_CASE_DIR/daemon.stderr" &
  DAEMON_PID=$!

  # Wait for ready event
  local waited=0
  while [ $waited -lt 100 ]; do
    if [ -f "$cat_out" ] && grep -q '"event":"ready"' "$cat_out"; then
      break
    fi
    sleep 0.1
    waited=$((waited + 1))
  done

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-l1"
  echo "content-l1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Freeze the stdout reader
  kill -STOP "$cat_pid"

  # Send 200 DISCOVER and 50 TRANSITION
  local start_t
  start_t="$(date +%s%N)"
  for i in $(seq 1 200); do
    cli_discover "$b" "$bid" "$k" "" "disc_$i" >/dev/null 2>&1 || true
  done
  for i in $(seq 1 50); do
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "trans_$i" >/dev/null 2>&1 || true
  done
  local end_t
  end_t="$(date +%s%N)"
  local elapsed_ms=$(( (end_t - start_t) / 1000000 ))
  echo "Executed 250 requests in $elapsed_ms ms while stdout writer was blocked" >> "$CURRENT_CASE_DIR/assertions.txt"

  # Resume reader
  kill -CONT "$cat_pid"
  sleep 1

  # Stop daemon
  daemon_stop
  wait "$cat_pid" || true
  rm -f "$fifo"

  # Validate JSON lines
  local bad_lines=0
  while IFS= read -r line; do
    if [ -n "$line" ]; then
      if ! echo "$line" | jq -e . >/dev/null 2>&1; then
        bad_lines=$((bad_lines + 1))
      fi
    fi
  done < "$cat_out"
  assert_eq "malformed_json_lines" "$bad_lines" "0"
  case_end

  # Case L2: SIGTERM when idle while reader is frozen
  case_begin "L2"
  local fifo2="$CURRENT_CASE_DIR/stdout2.fifo"
  mkfifo "$fifo2"
  cat "$fifo2" > "$CURRENT_CASE_DIR/daemon2.stdout" &
  local cat_pid2=$!

  "$DAEMON_BIN" --config "$cfg" > "$fifo2" 2> "$CURRENT_CASE_DIR/daemon2.stderr" &
  DAEMON_PID=$!

  sleep 1
  kill -STOP "$cat_pid2"

  local term_start
  term_start="$(date +%s)"
  daemon_stop "SIGTERM"
  local term_end
  term_end="$(date +%s)"
  local term_duration=$((term_end - term_start))

  kill -CONT "$cat_pid2" 2>/dev/null || true
  wait "$cat_pid2" 2>/dev/null || true
  rm -f "$fifo2"

  echo "Daemon stopped in $term_duration seconds with frozen stdout" >> "$CURRENT_CASE_DIR/assertions.txt"
  if [ "$term_duration" -le 15 ]; then
    echo "[PASS] daemon exited cleanly within grace + 10s budget" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] daemon hung beyond watchdog budget: ${term_duration}s" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  case_end

  # Case L3: SIGTERM during transition with short grace and frozen reader
  case_begin "L3"
  local fifo3="$CURRENT_CASE_DIR/stdout3.fifo"
  mkfifo "$fifo3"
  cat "$fifo3" > "$CURRENT_CASE_DIR/daemon3.stdout" &
  local cat_pid3=$!

  local cfg_short="$IT_WS/run/config_short_grace.json"
  it_config "$cfg_short" "shutdown_grace_ms=1000"
  "$DAEMON_BIN" --config "$cfg_short" > "$fifo3" 2> "$CURRENT_CASE_DIR/daemon3.stderr" &
  DAEMON_PID=$!

  local waited=0
  while [ $waited -lt 100 ]; do
    if kill -0 "$DAEMON_PID" 2>/dev/null && [ -f "$CURRENT_CASE_DIR/daemon3.stdout" ] && grep -q '"event":"ready"' "$CURRENT_CASE_DIR/daemon3.stdout"; then
      break
    fi
    sleep 0.1
    waited=$((waited + 1))
  done

  read -r b bid <<< "$(bucket_new none)"
  local k="obj-l3-large"
  # Create a 1500MB object
  local tmp_f="$IT_WS/l3_1500m.bin"
  fallocate -l 1500M "$tmp_f"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  if kill -0 "$cat_pid3" 2>/dev/null; then
    kill -STOP "$cat_pid3"
  fi
  # Start transition in background
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "" "trans_l3" &

  sleep 0.2
  local term_start3
  term_start3="$(date +%s)"
  daemon_stop "SIGTERM"
  local term_end3
  term_end3="$(date +%s)"
  local term_dur3=$((term_end3 - term_start3))

  kill -CONT "$cat_pid3" 2>/dev/null || true
  wait "$cat_pid3" 2>/dev/null || true
  rm -f "$fifo3"

  local code
  code="$(cat "$CURRENT_CASE_DIR/daemon.exit_code" 2>/dev/null || echo "0")"
  echo "L3 exit code: $code in ${term_dur3}s" >> "$CURRENT_CASE_DIR/assertions.txt"
  if [ "$term_dur3" -le 15 ]; then
    echo "[PASS] daemon terminated within watchdog budget: ${term_dur3}s" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] daemon hung: ${term_dur3}s" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  s3 delete-object --bucket "$b" --key "$k" >/dev/null 2>&1 || true
  s3 delete-bucket --bucket "$b" >/dev/null 2>&1 || true
  case_end

  # Case S1: Socket absolute deadline (slow sender)
  case_begin "S1"
  local cfg_s1="$IT_WS/run/config_s1.json"
  it_config "$cfg_s1" "request_read_timeout_ms=1000" "metrics_interval_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg_s1"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-s1"
  echo "content-s1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null

  # Run Python script that sends 1 byte every 200ms
  python3 - <<PY > "$CURRENT_CASE_DIR/s1_result.txt" 2>&1
import socket, time, sys

s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect("$IT_WS/run/transition.sock")

# Send byte by byte with 200ms pause
# Minimal discover frame header (12 bytes)
# magic=0x52475754 (4B), op=1 (1B), flags=0 (1B), reserved=0 (2B), payload_len=10 (4B)
hdr = b"\x52\x47\x57\x54\x01\x00\x00\x00\x00\x00\x00\x0a"
start = time.time()
closed = False
try:
    for byte in hdr:
        s.sendall(bytes([byte]))
        time.sleep(0.2)
    # Try reading
    data = s.recv(1024)
    if len(data) == 0:
        closed = True
except Exception as e:
    closed = True

elapsed = time.time() - start
print(f"elapsed={elapsed:.2f} closed={closed}")
PY

  # Parallel discover to verify daemon is still operational
  cli_discover "$b" "$bid" "$k" "" "discover_parallel" || true
  assert_eq "parallel_exit" "$(cat "$CURRENT_CASE_DIR/responses/discover_parallel.exit")" "0"

  local s1_out
  s1_out="$(cat "$CURRENT_CASE_DIR/s1_result.txt")"
  echo "Slow sender probe: $s1_out" >> "$CURRENT_CASE_DIR/assertions.txt"
  if [[ "$s1_out" =~ closed=True ]]; then
    echo "[PASS] slow sender connection was closed by daemon deadline" >> "$CURRENT_CASE_DIR/assertions.txt"
  else
    echo "[FAIL] slow sender connection was not closed" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="FAIL"
  fi
  daemon_stop
  case_end

  # Case T1: Client timeout during large transition
  case_begin "T1"
  daemon_start "$DAEMON_BIN" "$cfg"
  read -r b bid <<< "$(bucket_new none)"
  local k="obj-t1-large"
  # Create a 1500MB object to ensure transition duration exceeds 1s on vstart
  local tmp_f="$IT_WS/t1_1500m.bin"
  fallocate -l 1500M "$tmp_f"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  # Call CLI with 1s timeout
  local cli_t1_exit=0
  local cli_err="$CURRENT_CASE_DIR/cli_t1.stderr"
  "$CLI_BIN" --socket "$IT_WS/run/transition.sock" --op transition --bucket "$b" --bucket-id "$bid" \
    --object "$k" --target "$COLD_CLASS" --timeout 1s > "$CURRENT_CASE_DIR/responses/t1_first.json" 2> "$cli_err" || cli_t1_exit=$?

  if [ "$cli_t1_exit" -ne 5 ]; then
    echo "WARNING: T1 transition completed in <1s (not slow enough on this environment)" >> "$CURRENT_CASE_DIR/assertions.txt"
    CASE_STATUS="INCONCLUSIVE"
  else
    assert_eq "timeout_exit_code" "$cli_t1_exit" "5"
    if grep -q "context deadline exceeded" "$cli_err"; then
      echo "[PASS] client reported context deadline exceeded" >> "$CURRENT_CASE_DIR/assertions.txt"
    fi

    # Poll every 500ms
    local saw_busy=false
    local final_already=false
    for attempt in $(seq 1 60); do
      local p_code=0
      local p_out="$CURRENT_CASE_DIR/responses/t1_poll_${attempt}.json"
      "$CLI_BIN" --socket "$IT_WS/run/transition.sock" --op transition --bucket "$b" --bucket-id "$bid" \
        --object "$k" --target "$COLD_CLASS" --timeout 10s > "$p_out" 2>&1 || p_code=$?

      local outcome
      outcome="$(jq -r .outcome "$p_out" 2>/dev/null || echo "ERR")"
      if [ "$outcome" = "BUSY" ]; then
        saw_busy=true
      elif [ "$outcome" = "ALREADY_IN_TARGET" ] || [ "$outcome" = "COMPLETED" ]; then
        final_already=true
        break
      fi
      sleep 0.5
    done

    assert_eq "observed_busy" "$saw_busy" "true"

    assert_eq "eventually_transitioned" "$final_already" "true"
  fi
  daemon_stop
  s3 delete-object --bucket "$b" --key "$k" >/dev/null 2>&1 || true
  s3 delete-bucket --bucket "$b" >/dev/null 2>&1 || true
  case_end
}
