#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# selftest_cases.sh — Stub cases for runner and harness self-validation per FIX_v5 §6.7.
#
# Responsibility: Provides simulated test cases exercising pass, fail, error,
# signal, timeout, background PID management, bucket cleanup, and regression probes.
# Inputs/Outputs: Called by run.sh under IT_SELFTEST=1 -> outputs to $CURRENT_CASE_DIR.
# Ownership: Integration harness self-test suite.
# What it does NOT do: Does not make Ceph or S3 calls.

set -euo pipefail

SELFTEST_CASES=(
  SELF_PASS
  SELF_FAIL
  SELF_INCONCLUSIVE
  SELF_ERROR
  SELF_NOSTATUS
  SELF_SIGNAL
  SELF_BG
  SELF_BUCKET_FAIL
  SELF_BUCKET_PASS
  SELF_LOG
  SELF_LOCK
  SELF_SETUP_FAIL
  SELF_ABSENT_ERR
  SELF_FIELD_MISSING
  SELF_CLEANUP_FAIL
  SELF_SEQ
  SELF_DAEMON_RESTART
  SELF_CHILD
  SELF_LARGE_ERR
  SELF_LARGE_OK
  SELF_ASYNC_TIMING
  SELF_F20_NODROP
  SELF_L3_FIXTURE
  SELF_CLEANUP_BOUNDED
  SELF_H8B
)

case_SELF_PASS() {
  record_assertion "PASS" "self_test" "1" "1" "selftest"
}

case_SELF_FAIL() {
  record_assertion "FAIL" "self_test" "0" "1" "selftest"
}

case_SELF_INCONCLUSIVE() {
  mark_inconclusive "simulated inconclusive"
}

case_SELF_ERROR() {
  false
  record_assertion "PASS" "unreachable_after_error" "1" "1" "selftest"
}

case_SELF_NOSTATUS() {
  # Returns 0 without recording any assertions
  :
}

case_SELF_SIGNAL() {
  sleep 300 &
  local bg_pid=$!
  register_bg_pid "$bg_pid"
  echo "$bg_pid" > "$CURRENT_CASE_DIR/sleep.pid"

  if [ -n "${IT_RUNNER_PID:-}" ]; then
    kill -TERM "$IT_RUNNER_PID"
  fi
  sleep 2
  record_assertion "PASS" "unreachable_after_signal" "1" "1" "selftest"
}

case_SELF_BG() {
  sleep 300 &
  local bg1=$!
  register_bg_pid "$bg1"
  echo "$bg1" >> "$CURRENT_CASE_DIR/bg.pids"

  sleep 300 &
  local bg2=$!
  register_bg_pid "$bg2"
  kill -STOP "$bg2"
  register_stopped_pid "$bg2"
  echo "$bg2" >> "$CURRENT_CASE_DIR/bg.pids"

  false
}

case_SELF_BUCKET_FAIL() {
  register_owned_bucket "b-fail"
  record_assertion "FAIL" "bucket_fail_test" "0" "1" "selftest"
}

case_SELF_BUCKET_PASS() {
  register_owned_bucket "b-pass"
  record_assertion "PASS" "bucket_pass_test" "1" "1" "selftest"
}

case_SELF_LOG() {
  local out_file="$CURRENT_CASE_DIR/daemon.stdout"
  (
    sleep 1
    echo '{"event":"transition","job_id":"job_selftest_log","decision":"row5"}' >> "$out_file"
  ) &
  register_bg_pid $!

  assert_decision "job_selftest_log" "row5" "$out_file"
}

case_SELF_LOCK() {
  local mock_daemon="${IT_MOCK_DAEMON:-sleep}"
  daemon_start "$mock_daemon" "/dev/null"
}

case_SELF_SETUP_FAIL() {
  local m_b m_bid
  bucket_new none m_b m_bid
}

case_SELF_ABSENT_ERR() {
  assert_s3_absent "stub_bucket" "stub_key"
}

case_SELF_FIELD_MISSING() {
  local resp_dir="$CURRENT_CASE_DIR/responses"
  mkdir -p "$resp_dir"
  echo '{"outcome":"ALREADY_IN_TARGET","error_code":0}' > "$resp_dir/main.json"
  assert_response "$resp_dir/main.json" "id_tag=0"
}

case_SELF_CLEANUP_FAIL() {
  register_owned_bucket "b-cleanfail"
  record_assertion "PASS" "cleanup_probe" "1" "1" "selftest"
}

case_SELF_SEQ() {
  ( s3 head-object --bucket b --key k1 ) &
  local p1=$!
  ( s3 head-object --bucket b --key k2 ) &
  local p2=$!
  local v3 v4
  v3="$(s3 head-object --bucket b --key k3)"
  v4="$(s3 head-object --bucket b --key k4)"
  wait "$p1" "$p2"
  record_assertion "PASS" "seq_test" "1" "1" "selftest"
}

case_SELF_DAEMON_RESTART() {
  local mock_daemon="${IT_MOCK_DAEMON:-sleep}"
  daemon_start --label "main" "$mock_daemon" "/dev/null"
  touch "$CURRENT_CASE_DIR/daemon/01-main/marker"
  daemon_stop
  daemon_start --label "main" "$mock_daemon" "/dev/null"
  daemon_stop
  if [ -d "$CURRENT_CASE_DIR/daemon/01-main" ] && [ -d "$CURRENT_CASE_DIR/daemon/02-main" ] && [ -f "$CURRENT_CASE_DIR/daemon/01-main/marker" ]; then
    record_assertion "PASS" "daemon_restart" "1" "1" "selftest"
  else
    record_assertion "FAIL" "daemon_restart" "0" "1" "selftest"
  fi
}

case_SELF_CHILD() {
  child_worker() {
    sleep 300
  }
  child_worker &
  local worker_pid=$!
  register_bg_pid "$worker_pid"
  sleep 0.1
  local child_sleep_pid
  child_sleep_pid="$(pgrep -P "$worker_pid" | head -n1 || true)"
  if [ -n "$child_sleep_pid" ]; then
    echo "$child_sleep_pid" > "$CURRENT_CASE_DIR/child.pid"
  fi
  false
}

case_SELF_LARGE_ERR() {
  local sz="" dur=""
  local prep_rc=0
  large_object_prepare sz dur || prep_rc=$?
  if [ $prep_rc -eq 3 ]; then
    mark_inconclusive "copy_under_5s"
    return 0
  elif [ $prep_rc -ne 0 ]; then
    case_error "large_object_measure_failed"
    return 1
  fi
  record_assertion "PASS" "large_err_should_not_reach" "0" "1" "selftest"
}

case_SELF_LARGE_OK() {
  local sz="" dur=""
  local prep_rc=0
  large_object_prepare sz dur || prep_rc=$?
  if [ $prep_rc -eq 3 ]; then
    mark_inconclusive "copy_under_5s"
    return 0
  elif [ $prep_rc -ne 0 ]; then
    case_error "large_object_measure_failed"
    return 1
  fi
  if [ "$sz" != "512" ]; then
    record_assertion "FAIL" "large_object_selected_512" "$sz" "512" "selftest"
    return 1
  fi
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "metrics_interval_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg" "main"
  daemon_stop
  record_assertion "PASS" "large_object_ok" "1" "1" "selftest"
}

case_SELF_CLEANUP_BOUNDED() {
  register_owned_bucket "b-retained-hang"
  local mock_daemon="${IT_MOCK_DAEMON:-sleep}"
  local cfg1="$CURRENT_CASE_DIR/config1.json"
  echo '{"shutdown_grace_ms": 100}' > "$cfg1"
  daemon_start --label "first" "$mock_daemon" "$cfg1"
  daemon_stop

  local cfg2="$CURRENT_CASE_DIR/config2.json"
  echo '{"shutdown_grace_ms": 500}' > "$cfg2"
  daemon_start --label "second" "$mock_daemon" "$cfg2"
  # Daemon second is left running so runner cleanup_case must stop it
}

case_SELF_ASYNC_TIMING() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "metrics_interval_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg" "main"

  local pid_main=""
  cli_transition_async "b-stub" "bid-stub" "k-stub" "COLD" "" "" "main" pid_main

  poll_copy_in_progress "main" 2000000000

  wait "$pid_main" 2>/dev/null || true
  unregister_bg_pid "$pid_main"

  timing_record_action "sigterm"

  local ov_rc=0
  verify_copy_overlap "main" || ov_rc=$?
  daemon_stop
  if [ $ov_rc -eq 3 ]; then
    return 0
  fi
  return $ov_rc
}

case_SELF_F20_NODROP() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=1000" "metrics_interval_ms=1000"
  daemon_start "$DAEMON_BIN" "$cfg" "main"

  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  echo '{"event":"metrics","log_records_dropped":0,"busy_workers":0,"inflight":0}' >> "$inv_dir/stdout"

  daemon_stop

  local main_stdout="$inv_dir/stdout"
  local forced_seen=0
  if [ -f "$main_stdout" ] && grep -q '"shutdown_forced"' "$main_stdout" 2>/dev/null; then
    forced_seen=1
  else
    local max_dropped=0
    max_dropped="$(jq -s '[.[] | select(.event == "metrics") | .log_records_dropped // 0] | max // 0' "$main_stdout" 2>/dev/null || echo 0)"
    if [ "$max_dropped" -gt 0 ]; then
      forced_seen=1
    fi
  fi

  if [ $forced_seen -eq 1 ]; then
    record_assertion "PASS" "shutdown_forced_or_dropped" "logged" "logged" "$main_stdout"
  else
    record_assertion "FAIL" "shutdown_forced_or_dropped" "missing" "logged" "$main_stdout"
  fi
}

case_SELF_L3_FIXTURE() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg" "shutdown_grace_ms=1000"
  daemon_start --stdout-fifo "$DAEMON_BIN" "$cfg" "main"

  local inv_dir
  inv_dir="$(cat "$(case_run_dir)/last_inv_dir")"
  local reader_pid
  reader_pid="$(cat "$inv_dir/fifo_reader.pid")"
  local fifo_path="$inv_dir/stdout.fifo"

  # Stop reader when FIFO is empty (no writes were made to pipe)
  kill -STOP "$reader_pid"
  register_stopped_pid "$reader_pid"

  # Check wchan - stub daemon sleep loop won't be blocked in pipe_write
  local wchan_file="$CURRENT_CASE_DIR/wchan_tasks.txt"
  : > "$wchan_file"
  for sf in /proc/"$DAEMON_PID"/task/*/wchan; do
    [ -f "$sf" ] || continue
    cat "$sf" >> "$wchan_file"
    echo "" >> "$wchan_file"
  done

  local blocked_proven=0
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
  if [ "$fionread" -ge 65536 ]; then
    blocked_proven=1
  fi

  if [ $blocked_proven -ne 1 ]; then
    kill -CONT "$reader_pid" 2>/dev/null || true
    unregister_stopped_pid "$reader_pid"
    mark_inconclusive "writer_not_blocked"
    daemon_stop
    return 0
  fi

  record_assertion "PASS" "l3_fixture" "blocked" "blocked" "$wchan_file"
  daemon_stop
}

case_SELF_H8B() {
  source "$SCRIPT_DIR/cases/gc_races.sh"
  case_H8b
}
