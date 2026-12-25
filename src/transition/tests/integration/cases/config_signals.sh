#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# config_signals.sh — Configuration overrides and signal tests per FIX_v4 §7.1.
#
# Responsibility: Tests hostile ceph.conf overrides (C1, C2) and process signal mask (G1).
# Inputs/Outputs: Uses vstart cluster -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify global Ceph configuration.

set -euo pipefail

case_C1() {
  local c1_run_dir="$(case_run_dir)/c1"
  mkdir -p "$c1_run_dir/log"

  # Hostile ceph.conf copy with [client.<DAEMON_ID>] overrides under case_run_dir
  local hostile_conf="$c1_run_dir/ceph.conf"
  cp "$CEPH_CONF" "$hostile_conf"

  local c1_ev_dir="$CURRENT_CASE_DIR/c1"
  mkdir -p "$c1_ev_dir"
  cat <<EOF > "$c1_ev_dir/client-section.conf"

[${DAEMON_ID}]
log_to_file = true
log_file = $c1_run_dir/log/daemon.log
log_to_stderr = false
err_to_stderr = false
rgw_cache_enabled = true
rados_osd_op_timeout = 30
rados_mon_op_timeout = 30
EOF
  cat "$c1_ev_dir/client-section.conf" >> "$hostile_conf"

  local cfg="$CURRENT_CASE_DIR/config_c1.json"
  it_config "$cfg" \
    ceph_conf="$hostile_conf" \
    rados_osd_op_timeout_seconds=0 \
    rados_mon_op_timeout_seconds=0

  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-c1"
  echo "content-c1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1_md5
  c1_md5="$(md5_of "$b" "$k")"
  echo "c1 $c1_md5" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="DISCOVERED" error_code=0 present=1 id_tag=1 current=1 storage_class="STANDARD"

  # Verify effective ceph config in stderr
  local err_file="$CURRENT_CASE_DIR/daemon.stderr"
  local eff_line=""
  eff_line="$(grep 'effective ceph config' "$err_file" 2>/dev/null || true)"
  if [ -n "$eff_line" ]; then
    record_assertion "PASS" "effective_config_logged" "logged" "logged" "$err_file"
  else
    record_assertion "FAIL" "effective_config_logged" "missing" "logged" "$err_file"
  fi

  local match_cfg=1
  for opt in "rgw_cache_enabled=false" "log_to_stderr=true" "err_to_stderr=true" "log_to_file=false" "log_file=" "rados_osd_op_timeout=0" "rados_mon_op_timeout=0"; do
    if ! echo "$eff_line" | grep -q -- "$opt"; then
      match_cfg=0
      echo "Missing opt in effective config: $opt" >> "$CURRENT_CASE_DIR/assertions.txt"
    fi
  done
  if [ $match_cfg -eq 1 ]; then
    record_assertion "PASS" "effective_config_options" "matched" "matched" "$err_file"
  else
    record_assertion "FAIL" "effective_config_options" "mismatch" "matched" "$err_file"
  fi

  # Query admin socket config get for all 7 options per §7.6
  local asok="$(case_run_dir)/transition.asok"
  if [ ! -S "$asok" ]; then
    record_assertion "FAIL" "asok_exists" "missing" "exists" "$asok"
  else
    record_assertion "PASS" "asok_exists" "exists" "exists" "$asok"
    if [ -x "${CEPH_BIN:-/usr/bin}/ceph" ]; then
      local asok_cache asok_log_stderr asok_err_stderr asok_log_file_bool asok_log_file asok_osd asok_mon
      asok_cache="$(ceph_tool --admin-daemon "$asok" config get rgw_cache_enabled 2>/dev/null | jq -r '.rgw_cache_enabled // empty')"
      assert_eq "asok_rgw_cache_enabled" "$asok_cache" "false"

      asok_log_stderr="$(ceph_tool --admin-daemon "$asok" config get log_to_stderr 2>/dev/null | jq -r '.log_to_stderr // empty')"
      assert_eq "asok_log_to_stderr" "$asok_log_stderr" "true"

      asok_err_stderr="$(ceph_tool --admin-daemon "$asok" config get err_to_stderr 2>/dev/null | jq -r '.err_to_stderr // empty')"
      assert_eq "asok_err_to_stderr" "$asok_err_stderr" "true"

      asok_log_file_bool="$(ceph_tool --admin-daemon "$asok" config get log_to_file 2>/dev/null | jq -r '.log_to_file // empty')"
      assert_eq "asok_log_to_file" "$asok_log_file_bool" "false"

      asok_log_file="$(ceph_tool --admin-daemon "$asok" config get log_file 2>/dev/null | jq -r '.log_file // empty')"
      assert_eq "asok_log_file" "$asok_log_file" ""

      asok_osd="$(ceph_tool --admin-daemon "$asok" config get rados_osd_op_timeout 2>/dev/null | jq -r '.rados_osd_op_timeout // empty')"
      assert_eq "asok_rados_osd_op_timeout" "${asok_osd%%.*}" "0"

      asok_mon="$(ceph_tool --admin-daemon "$asok" config get rados_mon_op_timeout 2>/dev/null | jq -r '.rados_mon_op_timeout // empty')"
      assert_eq "asok_rados_mon_op_timeout" "${asok_mon%%.*}" "0"
    else
      record_assertion "FAIL" "asok_query" "ceph_bin_unavailable" "ceph_bin_available" "$asok"
    fi
  fi

  # Verify no log file created in $c1_run_dir/log
  local log_cnt
  log_cnt="$(find "$c1_run_dir/log" -type f | wc -l)"
  if [ "$log_cnt" -eq 0 ]; then
    record_assertion "PASS" "no_log_file" "0" "0" "$c1_run_dir/log"
  else
    record_assertion "FAIL" "no_log_file" "$log_cnt" "0" "$c1_run_dir/log"
  fi

  daemon_stop
}

case_C2() {
  local c2_run_dir="$(case_run_dir)/c2"
  mkdir -p "$c2_run_dir/log"

  local hostile_conf="$c2_run_dir/ceph.conf"
  cp "$CEPH_CONF" "$hostile_conf"

  local c2_ev_dir="$CURRENT_CASE_DIR/c2"
  mkdir -p "$c2_ev_dir"
  cat <<EOF > "$c2_ev_dir/client-section.conf"

[${DAEMON_ID}]
log_to_file = true
log_file = $c2_run_dir/log/daemon.log
log_to_stderr = false
err_to_stderr = false
rgw_cache_enabled = true
rados_osd_op_timeout = 30
rados_mon_op_timeout = 30
EOF
  cat "$c2_ev_dir/client-section.conf" >> "$hostile_conf"

  local cfg="$CURRENT_CASE_DIR/config_c2.json"
  it_config "$cfg" \
    ceph_conf="$hostile_conf" \
    rados_osd_op_timeout_seconds=7 \
    rados_mon_op_timeout_seconds=9

  daemon_start "$DAEMON_BIN" "$cfg"

  local err_file="$CURRENT_CASE_DIR/daemon.stderr"
  local eff_line=""
  eff_line="$(grep 'effective ceph config' "$err_file" 2>/dev/null || true)"
  local match_c2=1
  for opt in "rgw_cache_enabled=false" "log_to_stderr=true" "err_to_stderr=true" "log_to_file=false" "log_file=" "rados_osd_op_timeout=7" "rados_mon_op_timeout=9"; do
    if ! echo "$eff_line" | grep -q -- "$opt"; then
      match_c2=0
      echo "Missing opt in C2 effective config: $opt" >> "$CURRENT_CASE_DIR/assertions.txt"
    fi
  done
  if [ $match_c2 -eq 1 ]; then
    record_assertion "PASS" "c2_effective_config" "matched" "matched" "$err_file"
  else
    record_assertion "FAIL" "c2_effective_config" "mismatch" "matched" "$err_file"
  fi

  local asok="$(case_run_dir)/transition.asok"
  if [ ! -S "$asok" ]; then
    record_assertion "FAIL" "asok_c2_exists" "missing" "exists" "$asok"
  else
    record_assertion "PASS" "asok_c2_exists" "exists" "exists" "$asok"
    if [ -x "${CEPH_BIN:-/usr/bin}/ceph" ]; then
      local asok_cache asok_log_stderr asok_err_stderr asok_log_file_bool asok_log_file asok_osd asok_mon
      asok_cache="$(ceph_tool --admin-daemon "$asok" config get rgw_cache_enabled 2>/dev/null | jq -r '.rgw_cache_enabled // empty')"
      assert_eq "asok_c2_rgw_cache_enabled" "$asok_cache" "false"

      asok_log_stderr="$(ceph_tool --admin-daemon "$asok" config get log_to_stderr 2>/dev/null | jq -r '.log_to_stderr // empty')"
      assert_eq "asok_c2_log_to_stderr" "$asok_log_stderr" "true"

      asok_err_stderr="$(ceph_tool --admin-daemon "$asok" config get err_to_stderr 2>/dev/null | jq -r '.err_to_stderr // empty')"
      assert_eq "asok_c2_err_to_stderr" "$asok_err_stderr" "true"

      asok_log_file_bool="$(ceph_tool --admin-daemon "$asok" config get log_to_file 2>/dev/null | jq -r '.log_to_file // empty')"
      assert_eq "asok_c2_log_to_file" "$asok_log_file_bool" "false"

      asok_log_file="$(ceph_tool --admin-daemon "$asok" config get log_file 2>/dev/null | jq -r '.log_file // empty')"
      assert_eq "asok_c2_log_file" "$asok_log_file" ""

      asok_osd="$(ceph_tool --admin-daemon "$asok" config get rados_osd_op_timeout 2>/dev/null | jq -r '.rados_osd_op_timeout // empty')"
      assert_eq "asok_c2_rados_osd_op_timeout" "${asok_osd%%.*}" "7"

      asok_mon="$(ceph_tool --admin-daemon "$asok" config get rados_mon_op_timeout 2>/dev/null | jq -r '.rados_mon_op_timeout // empty')"
      assert_eq "asok_c2_rados_mon_op_timeout" "${asok_mon%%.*}" "9"
    else
      record_assertion "FAIL" "asok_c2_query" "ceph_bin_unavailable" "ceph_bin_available" "$asok"
    fi
  fi

  # Verify no log file created in $c2_run_dir/log
  local log_cnt_c2
  log_cnt_c2="$(find "$c2_run_dir/log" -type f | wc -l)"
  if [ "$log_cnt_c2" -eq 0 ]; then
    record_assertion "PASS" "c2_no_log_file" "0" "0" "$c2_run_dir/log"
  else
    record_assertion "FAIL" "c2_no_log_file" "$log_cnt_c2" "0" "$c2_run_dir/log"
  fi

  daemon_stop
}

case_G1() {
  local cfg="$CURRENT_CASE_DIR/config_g1.json"
  it_config "$cfg"

  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-g1"
  echo "content-g1" | s3 put-object --bucket "$b" --key "$k" --body /dev/stdin >/dev/null
  local c1_md5
  c1_md5="$(md5_of "$b" "$k")"
  echo "c1 $c1_md5" > "$CURRENT_CASE_DIR/md5.txt"

  # Read SigBlk of every task in /proc/<pid>/task/*/status per FIX_v5 §7.7
  local sigmask_file="$CURRENT_CASE_DIR/sigmask.txt"
  : > "$sigmask_file"
  local dpid="$DAEMON_PID"
  local all_nonmain_masked=1
  local task_count=0
  local nonmain_count=0

  # Record wchan of main thread
  local main_wchan=""
  main_wchan="$(cat /proc/"$dpid"/task/"$dpid"/wchan 2>/dev/null || cat /proc/"$dpid"/wchan 2>/dev/null || echo "unknown")"
  echo "main_tid=$dpid wchan=$main_wchan" > "$CURRENT_CASE_DIR/wchan_main.txt"

  for status_file in /proc/"$dpid"/task/*/status; do
    [ -f "$status_file" ] || continue
    task_count=$((task_count + 1))
    local tid
    tid="$(basename "$(dirname "$status_file")")"
    local blk
    blk="$(grep '^SigBlk:' "$status_file" | awk '{print $2}')"
    echo "$tid $blk" >> "$sigmask_file"

    if [ "$tid" = "$dpid" ]; then
      # Main thread in sigwait is exempt from bit 1/2/15 per FIX_v5 §7.7
      continue
    fi

    nonmain_count=$((nonmain_count + 1))
    local blk_dec
    blk_dec="$((16#$blk))"
    # SIGHUP=1 (0x1), SIGINT=2 (0x2), SIGTERM=15 (0x4000) -> 0x4003 (16387)
    if [ $((blk_dec & 0x4003)) -ne 16387 ]; then
      all_nonmain_masked=0
      echo "Non-main thread $tid missing 0x4003 mask: SigBlk=$blk" >> "$CURRENT_CASE_DIR/assertions.txt"
    fi
  done

  if [ "$task_count" -ge 2 ] && [ "$nonmain_count" -ge 1 ] && [ $all_nonmain_masked -eq 1 ]; then
    record_assertion "PASS" "all_tasks_sigblk_masked" "masked_0x4003" "masked_0x4003" "$sigmask_file"
  else
    record_assertion "FAIL" "all_tasks_sigblk_masked" "tasks=$task_count,nonmain=$nonmain_count,all_masked=$all_nonmain_masked" "masked_0x4003" "$sigmask_file"
  fi

  # Send SIGHUP -> daemon remains alive and logs 'SIGHUP ignored' to stderr
  kill -HUP "$dpid"
  sleep 0.1
  if kill -0 "$dpid" 2>/dev/null; then
    record_assertion "PASS" "sighup_ignored" "alive" "alive" "proc"
  else
    record_assertion "FAIL" "sighup_ignored" "died" "alive" "proc"
  fi

  local g1_err="$CURRENT_CASE_DIR/daemon.stderr"
  if grep -q "SIGHUP ignored" "$g1_err" 2>/dev/null; then
    record_assertion "PASS" "sighup_logged" "logged" "logged" "$g1_err"
  else
    record_assertion "FAIL" "sighup_logged" "missing" "SIGHUP ignored" "$g1_err"
  fi

  # DISCOVER succeeds
  cli_discover "$b" "$bid" "$k" "" "main"
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="DISCOVERED" error_code=0 present=1 id_tag=1 current=1 storage_class="STANDARD"

  local inv_id="${CURRENT_DAEMON_INV_ID:-01-main}"
  daemon_stop SIGTERM
  local exit_code=""
  exit_code="$(daemon_exit_code "$inv_id")" || case_error "daemon_exit_code_missing"
  assert_cli_exit "$exit_code" "0"

  local stdout_file="$CURRENT_CASE_DIR/daemon.stdout"
  if grep -q '"shutdown_clean"' "$stdout_file" 2>/dev/null; then
    record_assertion "PASS" "shutdown_clean_logged" "logged" "logged" "$stdout_file"
  else
    record_assertion "FAIL" "shutdown_clean_logged" "missing" "logged" "$stdout_file"
  fi

  # Baseline v2 verification
  local v2_bin="${IT_WS:-/tmp}/rgw-tier-transitiond.v2"
  if [ ! -f "$v2_bin" ] || [ ! -x "$v2_bin" ]; then
    for cand in /tmp/transitiond-v4.*/bin/rgw-tier-transitiond.v2 /tmp/transitiond-v4.*/rgw-tier-transitiond.v2 /tmp/transitiond-v3.*/bin/rgw-tier-transitiond.v2 /tmp/transitiond-v3.*/rgw-tier-transitiond.v2; do
      if [ -x "$cand" ]; then
        cp "$cand" "$v2_bin"
        echo "$cand $(sha256sum "$cand" | awk '{print $1}')" >> "$CURRENT_CASE_DIR/assertions.txt"
        break
      fi
    done
  fi
  if [ -f "$v2_bin" ] && [ -x "$v2_bin" ]; then
    echo "Running G1 baseline check with v2 binary..." >> "$CURRENT_CASE_DIR/assertions.txt"
    local b_cfg="$CURRENT_CASE_DIR/config_baseline.json"
    it_config "$b_cfg"
    daemon_start "$v2_bin" "$b_cfg" "baseline"
    local b_dpid="$DAEMON_PID"
    local b_sigmask_file="$CURRENT_CASE_DIR/sigmask_baseline.txt"
    : > "$b_sigmask_file"
    for sf in /proc/"$b_dpid"/task/*/status; do
      [ -f "$sf" ] || continue
      local tid="$(basename "$(dirname "$sf")")"
      local blk="$(grep '^SigBlk:' "$sf" | awk '{print $2}')"
      echo "$tid $blk" >> "$b_sigmask_file"
    done
    daemon_stop SIGTERM
    record_assertion "PASS" "baseline_v2_sigmask_recorded" "recorded" "recorded" "$b_sigmask_file"
  else
    record_assertion "NOT_RUN" "baseline_v2" "missing_binary" "present" "$v2_bin"
  fi
}
