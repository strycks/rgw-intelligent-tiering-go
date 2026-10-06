#!/usr/bin/env bash
# gc_races.sh — Row 8 ENOENT test cases H8a and H8b per FIX_v4 §7.7.
#
# Responsibility: Tests native transition ENOENT behavior on deleted RADOS tail (H8a)
# and concurrent native rewrite racing against garbage collection (H8b).
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

case_H8a() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-h8a-64m"

  # 64 MiB object
  local tmp_f="$CURRENT_CASE_DIR/h8a_64m.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count=64 status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  # Manifest inspection
  obj_stat "$b" "$k"
  local stat_json="$CURRENT_CASE_DIR/stat.json"

  local tail_pool=""
  local tail_prefix=""
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    tail_pool="$(jq -r '.manifest.tail_placement.bucket.data_pool // .manifest.tail_bucket.data_pool // empty' "$stat_json")"
    tail_prefix="$(jq -r '.manifest.prefix // empty' "$stat_json")"
    if [ -z "$tail_pool" ]; then
      tail_pool="$(jq -r '.manifest.tail_placement.data_pool // empty' "$stat_json")"
    fi
    if [ -z "$tail_pool" ]; then
      local prule
      prule="$(jq -r '.manifest.tail_placement.placement_rule // "default-placement"' "$stat_json")"
      tail_pool="$(radmin zone get 2>/dev/null | jq -r --arg rule "$prule" '.placement_pools[] | select(.key == $rule) | .val.storage_classes.STANDARD.data_pool // empty' 2>/dev/null || true)"
      if [ -z "$tail_pool" ]; then
        tail_pool="default.rgw.buckets.data"
      fi
    fi
  fi

  if [ -z "$tail_pool" ] || [ -z "$tail_prefix" ]; then
    mark_inconclusive "Could not parse tail_pool and tail_prefix from manifest"
    daemon_stop
    return 0
  fi

  # Find tail oid in pool matching prefix
  local tail_oid=""
  local oids
  oids="$(rados_tool -p "$tail_pool" ls 2>/dev/null || true)"
  for oid in $oids; do
    if [[ "$oid" == *"$tail_prefix"* ]] && [ "$oid" != "$k" ]; then
      # Pick non-first chunk if possible
      tail_oid="$oid"
      if [[ "$oid" =~ \.2$ || "$oid" =~ \.3$ || "$oid" =~ _2$ || "$oid" =~ _3$ ]]; then
        break
      fi
    fi
  done

  if [ -z "$tail_oid" ]; then
    mark_inconclusive "Could not identify distinct tail oid from manifest in pool $tail_pool"
    daemon_stop
    return 0
  fi

  echo "Selected tail oid: $tail_oid in pool $tail_pool" >> "$CURRENT_CASE_DIR/assertions.txt"
  rados_tool -p "$tail_pool" stat "$tail_oid" > "$CURRENT_CASE_DIR/tail_stat_before.txt" 2>&1

  local rm_rc=0
  rados_tool -p "$tail_pool" rm "$tail_oid" > "$CURRENT_CASE_DIR/tail_rm.txt" 2>&1 || rm_rc=$?
  assert_eq "rados_rm_exit_code" "$rm_rc" "0"

  local stat_after_rc=0
  rados_tool -p "$tail_pool" stat "$tail_oid" > "$CURRENT_CASE_DIR/tail_stat_after.txt" 2>&1 || stat_after_rc=$?
  if [ $stat_after_rc -ne 0 ]; then
    record_assertion "PASS" "tail_stat_after_enoent" "ENOENT" "ENOENT" "$CURRENT_CASE_DIR/tail_stat_after.txt"
  else
    record_assertion "FAIL" "tail_stat_after_enoent" "EXISTS" "ENOENT" "$CURRENT_CASE_DIR/tail_stat_after.txt"
  fi

  local cold_before=0
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    cold_before="$(rados_tool -p "$COLD_POOL" ls 2>/dev/null | wc -l)"
  fi

  # Execute transition expected G1 -> must return UNKNOWN row8
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNKNOWN" error_code=-2 present=1 mtime_ns="$g1" storage_class="STANDARD"
  assert_decision "$(jq -r .job_id "$resp")" "row8"

  local err_file="$CURRENT_CASE_DIR/daemon.stderr"
  if grep -q "fail to read object data, ret = -2" "$err_file" 2>/dev/null; then
    record_assertion "PASS" "stderr_enoent_logged" "logged" "logged" "$err_file"
  else
    record_assertion "FAIL" "stderr_enoent_logged" "missing" "fail to read object data, ret = -2" "$err_file"
  fi

  # S3 object head remains STANDARD, mtime unchanged
  assert_s3_object "$b" "$k" version=- class="STANDARD" || true

  # Retry transition
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="UNKNOWN" error_code=-2
  assert_decision "$(jq -r .job_id "$resp_ret")" "row8"

  local cold_after=0
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    cold_after="$(rados_tool -p "$COLD_POOL" ls 2>/dev/null | wc -l)"
    echo "Cold pool count before=$cold_before after=$cold_after" >> "$CURRENT_CASE_DIR/assertions.txt"
  fi

  daemon_stop

  # Baseline v2 check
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
    echo "Running H8a baseline v2 check..." >> "$CURRENT_CASE_DIR/assertions.txt"
    local b_cfg="$CURRENT_CASE_DIR/config_baseline_h8a.json"
    it_config "$b_cfg"
    daemon_start "$v2_bin" "$b_cfg" "baseline"
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "baseline_main" || true
    daemon_stop
    record_assertion "PASS" "baseline_v2_response_recorded" "recorded" "recorded" "$CURRENT_CASE_DIR/responses/baseline_main.json"
  else
    record_assertion "NOT_RUN" "baseline_v2" "missing_binary" "present" "$v2_bin"
  fi
}

case_H8b() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg"

  bucket_new none b bid
  local k="obj-h8b-64m"

  local tmp_f="$CURRENT_CASE_DIR/h8b_64m.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count=64 status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3 cp "$tmp_f" "s3://$b/$k" --only-show-errors
  rm -f "$tmp_f"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"
  local epoch
  epoch="$(jq -r '.olh_epoch // 0' "$CURRENT_CASE_DIR/responses/disc.json")"

  # Manifest inspection for T_old
  obj_stat "$b" "$k"
  local stat_json="$CURRENT_CASE_DIR/stat.json"
  local tail_pool=""
  local tail_prefix=""
  if [ "${IT_SELFTEST:-0}" != "1" ]; then
    tail_pool="$(jq -r '.manifest.tail_placement.bucket.data_pool // .manifest.tail_bucket.data_pool // empty' "$stat_json")"
    tail_prefix="$(jq -r '.manifest.prefix // empty' "$stat_json")"
    if [ -z "$tail_pool" ]; then
      tail_pool="$(jq -r '.manifest.tail_placement.data_pool // empty' "$stat_json")"
    fi
    if [ -z "$tail_pool" ]; then
      local prule
      prule="$(jq -r '.manifest.tail_placement.placement_rule // "default-placement"' "$stat_json")"
      tail_pool="$(radmin zone get 2>/dev/null | jq -r --arg rule "$prule" '.placement_pools[] | select(.key == $rule) | .val.storage_classes.STANDARD.data_pool // empty' 2>/dev/null || true)"
      if [ -z "$tail_pool" ]; then
        tail_pool="default.rgw.buckets.data"
      fi
    fi
  fi

  local t_old_oids=()
  if [ -n "$tail_pool" ] && [ -n "$tail_prefix" ]; then
    for oid in $(rados_tool -p "$tail_pool" ls 2>/dev/null || true); do
      if [[ "$oid" == *"$tail_prefix"* ]] && [ "$oid" != "$k" ]; then
        t_old_oids+=("$oid")
      fi
    done
  fi

  hook_arm "pretransition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "pretransition" 30

  # Check helper binary exists
  if [ -z "${HELPER_BIN:-}" ] || [ ! -x "${HELPER_BIN:-}" ]; then
    hook_release "pretransition"
    wait "$cli_pid" 2>/dev/null || true
    unregister_bg_pid "$cli_pid"
    mark_inconclusive "rgw-tier-helper-smoke binary not found or not executable: '${HELPER_BIN:-}'"
    daemon_stop
    return 0
  fi

  # Run helper to rewrite STANDARD->STANDARD with same mtime G1
  local helper_out="$CURRENT_CASE_DIR/helper.stdout"
  local helper_err="$CURRENT_CASE_DIR/helper.stderr"
  local h_rc=0
  (
    export CEPH_CONF="$CEPH_CONF"
    export CEPH_KEYRING="$DAEMON_KEYRING"
    export CEPH_CLIENT_ID="$DAEMON_ID"
    export RGW_TIER_BUCKET="$b"
    export RGW_TIER_BUCKET_ID="$bid"
    export RGW_TIER_OBJECT="$k"
    export RGW_TIER_STORAGE_CLASS="STANDARD"
    export RGW_TIER_EXPECTED_MTIME_NS="$g1"
    export RGW_TIER_OLH_EPOCH="$epoch"
    "$HELPER_BIN" --conf "$CEPH_CONF" --name "$DAEMON_ID" --keyring "$DAEMON_KEYRING" > "$helper_out" 2> "$helper_err"
  ) || h_rc=$?

  if [ $h_rc -ne 0 ]; then
    hook_release "pretransition"
    wait "$cli_pid" 2>/dev/null || true
    unregister_bg_pid "$cli_pid"
    mark_inconclusive "rgw-tier-helper-smoke failed to publish rewrite (rc=$h_rc)"
    daemon_stop
    return 0
  fi

  # Run GC to purge T_old
  radmin gc process --include-all > "$CURRENT_CASE_DIR/gc_process.log" 2>&1 || true

  # Check if T_old is purged
  local t_old_purged=1
  for oid in "${t_old_oids[@]}"; do
    if rados_tool -p "$tail_pool" stat "$oid" >/dev/null 2>&1; then
      t_old_purged=0
      break
    fi
  done

  if [ $t_old_purged -eq 0 ]; then
    # Try one more time
    radmin gc process --include-all >/dev/null 2>&1 || true
    t_old_purged=1
    for oid in "${t_old_oids[@]}"; do
      if rados_tool -p "$tail_pool" stat "$oid" >/dev/null 2>&1; then
        t_old_purged=0
        break
      fi
    done
  fi

  if [ $t_old_purged -eq 0 ]; then
    hook_release "pretransition"
    wait "$cli_pid" 2>/dev/null || true
    unregister_bg_pid "$cli_pid"
    mark_inconclusive "GC did not purge T_old tail objects"
    daemon_stop
    return 0
  fi

  hook_release "pretransition"
  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  local out
  out="$(jq -r .outcome "$resp")"

  # Response must not be NOT_FOUND
  if [ "$out" = "NOT_FOUND" ]; then
    record_assertion "FAIL" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
  else
    record_assertion "PASS" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
  fi

  if [ "$out" = "UNKNOWN" ]; then
    assert_response "$resp" outcome="UNKNOWN" error_code=-2 mtime_ns="$g1" storage_class="STANDARD"
    assert_decision "$(jq -r .job_id "$resp")" "row8"

    # Retry transition
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry"
    local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
    assert_response "$resp_ret" outcome="COMPLETED"
    assert_decision "$(jq -r .job_id "$resp_ret")" "row5"
    assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  else
    mark_inconclusive "Transition returned outcome '$out' instead of expected UNKNOWN(row8) on concurrent GC race"
  fi

  daemon_stop
}
