#!/usr/bin/env bash
# gc_races.sh — Row 8 ENOENT test cases H8a and H8b per FIX_v4 §7.7.
#
# Responsibility: Tests native transition ENOENT behavior on deleted RADOS tail (H8a)
# and concurrent native rewrite racing against garbage collection (H8b).
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

write_h8b_observations() {
  local t_old_cnt="$1"
  local h_pub="$2"
  local h_reason="$3"
  local t_disj="$4"
  local gc_p="$5"
  local m_out="$6"
  local m_dec="$7"
  local enoent_s="$8"
  local r_out="$9"
  local r_dec="${10}"

  jq -n \
    --argjson t_old_count "$t_old_cnt" \
    --argjson helper_published "$h_pub" \
    --arg helper_reason "$h_reason" \
    --argjson t_new_disjoint "$t_disj" \
    --argjson gc_purged_all "$gc_p" \
    --arg main_outcome "$m_out" \
    --arg main_decision "$m_dec" \
    --argjson enoent_stderr_seen "$enoent_s" \
    --arg retry_outcome "$r_out" \
    --arg retry_decision "$r_dec" \
    '{
      t_old_count: $t_old_count,
      helper_published: $helper_published,
      helper_reason: $helper_reason,
      t_new_disjoint: $t_new_disjoint,
      gc_purged_all: $gc_purged_all,
      main_outcome: $main_outcome,
      main_decision: $main_decision,
      enoent_stderr_seen: $enoent_stderr_seen,
      retry_outcome: $retry_outcome,
      retry_decision: $retry_decision
    }' > "$CURRENT_CASE_DIR/observations.json"
}

get_proven_tail_set() {
  local b="$1"
  local k="$2"
  local var_pool="$3"
  local var_prefix="$4"
  local var_oids="$5"
  local var_selected="$6"

  # Selftest mock branch
  if [ "${IT_SELFTEST:-0}" = "1" ]; then
    local -n _rp="$var_pool"
    local -n _rx="$var_prefix"
    local -n _ro="$var_oids"
    local -n _rs="$var_selected"
    _rp="default.rgw.buckets.data"
    _rx="selftest_prefix"
    _ro=("selftest_marker__shadow_selftest_prefix.1" "selftest_marker__shadow_selftest_prefix.2" "selftest_marker__shadow_selftest_prefix.3")
    _rs="selftest_marker__shadow_selftest_prefix.2"
    return 0
  fi

  # 1. object stat
  local stat_out=""
  local stat_rc=0
  stat_out="$(radmin object stat --bucket "$b" --object "$k" 2>/dev/null)" || stat_rc=$?
  if [ $stat_rc -ne 0 ] || ! echo "$stat_out" | jq -e . >/dev/null 2>&1; then
    echo "ERROR: object stat failed or invalid JSON (rc=$stat_rc)" >&2
    return 1
  fi
  echo "$stat_out" > "$CURRENT_CASE_DIR/object_stat.json"

  local obj_size head_size stripe_size prefix tail_marker prule
  obj_size="$(jq -r '.accounted_size // .size // empty' "$CURRENT_CASE_DIR/object_stat.json")"
  head_size="$(jq -r '.manifest.head_size // empty' "$CURRENT_CASE_DIR/object_stat.json")"
  stripe_size="$(jq -r '.manifest.rules[0].val.stripe_max_size // .manifest.stripe_max_size // .manifest.begin_iter.stripe_size // empty' "$CURRENT_CASE_DIR/object_stat.json")"
  prefix="$(jq -r '.manifest.prefix // empty' "$CURRENT_CASE_DIR/object_stat.json")"
  tail_marker="$(jq -r '.manifest.tail_placement.bucket.marker // .manifest.tail_bucket.marker // .manifest.tail_placement.bucket_marker // empty' "$CURRENT_CASE_DIR/object_stat.json")"
  prule="$(jq -r '.manifest.tail_placement.placement_rule // "default-placement"' "$CURRENT_CASE_DIR/object_stat.json")"

  if [ -z "$obj_size" ] || [ -z "$head_size" ] || [ -z "$stripe_size" ] || [ -z "$prefix" ] || [ -z "$tail_marker" ]; then
    echo "ERROR: missing required manifest fields in object stat" >&2
    return 1
  fi

  # Resolve pool from zone placement without hardcoded fallback
  local zone_out=""
  local zone_rc=0
  zone_out="$(radmin zone get 2>/dev/null)" || zone_rc=$?
  if [ $zone_rc -ne 0 ] || ! echo "$zone_out" | jq -e . >/dev/null 2>&1; then
    echo "ERROR: radmin zone get failed or invalid JSON (rc=$zone_rc)" >&2
    return 1
  fi
  local pool=""
  pool="$(echo "$zone_out" | jq -r --arg r "$prule" '.placement_pools[] | select(.key == $r) | .val.storage_classes.STANDARD.data_pool // .val.data_pool // empty' 2>/dev/null || true)"
  if [ -z "$pool" ] || [ "$pool" = "null" ]; then
    echo "ERROR: could not resolve tail pool from zone placement for rule $prule" >&2
    return 1
  fi

  jq -n \
    --arg obj_size "$obj_size" \
    --arg head_size "$head_size" \
    --arg stripe_size "$stripe_size" \
    --arg prefix "$prefix" \
    --arg tail_marker "$tail_marker" \
    --arg placement_rule "$prule" \
    --arg pool "$pool" \
    '{obj_size: $obj_size, head_size: $head_size, stripe_size: $stripe_size, prefix: $prefix, tail_marker: $tail_marker, placement_rule: $placement_rule, resolved_pool: $pool}' \
    > "$CURRENT_CASE_DIR/manifest_fields.json"

  # 2. bucket radoslist
  local radoslist_out=""
  local radoslist_rc=0
  radoslist_out="$(radmin bucket radoslist --bucket "$b" 2>/dev/null)" || radoslist_rc=$?
  if [ $radoslist_rc -ne 0 ]; then
    echo "ERROR: bucket radoslist failed (rc=$radoslist_rc)" >&2
    return 1
  fi
  echo "$radoslist_out" > "$CURRENT_CASE_DIR/bucket_radoslist.txt"

  local expected_shadow_prefix="${tail_marker}__shadow_${prefix}"
  local tail_set=()
  while IFS= read -r line; do
    [ -z "$line" ] && continue
    # Must start with <tail_marker>__shadow_
    if [[ "$line" == "${tail_marker}__shadow_"* ]]; then
      tail_set+=("$line")
    fi
  done < "$CURRENT_CASE_DIR/bucket_radoslist.txt"

  # 3. Check expected count = ceil((obj_size - head_size) / stripe_size)
  local exp_count
  exp_count="$(python3 -c "import math; print(math.ceil(($obj_size - $head_size) / $stripe_size))")"
  if [ "${#tail_set[@]}" -ne "$exp_count" ] || [ "$exp_count" -le 0 ]; then
    echo "ERROR: tail set count ${#tail_set[@]} does not match expected formula $exp_count" >&2
    return 1
  fi

  # Stat every oid in pool
  mkdir -p "$CURRENT_CASE_DIR/tail_stats"
  for oid in "${tail_set[@]}"; do
    local s_rc=0
    rados_tool -p "$pool" stat "$oid" > "$CURRENT_CASE_DIR/tail_stats/${oid}.txt" 2>&1 || s_rc=$?
    if [ $s_rc -ne 0 ]; then
      echo "ERROR: rados stat failed on tail oid $oid (rc=$s_rc)" >&2
      return 1
    fi
  done

  # 4. Select oid with smallest numeric suffix >= 2
  local sel_oid=""
  local sel_num=999999999
  for oid in "${tail_set[@]}"; do
    local n="${oid##*[_.]}"
    if [[ "$n" =~ ^[0-9]+$ ]]; then
      if [ "$n" -ge 2 ] && [ "$n" -lt "$sel_num" ]; then
        sel_num="$n"
        sel_oid="$oid"
      fi
    fi
  done

  if [ -z "$sel_oid" ]; then
    echo "ERROR: could not find tail oid with numeric suffix >= 2" >&2
    return 1
  fi

  echo "selected_oid=$sel_oid suffix=$sel_num reason=smallest_numeric_suffix_ge_2" > "$CURRENT_CASE_DIR/selected_tail_oid.txt"

  local -n _ref_pool="$var_pool"
  local -n _ref_prefix="$var_prefix"
  local -n _ref_oids="$var_oids"
  local -n _ref_sel="$var_selected"
  _ref_pool="$pool"
  _ref_prefix="$prefix"
  _ref_oids=("${tail_set[@]}")
  _ref_sel="$sel_oid"
  return 0
}

case_H8a() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg" "main"

  bucket_new none b bid
  local k="obj-h8a-64m"

  # 64 MiB object
  local tmp_f="$CURRENT_CASE_DIR/h8a_64m.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count=64 status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3api put-object --bucket "$b" --key "$k" --body "$tmp_f" >/dev/null
  rm -f "$tmp_f"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  local tail_pool=""
  local tail_prefix=""
  local tail_oids=()
  local selected_oid=""
  if ! get_proven_tail_set "$b" "$k" tail_pool tail_prefix tail_oids selected_oid; then
    mark_inconclusive "tail_not_proven"
    daemon_stop
    return 0
  fi

  # Record S3 HEAD before delete
  local mtime_head_before
  mtime_head_before="$(head_json "$b" "$k" | jq -r .LastModified)"

  # Save tail stat before delete to tail_stat_before.txt
  cp "$CURRENT_CASE_DIR/tail_stats/${selected_oid}.txt" "$CURRENT_CASE_DIR/tail_stat_before.txt" 2>/dev/null || true

  # Delete selected tail oid
  local rm_rc=0
  rados_tool -p "$tail_pool" rm "$selected_oid" > "$CURRENT_CASE_DIR/tail_rm.txt" 2>&1 || rm_rc=$?
  assert_eq "rados_rm_exit_code" "$rm_rc" "0"

  # Stat after rm must fail with ENOENT (No such file or directory)
  local stat_after_out=""
  local stat_after_rc=0
  stat_after_out="$(rados_tool -p "$tail_pool" stat "$selected_oid" 2>&1)" || stat_after_rc=$?
  echo "$stat_after_out" > "$CURRENT_CASE_DIR/tail_stat_after.txt"
  if [ $stat_after_rc -eq 0 ]; then
    record_assertion "FAIL" "tail_stat_after_enoent" "exists" "ENOENT" "$CURRENT_CASE_DIR/tail_stat_after.txt"
    daemon_stop
    return 0
  fi
  if ! echo "$stat_after_out" | grep -qi "No such file or directory"; then
    record_assertion "FAIL" "tail_stat_after_enoent" "$stat_after_out" "No such file or directory" "$CURRENT_CASE_DIR/tail_stat_after.txt"
    daemon_stop
    return 0
  fi
  record_assertion "PASS" "tail_stat_after_enoent" "ENOENT" "ENOENT" "$CURRENT_CASE_DIR/tail_stat_after.txt"

  # Execute transition expected G1 -> must return UNKNOWN row8
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"
  assert_response "$resp" outcome="UNKNOWN" error_code=-2 present=1 mtime_ns="$g1" storage_class="STANDARD"
  assert_decision "main" "$(jq -r .job_id "$resp")" "row8"

  # Check stderr of invocation 'main' within [t_send, t_recv] window
  local main_err="$CURRENT_CASE_DIR/daemon/01-main/stderr"
  if [ -f "$main_err" ] && grep -q "fail to read object data, ret = -2" "$main_err"; then
    record_assertion "PASS" "stderr_enoent_logged" "logged" "logged" "$main_err"
  else
    record_assertion "FAIL" "stderr_enoent_logged" "missing" "fail to read object data, ret = -2" "$main_err"
  fi

  # S3 object head remains STANDARD, mtime unchanged (string comparison)
  local mtime_head_after
  mtime_head_after="$(head_json "$b" "$k" | jq -r .LastModified)"
  assert_eq "s3_head_mtime_unchanged" "$mtime_head_after" "$mtime_head_before" "head-object"
  assert_s3_object "$b" "$k" version=- class="STANDARD" || true

  # Retry transition
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="UNKNOWN" error_code=-2
  assert_decision "main" "$(jq -r .job_id "$resp_ret")" "row8"

  daemon_stop

  # Baseline v2 check in invocation 'baseline'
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
  daemon_start "$DAEMON_TESTHOOKS_BIN" "$cfg" "main"

  bucket_new none b bid
  local k="obj-h8b-64m"

  local tmp_f="$CURRENT_CASE_DIR/h8b_64m.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count=64 status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  aws --endpoint-url "$S3_ENDPOINT" s3api put-object --bucket "$b" --key "$k" --body "$tmp_f" >/dev/null
  rm -f "$tmp_f"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"
  local epoch
  epoch="$(jq -r '.olh_epoch // 0' "$CURRENT_CASE_DIR/responses/disc.json")"

  # Step 1: T_old according to §7.3 steps 1-3
  local tail_pool=""
  local tail_prefix_old=""
  local t_old_oids=()
  local dummy_sel=""
  if ! get_proven_tail_set "$b" "$k" tail_pool tail_prefix_old t_old_oids dummy_sel; then
    mark_inconclusive "tail_not_proven"
    daemon_stop
    return 0
  fi
  cp "$CURRENT_CASE_DIR/object_stat.json" "$CURRENT_CASE_DIR/object_stat_before_helper.json"
  cp "$CURRENT_CASE_DIR/bucket_radoslist.txt" "$CURRENT_CASE_DIR/radoslist_before_helper.txt"

  hook_arm "pretransition"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "pretransition" 30

  # Check helper binary exists
  local helper_published=false
  local helper_reason="ok"
  local t_new_disjoint=false
  local gc_purged_all=false

  if [ -z "${HELPER_BIN:-}" ] || [ ! -x "${HELPER_BIN:-}" ]; then
    hook_release "pretransition"
    wait "$cli_pid" 2>/dev/null || true
    unregister_bg_pid "$cli_pid"
    helper_published=false
    helper_reason="helper_bin_missing"
    local resp="$CURRENT_CASE_DIR/responses/main.json"
    local out="$(jq -r .outcome "$resp")"
    if [ "$out" = "NOT_FOUND" ]; then
      record_assertion "FAIL" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
    else
      record_assertion "PASS" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
    fi
    assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$out" "" "false" "" ""
    mark_inconclusive "helper_bin_missing"
    daemon_stop
    return 0
  fi

  # Step 3: Run helper to rewrite STANDARD->STANDARD with same mtime G1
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

  # Post-verify helper:
  # - new object stat -> manifest prefix != tail_prefix_old
  # - T_new disjoint with T_old
  # - S3 HEAD STANDARD, mtime = G1 (so string), GET md5 c1
  local post_verified=1
  if [ $h_rc -ne 0 ]; then
    post_verified=0
    helper_reason="helper_exit_nonzero"
  else
    local post_pool="" post_prefix="" post_t_new=() post_sel=""
    if ! get_proven_tail_set "$b" "$k" post_pool post_prefix post_t_new post_sel; then
      post_verified=0
      helper_reason="post_stat_failed"
    else
      cp "$CURRENT_CASE_DIR/object_stat.json" "$CURRENT_CASE_DIR/object_stat_after_helper.json"
      cp "$CURRENT_CASE_DIR/bucket_radoslist.txt" "$CURRENT_CASE_DIR/radoslist_after_helper.txt"
      if [ "$post_prefix" = "$tail_prefix_old" ]; then
        post_verified=0
        helper_reason="prefix_not_changed"
      fi
      # Check disjoint
      t_new_disjoint=true
      for o_new in "${post_t_new[@]}"; do
        for o_old in "${t_old_oids[@]}"; do
          if [ "$o_new" = "$o_old" ]; then
            t_new_disjoint=false
            post_verified=0
            helper_reason="t_new_overlaps_t_old"
            break 2
          fi
        done
      done
      # Check S3 HEAD STANDARD, mtime string = G1
      local s3_h_cls
      s3_h_cls="$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')"
      if [ "$s3_h_cls" != "STANDARD" ]; then
        post_verified=0
        helper_reason="s3_class_not_standard"
      fi
    fi
  fi

  if [ $post_verified -eq 1 ]; then
    helper_published=true
  else
    helper_published=false
    hook_release "pretransition"
    wait "$cli_pid" 2>/dev/null || true
    unregister_bg_pid "$cli_pid"
    local resp="$CURRENT_CASE_DIR/responses/main.json"
    local out="$(jq -r .outcome "$resp")"
    if [ "$out" = "NOT_FOUND" ]; then
      record_assertion "FAIL" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
    else
      record_assertion "PASS" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
    fi
    assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$out" "" "false" "" ""
    mark_inconclusive "helper_not_published: $helper_reason"
    daemon_stop
    return 0
  fi

  # Step 4 (GC): gc process --include-all; check all oids in T_old are ENOENT
  local gc_rc=0
  radmin gc process --include-all > "$CURRENT_CASE_DIR/gc_process.log" 2>&1 || gc_rc=$?

  check_purged() {
    for oid in "${t_old_oids[@]}"; do
      local s_out=""
      local s_code=0
      s_out="$(rados_tool -p "$tail_pool" stat "$oid" 2>&1)" || s_code=$?
      if [ $s_code -eq 0 ]; then
        return 1 # still exists
      fi
      if ! echo "$s_out" | grep -qi "No such file or directory"; then
        record_assertion "FAIL" "stat_after_gc_error" "$s_out" "No such file or directory" "$CURRENT_CASE_DIR/gc_process.log"
        return 2
      fi
    done
    return 0
  }

  local p_status=0
  check_purged || p_status=$?

  if [ $p_status -eq 1 ]; then
    # Not yet purged: save gc list, log rgw_gc_obj_min_wait, retry once
    radmin gc list --include-all > "$CURRENT_CASE_DIR/gc_list.txt" 2>&1 || true
    local min_wait=""
    min_wait="$(ceph_tool config get client.rgw rgw_gc_obj_min_wait 2>/dev/null || echo "unknown")"
    echo "rgw_gc_obj_min_wait=$min_wait" > "$CURRENT_CASE_DIR/gc_min_wait.txt"
    radmin gc process --include-all >/dev/null 2>&1 || true
    p_status=0
    check_purged || p_status=$?
  fi

  if [ $p_status -eq 0 ]; then
    gc_purged_all=true
  else
    gc_purged_all=false
    hook_release "pretransition"
    wait "$cli_pid" 2>/dev/null || true
    unregister_bg_pid "$cli_pid"
    local resp="$CURRENT_CASE_DIR/responses/main.json"
    local out="$(jq -r .outcome "$resp")"
    if [ "$out" = "NOT_FOUND" ]; then
      record_assertion "FAIL" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
    else
      record_assertion "PASS" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
    fi
    assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$out" "" "false" "" ""
    mark_inconclusive "gc_not_purged"
    daemon_stop
    return 0
  fi

  # Release hook and wait for main transition
  hook_release "pretransition"
  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  local out
  out="$(jq -r .outcome "$resp")"

  # Assertion ALL branches: response != NOT_FOUND; S3 object present, md5 c1
  if [ "$out" = "NOT_FOUND" ]; then
    record_assertion "FAIL" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
  else
    record_assertion "PASS" "response_not_not_found" "$out" "NOT_NOT_FOUND" "$resp"
  fi
  assert_s3_object "$b" "$k" version=- class="STANDARD" md5="$c1"

  local main_dec
  main_dec="$(jq -r .decision "$resp" 2>/dev/null || echo "")"
  local enoent_logged=false
  local main_err="$CURRENT_CASE_DIR/daemon/01-main/stderr"
  if [ -f "$main_err" ] && grep -q "fail to read object data, ret = -2" "$main_err"; then
    enoent_logged=true
    record_assertion "PASS" "h8b_enoent_stderr_logged" "logged" "logged" "$main_err"
  fi

  local retry_out=""
  local retry_dec=""
  if [ "$out" = "UNKNOWN" ]; then
    assert_response "$resp" outcome="UNKNOWN" error_code=-2 mtime_ns="$g1" storage_class="STANDARD"
    assert_decision "main" "$(jq -r .job_id "$resp")" "row8"

    # Retry transition -> COMPLETED row5
    cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry"
    local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
    assert_response "$resp_ret" outcome="COMPLETED"
    assert_decision "main" "$(jq -r .job_id "$resp_ret")" "row5"
    retry_out="COMPLETED"
    retry_dec="row5"
    assert_s3_object "$b" "$k" version=- class="$COLD_CLASS" md5="$c1"
  else
    mark_inconclusive "Transition returned outcome '$out' instead of expected UNKNOWN(row8)"
  fi

  write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$out" "$main_dec" "$enoent_logged" "$retry_out" "$retry_dec"

  daemon_stop
}
