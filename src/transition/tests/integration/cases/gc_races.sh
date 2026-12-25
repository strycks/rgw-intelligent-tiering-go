#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# gc_races.sh — Row 8 ENOENT test cases H8a and H8b per FIX_v6 §9.
#
# Responsibility: Tests native transition ENOENT behavior on deleted RADOS tail (H8a)
# and concurrent native rewrite racing against garbage collection (H8b).
# Inputs/Outputs: Environment from lib.sh -> evidence under $CURRENT_CASE_DIR/.
# Ownership: Integration test suite component.
# What it does NOT do: Does not modify Ceph or helper configuration.

set -euo pipefail

write_h8b_observations() {
  local t_old_cnt="${1:-0}"
  local h_pub="${2:-false}"
  local h_reason="${3:-}"
  local t_disj="${4:-false}"
  local gc_p="${5:-false}"
  local m_out="${6:-}"
  local m_dec="${7:-}"
  local enoent_s="${8:-false}"
  local r_out="${9:-}"
  local r_dec="${10:-}"
  local upload_id="${11:-}"
  local t_old_pfx="${12:-}"
  local t_new_pfx="${13:-}"
  local helper_checks="${14:-}"
  [ -n "$helper_checks" ] || helper_checks="{}"
  local gc_rounds="${15:-1}"
  local stderr_lines="${16:-0}"
  local final_verdict="${17:-inconclusive}"

  python3 -c '
import sys, json

def to_bool(val):
    return str(val).lower() in ("true", "1")

def to_int(val, default=0):
    try:
        return int(val)
    except Exception:
        return default

def to_opt_str(val):
    if not val or val in ("null", "None", ""):
        return None
    return str(val)

try:
    h_checks = json.loads(sys.argv[14])
except Exception:
    h_checks = {}

obs = {
    "layout": "multipart",
    "upload_id": sys.argv[11],
    "t_old_count": to_int(sys.argv[1]),
    "t_old_prefix": sys.argv[12],
    "t_new_prefix": sys.argv[13],
    "helper_published": to_bool(sys.argv[2]),
    "helper_reason": sys.argv[3],
    "helper_checks": h_checks,
    "t_new_disjoint": to_bool(sys.argv[4]),
    "gc_rounds": to_int(sys.argv[15], 1),
    "gc_purged_all": to_bool(sys.argv[5]),
    "main_outcome": to_opt_str(sys.argv[6]),
    "main_decision": to_opt_str(sys.argv[7]),
    "enoent_stderr_seen": to_bool(sys.argv[8]),
    "stderr_window_lines": to_int(sys.argv[16]),
    "retry_outcome": to_opt_str(sys.argv[9]),
    "retry_decision": to_opt_str(sys.argv[10]),
    "final_verdict": sys.argv[17],
}

with open(sys.argv[18], "w") as f:
    json.dump(obs, f, indent=2)
    f.write("\n")
' "$t_old_cnt" "$h_pub" "$h_reason" "$t_disj" "$gc_p" "$m_out" "$m_dec" "$enoent_s" "$r_out" "$r_dec" "$upload_id" "$t_old_pfx" "$t_new_pfx" "$helper_checks" "$gc_rounds" "$stderr_lines" "$final_verdict" "$CURRENT_CASE_DIR/observations.json"
}

case_H8a() {
  local cfg="$CURRENT_CASE_DIR/config.json"
  it_config "$cfg"
  daemon_start "$DAEMON_BIN" "$cfg" "main"

  bucket_new none b bid
  local k="obj-h8a-64m"

  # 64 MiB object via s3 put-object (recorder)
  local tmp_f="$CURRENT_CASE_DIR/h8a_64m.bin"
  dd if=/dev/urandom of="$tmp_f" bs=1M count=64 status=none
  local c1
  c1="$(md5sum "$tmp_f" | cut -d' ' -f1)"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"
  s3 put-object --bucket "$b" --key "$k" --body "$tmp_f" >/dev/null
  rm -f "$tmp_f"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"

  local tail_pool=""
  local tail_prefix=""
  local tail_oids=()
  local selected_oid=""
  if ! get_proven_tail_set "$b" "$k" atomic 0 0 "" tail_pool tail_prefix tail_oids selected_oid "h8a"; then
    mark_inconclusive "tail_not_proven"
    daemon_stop
    return 0
  fi

  # Record S3 HEAD before delete
  local mtime_head_before
  mtime_head_before="$(head_json "$b" "$k" | jq -r .LastModified)"

  # Save tail stat before delete to tail_stat_before.txt
  cp "$CURRENT_CASE_DIR/tail_stats_h8a/${selected_oid}.txt" "$CURRENT_CASE_DIR/tail_stat_before.txt" 2>/dev/null || true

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

  # Stderr window before request
  local main_err="$CURRENT_CASE_DIR/daemon/01-main/stderr"
  local stderr_lines_before=0
  if [ -f "$main_err" ]; then
    stderr_lines_before="$(wc -l < "$main_err")"
  fi

  # Execute transition expected G1 -> must return UNKNOWN rc_enoent
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" || true
  local resp="$CURRENT_CASE_DIR/responses/main.json"

  local stderr_window_file="$CURRENT_CASE_DIR/stderr_window_main.txt"
  if [ -f "$main_err" ]; then
    tail -n +"$(( stderr_lines_before + 1 ))" "$main_err" > "$stderr_window_file"
  else
    : > "$stderr_window_file"
  fi

  assert_response "$resp" outcome="UNKNOWN" error_code=-2 present=1 mtime_ns="$g1" storage_class="STANDARD"
  assert_decision "main" "$(jq -r .job_id "$resp")" "rc_enoent"

  if grep -q "fail to read object data, ret = -2" "$stderr_window_file"; then
    record_assertion "PASS" "stderr_enoent_logged" "logged" "logged" "$stderr_window_file"
  else
    record_assertion "FAIL" "stderr_enoent_logged" "missing" "fail to read object data, ret = -2" "$stderr_window_file"
  fi

  # S3 object head remains STANDARD, mtime unchanged
  local head_resp
  head_resp="$(head_json "$b" "$k")"
  local mtime_head_after
  mtime_head_after="$(jq -r .LastModified <<< "$head_resp")"
  local sc_head_after
  sc_head_after="$(jq -r '.StorageClass // "STANDARD"' <<< "$head_resp")"
  assert_eq "s3_head_mtime_unchanged" "$mtime_head_after" "$mtime_head_before" "head-object"
  assert_eq "s3_head_storage_class" "$sc_head_after" "STANDARD" "head-object"

  # Retry transition
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  assert_response "$resp_ret" outcome="UNKNOWN" error_code=-2
  assert_decision "main" "$(jq -r .job_id "$resp_ret")" "rc_enoent"

  daemon_stop

  # Baseline v2 check in invocation 'baseline'
  local v2_bin="${IT_WS:-/tmp}/rgw-tier-transitiond.v2"
  if [ ! -f "$v2_bin" ] || [ ! -x "$v2_bin" ]; then
    for cand in /tmp/transitiond-v5.*/bin/rgw-tier-transitiond.v2 /tmp/transitiond-v4.*/bin/rgw-tier-transitiond.v2 /tmp/transitiond-v4.*/rgw-tier-transitiond.v2 /tmp/transitiond-v3.*/bin/rgw-tier-transitiond.v2 /tmp/transitiond-v3.*/rgw-tier-transitiond.v2; do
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
  local d_bin="${DAEMON_TESTHOOKS_BIN:-${DAEMON_BIN:-}}"
  daemon_start "$d_bin" "$cfg" "main"

  bucket_new none b bid
  local k="obj-h8b-64m"

  # Step 1: Upload multipart 64 MiB (4 part x 16 MiB), retain upload_id per §9.3
  local part_size=16777216 # 16 MiB
  local num_parts=4
  local part_f="$CURRENT_CASE_DIR/part_16m.bin"
  dd if=/dev/urandom of="$part_f" bs=1M count=16 status=none

  local mp_init_json
  mp_init_json="$(s3 create-multipart-upload --bucket "$b" --key "$k")"
  local upload_id
  upload_id="$(jq -r '.UploadId // empty' <<< "$mp_init_json")"
  if [ -z "$upload_id" ]; then
    case_error "create_multipart_failed"
    daemon_stop
    return 1
  fi

  local parts_arr=()
  for p in $(seq 1 $num_parts); do
    local up_json
    up_json="$(s3 upload-part --bucket "$b" --key "$k" --part-number "$p" --upload-id "$upload_id" --body "$part_f")"
    local etag
    etag="$(jq -r '.ETag // empty' <<< "$up_json")"
    if [ -z "$etag" ]; then
      case_error "upload_part_failed"
      daemon_stop
      return 1
    fi
    parts_arr+=("{\"PartNumber\": $p, \"ETag\": $etag}")
  done
  rm -f "$part_f"

  local mp_spec
  mp_spec="$(IFS=,; echo "{\"Parts\": [${parts_arr[*]}]}")"
  s3 complete-multipart-upload --bucket "$b" --key "$k" --upload-id "$upload_id" --multipart-upload "$mp_spec" >/dev/null

  # Compute c1 (MD5 of object data) via GET
  local tmp_get="$CURRENT_CASE_DIR/h8b_initial.bin"
  s3 get-object --bucket "$b" --key "$k" "$tmp_get" >/dev/null
  local c1
  c1="$(md5sum "$tmp_get" | cut -d' ' -f1)"
  rm -f "$tmp_get"
  echo "c1 $c1" > "$CURRENT_CASE_DIR/md5.txt"

  cli_discover "$b" "$bid" "$k" "" "disc"
  local g1
  g1="$(jq -r .mtime_ns "$CURRENT_CASE_DIR/responses/disc.json")"
  local epoch
  epoch="$(jq -r '.olh_epoch // 0' "$CURRENT_CASE_DIR/responses/disc.json")"

  # Step 2: Call get_proven_tail_set multipart 4 16777216 <upload_id> … label=before_helper
  local tail_pool="" tail_prefix_old="" t_old_oids=() dummy_sel=""
  if ! get_proven_tail_set "$b" "$k" multipart "$num_parts" "$part_size" "$upload_id" tail_pool tail_prefix_old t_old_oids dummy_sel "before_helper"; then
    mark_inconclusive "tail_not_proven"
    daemon_stop
    return 0
  fi

  # Step 3: Arm hook and launch background transition
  hook_arm "pretransition"
  local main_job_id="job_main_${RANDOM}"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "main" "120s" "$main_job_id" || true &
  local cli_pid=$!
  register_bg_pid "$cli_pid"

  hook_wait "pretransition" 30

  # Step 4: rgw-tier-helper transition
  local helper_published=false
  local helper_reason="ok"
  local t_new_disjoint=false
  local helper_checks="{}"
  local post_prefix=""
  local post_t_new=()
  local post_pool="" dummy_sel2=""

  if [ -z "${HELPER_BIN:-}" ] || [ ! -x "${HELPER_BIN:-}" ]; then
    helper_published=false
    helper_reason="helper_bin_missing"
  else
    local h_rc=0
    (
      export CEPH_CONF="${CEPH_CONF:-/etc/ceph/ceph.conf}"
      export CEPH_KEYRING="${DAEMON_KEYRING:-}"
      export CEPH_CLIENT_ID="${DAEMON_ID:-client.rgw}"
      export RGW_TIER_BUCKET="$b"
      export RGW_TIER_BUCKET_ID="$bid"
      export RGW_TIER_OBJECT="$k"
      export RGW_TIER_STORAGE_CLASS="STANDARD"
      export RGW_TIER_EXPECTED_MTIME_NS="$g1"
      export RGW_TIER_OLH_EPOCH="$epoch"
      record_cmd "helper" -- "$HELPER_BIN" --conf "${CEPH_CONF:-/etc/ceph/ceph.conf}" --name "${DAEMON_ID:-client.rgw}" --keyring "${DAEMON_KEYRING:-}"
    ) || h_rc=$?
    local h_out_f
    h_out_f="$(ls -t "$CURRENT_CASE_DIR/commands"/*-helper.out 2>/dev/null | head -n1 || true)"
    local h_err_f
    h_err_f="$(ls -t "$CURRENT_CASE_DIR/commands"/*-helper.err 2>/dev/null | head -n1 || true)"
    [ -f "$h_out_f" ] && cp "$h_out_f" "$CURRENT_CASE_DIR/helper.stdout" 2>/dev/null || true
    [ -f "$h_err_f" ] && cp "$h_err_f" "$CURRENT_CASE_DIR/helper.stderr" 2>/dev/null || true

    if [ $h_rc -ne 0 ]; then
      helper_published=false
      helper_reason="helper_exit_nonzero"
    else
      local t_new_ok=false disjoint_ok=false
      if get_proven_tail_set "$b" "$k" atomic 0 0 "" post_pool post_prefix post_t_new dummy_sel2 "after_helper"; then
        if [ "$post_prefix" != "$tail_prefix_old" ] && [ "${#post_t_new[@]}" -gt 0 ]; then
          disjoint_ok=true
          for o_new in "${post_t_new[@]}"; do
            for o_old in "${t_old_oids[@]}"; do
              if [ "$o_new" = "$o_old" ]; then
                disjoint_ok=false
                break 2
              fi
            done
          done
          if [ "$disjoint_ok" = "true" ]; then
            t_new_ok=true
            t_new_disjoint=true
          fi
        fi
      fi

      local disc_after_ok=false
      local mtime_after="" sc_after=""
      cli_discover "$b" "$bid" "$k" "" "disc_after_helper" || true
      local disc_resp="$CURRENT_CASE_DIR/responses/disc_after_helper.json"
      if [ -f "$disc_resp" ]; then
        local d_out
        d_out="$(jq -r '.outcome // empty' "$disc_resp" 2>/dev/null || echo "")"
        mtime_after="$(jq -r '.mtime_ns // empty' "$disc_resp" 2>/dev/null || echo "")"
        sc_after="$(jq -r '.storage_class // empty' "$disc_resp" 2>/dev/null || echo "")"
        if [ "$d_out" = "DISCOVERED" ] && [ "$mtime_after" = "$g1" ] && [ "$sc_after" = "STANDARD" ]; then
          disc_after_ok=true
        fi
      fi

      local s3_after_ok=false
      local tmp_verify="$CURRENT_CASE_DIR/h8b_verify.bin"
      local get_rc=0
      s3 get-object --bucket "$b" --key "$k" "$tmp_verify" >/dev/null 2>&1 || get_rc=$?
      local c_verify=""
      if [ $get_rc -eq 0 ] && [ -f "$tmp_verify" ]; then
        c_verify="$(md5sum "$tmp_verify" | cut -d' ' -f1)"
        rm -f "$tmp_verify"
      fi
      local head_sc=""
      head_sc="$(s3 head-object --bucket "$b" --key "$k" 2>/dev/null | jq -r '.StorageClass // "STANDARD"')"
      if [ "$head_sc" = "STANDARD" ] && [ "$c_verify" = "$c1" ]; then
        s3_after_ok=true
      fi

      helper_checks="$(python3 -c '
import sys, json
checks = {
  "t_new_proven": sys.argv[1] == "true",
  "t_new_disjoint": sys.argv[2] == "true",
  "post_prefix": sys.argv[3],
  "disc_ok": sys.argv[4] == "true",
  "mtime_after": sys.argv[5],
  "expected_mtime": sys.argv[6],
  "storage_class_after": sys.argv[7],
  "s3_ok": sys.argv[8] == "true",
  "md5_after": sys.argv[9],
  "expected_md5": sys.argv[10]
}
print(json.dumps(checks))
' "$t_new_ok" "$t_new_disjoint" "$post_prefix" "$disc_after_ok" "$mtime_after" "$g1" "$sc_after" "$s3_after_ok" "$c_verify" "$c1")"
      echo "$helper_checks" > "$CURRENT_CASE_DIR/helper_verification.json"

      if [ "$t_new_ok" = "true" ] && [ "$disc_after_ok" = "true" ] && [ "$s3_after_ok" = "true" ]; then
        helper_published=true
      else
        helper_published=false
        if [ "$t_new_ok" != "true" ]; then
          helper_reason="t_new_validation_failed"
        elif [ "$disc_after_ok" != "true" ]; then
          if [ "$mtime_after" != "$g1" ]; then
            helper_reason="mtime_not_updated"
          else
            helper_reason="discover_after_helper_failed"
          fi
        elif [ "$s3_after_ok" != "true" ]; then
          if [ "$c_verify" != "$c1" ]; then
            helper_reason="md5_mismatch"
          else
            helper_reason="s3_head_failed"
          fi
        fi
      fi
    fi
  fi

  # Step 5: GC
  local gc_rounds=0
  local gc_purged_all=false
  if [ "$helper_published" = "true" ]; then
    local gc_done=0
    for round in 1 2; do
      gc_rounds=$round
      local gc_rc=0
      radmin gc process --include-all > "$CURRENT_CASE_DIR/gc_process_${round}.log" 2>&1 || gc_rc=$?
      if [ $gc_rc -ne 0 ]; then
        case_error "gc_process_failed"
        daemon_stop
        return 1
      fi

      local all_enoent=1
      for oid in "${t_old_oids[@]}"; do
        local stat_err_file="$CURRENT_CASE_DIR/rados_stat_${oid}_${round}.err"
        local s_code=0
        rados_tool -p "$tail_pool" stat "$oid" 2>"$stat_err_file" >/dev/null || s_code=$?
        if [ $s_code -ne 0 ]; then
          if ! grep -q "No such file or directory" "$stat_err_file"; then
            case_error "stat_after_gc_error"
            daemon_stop
            return 1
          fi
        else
          all_enoent=0
          break
        fi
      done

      if [ $all_enoent -eq 1 ]; then
        gc_done=1
        break
      fi
      if [ $round -eq 1 ]; then
        radmin gc list --include-all > "$CURRENT_CASE_DIR/gc_list.log" 2>&1 || true
        ceph_tool config get client.rgw rgw_gc_obj_min_wait > "$CURRENT_CASE_DIR/gc_min_wait.log" 2>&1 || true
        sleep 1
      fi
    done

    if [ $gc_done -eq 1 ]; then
      gc_purged_all=true
      record_assertion "PASS" "gc_purged_all" "purged" "purged" "$CURRENT_CASE_DIR"
    else
      gc_purged_all=false
    fi
  fi

  # Step 6: Record stderr lines before hook release
  local main_err="$CURRENT_CASE_DIR/daemon/01-main/stderr"
  local stderr_lines_before=0
  if [ -f "$main_err" ]; then
    stderr_lines_before="$(wc -l < "$main_err")"
  fi

  # Release hook and wait for main transition
  hook_release "pretransition"
  wait "$cli_pid" 2>/dev/null || true
  unregister_bg_pid "$cli_pid"

  local resp="$CURRENT_CASE_DIR/responses/main.json"
  local resp_job_id=""
  if [ -f "$resp" ]; then
    resp_job_id="$(jq -r '.job_id // empty' "$resp" 2>/dev/null || echo "")"
  fi
  local actual_job_id="${resp_job_id:-$main_job_id}"

  local stderr_window_file="$CURRENT_CASE_DIR/stderr_window_${actual_job_id}.txt"
  local stderr_window_lines=0
  if [ -f "$main_err" ]; then
    tail -n +"$(( stderr_lines_before + 1 ))" "$main_err" > "$stderr_window_file"
    stderr_window_lines="$(wc -l < "$stderr_window_file")"
  else
    : > "$stderr_window_file"
  fi

  # Step 7: Retry transition in ALL branches per §9.3 step 8
  local retry_job_id="job_retry_${RANDOM}"
  cli_transition "$b" "$bid" "$k" "$COLD_CLASS" "" "$g1" "retry" "120s" "$retry_job_id" || true
  local resp_ret="$CURRENT_CASE_DIR/responses/retry.json"
  local retry_out="" retry_dec=""
  if [ -f "$resp_ret" ]; then
    retry_out="$(jq -r '.outcome // empty' "$resp_ret" 2>/dev/null || echo "")"
    local poll_ret
    poll_ret="$(python3 "$SCRIPT_DIR/log_poll.py" --file "$CURRENT_CASE_DIR/daemon/01-main/stdout" --job "$retry_job_id" --deadline-s 5 2>&1)" || true
    retry_dec="$(echo "$poll_ret" | jq -r '.decision // empty' 2>/dev/null || echo "")"
  fi

  # Step 8: Invariant checks
  local main_out="" main_dec=""
  local resp_valid=true
  if [ ! -f "$resp" ] || [ "$(jq 'type' "$resp" 2>/dev/null)" != '"object"' ] || [ -z "$resp_job_id" ]; then
    resp_valid=false
  fi

  if [ "$resp_valid" != "true" ]; then
    record_assertion "FAIL" "field_missing" "missing_or_empty_response" "valid_response_object" "$resp"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "" "" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "fail"
    daemon_stop
    return 0
  fi

  main_out="$(jq -r '.outcome // empty' "$resp" 2>/dev/null || echo "")"
  if [ -z "$main_out" ]; then
    record_assertion "FAIL" "field_missing" "empty_outcome" "valid_outcome" "$resp"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "" "" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "fail"
    daemon_stop
    return 0
  fi

  if [ "$main_out" = "NOT_FOUND" ]; then
    record_assertion "FAIL" "response_not_not_found" "NOT_FOUND" "NOT_NOT_FOUND" "$resp"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$main_out" "" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "fail"
    daemon_stop
    return 0
  fi

  local tmp_post_verify="$CURRENT_CASE_DIR/h8b_post_verify.bin"
  local post_get_rc=0
  s3 get-object --bucket "$b" --key "$k" "$tmp_post_verify" >/dev/null 2>&1 || post_get_rc=$?
  if [ $post_get_rc -ne 0 ]; then
    record_assertion "FAIL" "s3_object_missing_after_transition" "missing" "exists" "$CURRENT_CASE_DIR"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$main_out" "" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "fail"
    daemon_stop
    return 0
  fi
  local c_post
  c_post="$(md5sum "$tmp_post_verify" | cut -d' ' -f1)"
  rm -f "$tmp_post_verify"
  if [ "$c_post" != "$c1" ]; then
    record_assertion "FAIL" "s3_md5_corrupted" "$c_post" "$c1" "$CURRENT_CASE_DIR"
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$main_out" "" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "fail"
    daemon_stop
    return 0
  fi

  local poll_main
  poll_main="$(python3 "$SCRIPT_DIR/log_poll.py" --file "$CURRENT_CASE_DIR/daemon/01-main/stdout" --job "$actual_job_id" --deadline-s 5 2>&1)" || true
  main_dec="$(echo "$poll_main" | jq -r '.decision // empty' 2>/dev/null || jq -r '.decision // empty' "$resp" 2>/dev/null || echo "")"

  # Step 9: Prerequisites branches
  if [ "$helper_published" != "true" ]; then
    write_h8b_observations "${#t_old_oids[@]}" false "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$main_out" "$main_dec" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "inconclusive"
    mark_inconclusive "helper_not_published:$helper_reason"
    daemon_stop
    return 0
  fi

  if [ "$gc_purged_all" != "true" ]; then
    write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$main_out" "$main_dec" false "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "inconclusive"
    mark_inconclusive "gc_not_purged"
    daemon_stop
    return 0
  fi

  # Step 10: Expected branch vs Other branches
  local enoent_stderr_seen=false
  if grep -q "fail to read object data, ret = -2" "$stderr_window_file"; then
    enoent_stderr_seen=true
  fi

  local final_verdict="inconclusive"
  if [ "$main_out" = "UNKNOWN" ] && [ "$main_dec" = "rc_enoent" ]; then
    if [ "$enoent_stderr_seen" = "true" ]; then
      record_assertion "PASS" "h8b_enoent_stderr_logged" "logged" "logged" "$stderr_window_file"
      record_assertion "PASS" "h8b_expected_rc_enoent" "rc_enoent" "rc_enoent" "$resp"
      assert_response "$resp" outcome="UNKNOWN" error_code=-2 mtime_ns="$g1"
      local retry_ok_val=0
      if [ "$retry_out" = "COMPLETED" ] || [ "$retry_out" = "ALREADY_IN_TARGET" ]; then
        retry_ok_val=1
      fi
      assert_eq "h8b_retry_outcome_ok" "$retry_ok_val" "1" "$resp_ret"
      local sc_cold
      sc_cold="$(head_json "$b" "$k" | jq -r '.StorageClass // "STANDARD"')"
      assert_eq "h8b_s3_class_cold" "$sc_cold" "$COLD_CLASS" "head-object"
      final_verdict="pass"
    else
      record_assertion "FAIL" "h8b_enoent_stderr_logged" "missing" "logged" "$stderr_window_file"
      final_verdict="fail"
    fi
  elif [ "$main_out" = "COMPLETED" ] || [ "$main_dec" = "rc_ok" ]; then
    mark_inconclusive "h8b_main_not_stale: COMPLETED"
    final_verdict="inconclusive"
  elif [[ "$main_dec" =~ ^(rc_canceled|pre_expected_mtime_mismatch)$ ]] || [ "$main_out" = "STALE" ]; then
    mark_inconclusive "branch_stale_observed"
    final_verdict="inconclusive"
  else
    record_assertion "FAIL" "h8b_expected_rc_enoent_missed" "$main_out:$main_dec" "UNKNOWN:rc_enoent" "$resp"
    final_verdict="fail"
  fi

  write_h8b_observations "${#t_old_oids[@]}" "$helper_published" "$helper_reason" "$t_new_disjoint" "$gc_purged_all" "$main_out" "$main_dec" "$enoent_stderr_seen" "$retry_out" "$retry_dec" "$upload_id" "$tail_prefix_old" "$post_prefix" "$helper_checks" "$gc_rounds" "$stderr_window_lines" "$final_verdict"

  daemon_stop
  return 0
}
