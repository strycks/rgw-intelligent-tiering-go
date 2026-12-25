#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# selftest.sh — Integration harness self-test suite per FIX_v5 §6.7.
#
# Responsibility: Verifies run.sh execution model, exit code semantics,
# error handling, signals, resource cleanup, lock exclusivity, log_poll.py,
# registry consistency, fail-open regression probes, and report generation.
# Inputs/Outputs: Runs run.sh with IT_SELFTEST=1 in isolated tmpdir -> exit 0 on all 21 PASS.
# Ownership: Integration harness verification suite.
# What it does NOT do: Does not connect to Ceph or S3.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SELF_WS="$(mktemp -d /tmp/it_selftest_ws.XXXXXX)"
trap 'rm -rf "$SELF_WS"' EXIT

export IT_SELFTEST=1
export IT_WS="$SELF_WS"

# Setup stub binaries for aws, radosgw-admin, rados, and stub daemon
STUBS_DIR="$SELF_WS/stubs"
mkdir -p "$STUBS_DIR"

cat << 'EOF' > "$STUBS_DIR/aws"
#!/usr/bin/env bash
op=""
for arg in "$@"; do
  case "$arg" in
    create-bucket|head-object|get-object|list-objects-v2|list-object-versions|delete-objects|head-bucket|put-bucket-versioning|delete-object|abort-multipart-upload|list-multipart-uploads|put-object|create-multipart-upload|upload-part|complete-multipart-upload)
      op="$arg"
      break
      ;;
  esac
done

case "${CASE_ID:-}" in
  SELF_SETUP_FAIL)
    if [ "$op" = "create-bucket" ]; then
      echo "simulated create-bucket failure" >&2
      exit 1
    fi
    ;;
  SELF_ABSENT_ERR)
    if [ "$op" = "head-object" ]; then
      if [ "${STUB_LIST_MODE:-}" = "head_403" ]; then
        echo "403 Forbidden" >&2
        exit 255
      else
        echo "404 Not Found" >&2
        exit 255
      fi
    elif [ "$op" = "list-objects-v2" ] || [ "$op" = "list-object-versions" ]; then
      case "${STUB_LIST_MODE:-exit255}" in
        exit255)
          echo "simulated list error" >&2
          exit 255
          ;;
        empty)
          exit 0
          ;;
        syntax)
          echo "{invalid_json"
          exit 0
          ;;
        versions_num)
          echo '{"IsTruncated": false, "Versions": 123}'
          exit 0
          ;;
        dm_string)
          echo '{"IsTruncated": false, "DeleteMarkers": "string_not_array"}'
          exit 0
          ;;
        truncated)
          echo '{"IsTruncated": true, "Versions": []}'
          exit 0
          ;;
        match_key)
          echo '{"IsTruncated": false, "Versions": [{"Key": "stub_key", "VersionId": "v1"}]}'
          exit 0
          ;;
        pass)
          echo '{"IsTruncated": false, "Versions": [{"Key": "other_key", "VersionId": "v1"}]}'
          exit 0
          ;;
        *)
          echo "simulated list error" >&2
          exit 255
          ;;
      esac
    fi
    ;;
  SELF_CLEANUP_FAIL)
    if [ "$op" = "delete-objects" ]; then
      echo '{"Errors": [{"Key": "stub_k", "Code": "AccessDenied"}]}'
      exit 0
    elif [ "$op" = "head-bucket" ]; then
      echo "500 Internal Error" >&2
      exit 255
    fi
    ;;
  SELF_CLEANUP_BOUNDED)
    if [ "$op" = "list-object-versions" ]; then
      sleep 5
      exit 0
    fi
    ;;
esac

case "$op" in
  head-object)
    echo '{"StorageClass": "STANDARD", "ContentLength": 10}'
    exit 0
    ;;
  get-object)
    dst="${@: -1}"
    if [ -n "$dst" ] && [ "$dst" != "get-object" ]; then
      if [ "${STUB_H8B_MODE:-}" = "md5_mismatch" ] && [[ "$dst" == *"h8b_verify"* ]]; then
        printf "corrupted_md5_content" > "$dst"
      else
        printf "1234567890" > "$dst"
      fi
    fi
    exit 0
    ;;
  delete-object)
    if [ "${STUB_AWS_DEL_ERR:-0}" = "1" ]; then
      echo "simulated delete-object error" >&2
      exit 1
    fi
    exit 0
    ;;
  put-object)
    echo '{"ETag": "\"stub-etag\""}'
    exit 0
    ;;
  create-multipart-upload)
    echo '{"UploadId": "stub_upload_id_h8b"}'
    exit 0
    ;;
  upload-part)
    echo '{"ETag": "\"stub_part_etag\""}'
    exit 0
    ;;
  complete-multipart-upload)
    echo '{"ETag": "\"stub_complete_etag\""}'
    exit 0
    ;;
  delete-objects)
    echo '{"Deleted": []}'
    exit 0
    ;;
  head-bucket)
    exit 0
    ;;
  list-objects-v2|list-object-versions)
    echo '{"Contents": [], "Versions": []}'
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
EOF

cat << 'EOF' > "$STUBS_DIR/radosgw-admin"
#!/usr/bin/env bash
cmd=""
subcmd=""
for arg in "$@"; do
  case "$arg" in
    stats|zone|object|bucket|gc)
      if [ -z "$cmd" ]; then
        cmd="$arg"
      fi
      ;;
    get|stat|radoslist|process|list)
      subcmd="$arg"
      ;;
  esac
done

if [ "$cmd" = "stats" ]; then
  echo '{"id": "stub_bid_123"}'
  exit 0
fi

if [ "$cmd" = "zone" ] && [ "$subcmd" = "get" ]; then
  echo '{"placement_pools":[{"key":"default-placement","val":{"storage_classes":{"STANDARD":{"data_pool":"default.rgw.buckets.data"}}}},{"key":"COLD","val":{"storage_classes":{"COLD":{"data_pool":"cold.rgw.buckets.data"}}}}]}'
  exit 0
fi

if [ "$cmd" = "object" ] && [ "$subcmd" = "stat" ]; then
  if [ -n "${STUB_OBJECT_STAT_FILE:-}" ] && [ -f "$STUB_OBJECT_STAT_FILE" ]; then
    cat "$STUB_OBJECT_STAT_FILE"
    exit 0
  fi
  base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  if [ -f "$base_dir/helper.stdout" ]; then
    echo '{"accounted_size":67108864,"manifest":{"head_size":16777216,"rules":[{"val":{"stripe_max_size":16777216}}],"prefix":"atomic_new_prefix","tail_placement":{"bucket":{"marker":"stub_marker"},"placement_rule":"default-placement"}}}'
  else
    echo '{"accounted_size":67108864,"manifest":{"head_size":0,"rules":[{"val":{"stripe_max_size":16777216}}],"prefix":"obj-h8b-64m.stub_upload_id_h8b","tail_placement":{"bucket":{"marker":"stub_marker"},"placement_rule":"default-placement"}}}'
  fi
  exit 0
fi

if [ "$cmd" = "bucket" ] && [ "$subcmd" = "radoslist" ]; then
  if [ -n "${STUB_RADOSLIST_FILE:-}" ] && [ -f "$STUB_RADOSLIST_FILE" ]; then
    cat "$STUB_RADOSLIST_FILE"
    exit 0
  fi
  base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  if [ -f "$base_dir/helper.stdout" ]; then
    cat << RL
stub_marker_obj-h8b-64m
stub_marker__shadow_atomic_new_prefix1
stub_marker__shadow_atomic_new_prefix2
stub_marker__shadow_atomic_new_prefix3
RL
  else
    cat << RL
stub_marker_obj-h8b-64m
stub_marker__multipart_obj-h8b-64m.stub_upload_id_h8b.1
stub_marker__multipart_obj-h8b-64m.stub_upload_id_h8b.2
stub_marker__multipart_obj-h8b-64m.stub_upload_id_h8b.3
stub_marker__multipart_obj-h8b-64m.stub_upload_id_h8b.4
RL
  fi
  exit 0
fi

if [ "$cmd" = "gc" ] && [ "$subcmd" = "process" ]; then
  if [ "${STUB_H8B_MODE:-}" = "gc_err" ]; then
    echo "simulated gc process failure" >&2
    exit 1
  fi
  base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  touch "$base_dir/gc_done.flag"
  exit 0
fi

exit 0
EOF

cat << 'EOF' > "$STUBS_DIR/rados"
#!/usr/bin/env bash
op=""
for arg in "$@"; do
  case "$arg" in
    stat|rm|ls) op="$arg"; break ;;
  esac
done

if [ "$op" = "rm" ]; then
  if [ -n "${STUB_RADOS_RM_FILE:-}" ]; then
    echo "$*" >> "$STUB_RADOS_RM_FILE"
  fi
  exit 0
fi

if [ "$op" = "stat" ]; then
  base_dir="${CURRENT_CASE_DIR:-${IT_WS:-/tmp}}"
  if [ -f "$base_dir/gc_done.flag" ]; then
    echo "No such file or directory" >&2
    exit 2
  fi
  echo "oid stat ok"
  exit 0
fi

exit 0
EOF

cat << 'EOF' > "$STUBS_DIR/ceph"
#!/usr/bin/env bash
if [ "${CASE_ID:-}" = "SELF_CLEANUP_BOUNDED" ]; then
  for arg in "$@"; do
    if [ "$arg" = "metadata" ]; then
      sleep 5
      exit 0
    fi
  done
fi
for arg in "$@"; do
  if [ "$arg" = "--version" ]; then
    echo "ceph version 18.2.5"
    exit 0
  elif [ "$arg" = "metadata" ]; then
    echo '{"osd_objectstore": "bluestore"}'
    exit 0
  fi
done
exit 0
EOF


cat << 'EOF' > "$STUBS_DIR/stub_daemon"
#!/usr/bin/env bash
trap 'exit 0' TERM
echo '{"event":"ready"}'
while true; do
  sleep 1
done
EOF

cat << 'EOF' > "$STUBS_DIR/rgw-tier-transition-cli"
#!/usr/bin/env bash
op=""
sock=""
b=""
bid=""
obj=""
job_id=""
target=""

while [ $# -gt 0 ]; do
  case "$1" in
    --op) op="$2"; shift 2 ;;
    --socket) sock="$2"; shift 2 ;;
    --bucket) b="$2"; shift 2 ;;
    --bucket-id) bid="$2"; shift 2 ;;
    --object) obj="$2"; shift 2 ;;
    --job-id) job_id="$2"; shift 2 ;;
    --target) target="$2"; shift 2 ;;
    *) shift ;;
  esac
done

if [ "$op" = "discover" ]; then
  mtime="1700000000000000000"
  if [ "${STUB_H8B_MODE:-}" = "mtime_diff" ]; then
    if [ -n "${CURRENT_CASE_DIR:-}" ] && [ -f "$CURRENT_CASE_DIR/responses/disc.json" ]; then
      mtime="9999999999999999999"
    elif [ -n "$sock" ] && [ -f "$(dirname "$sock")/responses/disc.json" ]; then
      mtime="9999999999999999999"
    fi
  fi
  echo "{\"outcome\":\"DISCOVERED\",\"job_id\":\"job_disc_${RANDOM}\",\"mtime_ns\":\"$mtime\",\"storage_class\":\"STANDARD\"}"
  exit 0
fi

if [ "$op" = "transition" ]; then
  mode="${STUB_CLI_MEASURE_MODE:-}"
  case "$mode" in
    exit5)
      echo "CLI context deadline exceeded" >&2
      exit 5
      ;;
    stale)
      echo "{\"outcome\":\"STALE\",\"job_id\":\"${job_id:-job_stub}\"}"
      exit 0
      ;;
    row1)
      if [ -n "$sock" ]; then
        rd="$(dirname "$sock")"
        if [ -f "$rd/last_inv_dir" ]; then
          inv_dir="$(cat "$rd/last_inv_dir")"
          if [ -d "$inv_dir" ]; then
            echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"row1\"}" >> "$inv_dir/stdout"
          fi
        fi
      fi
      echo "{\"outcome\":\"COMPLETED\",\"job_id\":\"${job_id:-job_stub}\"}"
      exit 0
      ;;
    *)
      if [ "$obj" = "measure-obj-256" ]; then
        sleep 2
      elif [ "$obj" = "measure-obj-512" ]; then
        sleep 6
      else
        if [ -n "$sock" ]; then
          rd="$(dirname "$sock")"
          if [ -d "$rd/pause" ] && [ -f "$rd/pause/pretransition.arm" ]; then
            touch "$rd/pause/pretransition.reached"
            while [ ! -f "$rd/pause/pretransition.release" ]; do
              sleep 0.05
            done
          fi
        fi

        if [ -n "$sock" ]; then
          rd="$(dirname "$sock")"
          if [ -f "$rd/last_inv_dir" ]; then
            inv_dir="$(cat "$rd/last_inv_dir")"
            if [ -d "$inv_dir" ]; then
              next_sec=$(($(date +%s) + 1))
              m_ts="$(date -u -d "@$next_sec" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ)"
              echo "{\"event\":\"metrics\",\"ts\":\"$m_ts\",\"busy_workers\":1,\"inflight\":1,\"overloaded\":0}" >> "$inv_dir/stdout"
            fi
          fi
        fi
        if [ "$obj" != "obj-h8b-64m" ]; then
          sleep 0.8
        else
          sleep 0.05
        fi
      fi

      h8b_mode="${STUB_H8B_MODE:-}"
      if [ -n "$h8b_mode" ] && [ "$obj" = "obj-h8b-64m" ]; then
        if [ -n "$sock" ]; then
          rd="$(dirname "$sock")"
          if [ -f "$rd/last_inv_dir" ]; then
            inv_dir="$(cat "$rd/last_inv_dir")"
            if [ -d "$inv_dir" ]; then
              case "$h8b_mode" in
                resp_empty)
                  echo "{}"
                  exit 0
                  ;;
                completed)
                  echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"rc_ok\"}" >> "$inv_dir/stdout"
                  echo "{\"outcome\":\"COMPLETED\",\"job_id\":\"${job_id:-job_stub}\"}"
                  exit 0
                  ;;
                stale)
                  echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"row1\"}" >> "$inv_dir/stdout"
                  echo "{\"outcome\":\"STALE\",\"job_id\":\"${job_id:-job_stub}\"}"
                  exit 0
                  ;;
                missing_stderr)
                  echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"rc_enoent\"}" >> "$inv_dir/stdout"
                  echo "{\"outcome\":\"UNKNOWN\",\"error_code\":-2,\"job_id\":\"${job_id:-job_stub}\",\"mtime_ns\":\"1700000000000000000\",\"storage_class\":\"STANDARD\"}"
                  exit 0
                  ;;
                *)
                  if [ "${job_id:-}" = "job_retry"* ] || [ -f "$rd/responses/main.json" ]; then
                    echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"rc_ok\"}" >> "$inv_dir/stdout"
                    echo "{\"outcome\":\"COMPLETED\",\"job_id\":\"${job_id:-job_stub}\"}"
                    exit 0
                  else
                    echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"rc_enoent\"}" >> "$inv_dir/stdout"
                    echo "fail to read object data, ret = -2" >> "$inv_dir/stderr"
                    echo "{\"outcome\":\"UNKNOWN\",\"error_code\":-2,\"job_id\":\"${job_id:-job_stub}\",\"mtime_ns\":\"1700000000000000000\",\"storage_class\":\"STANDARD\"}"
                    exit 0
                  fi
                  ;;
              esac
            fi
          fi
        fi
      fi

      if [ -n "$sock" ]; then
        rd="$(dirname "$sock")"
        if [ -f "$rd/last_inv_dir" ]; then
          inv_dir="$(cat "$rd/last_inv_dir")"
          if [ -d "$inv_dir" ]; then
            echo "{\"event\":\"transition\",\"job_id\":\"${job_id:-job_stub}\",\"decision\":\"rc_ok\"}" >> "$inv_dir/stdout"
          fi
        fi
      fi
      echo "{\"outcome\":\"COMPLETED\",\"job_id\":\"${job_id:-job_stub}\"}"
      exit 0
      ;;
  esac
fi

exit 0
EOF

cat << 'EOF' > "$STUBS_DIR/rgw-tier-transition-ramp"
#!/usr/bin/env bash
input_file=""
summary_file=""
while [ $# -gt 0 ]; do
  case "$1" in
    --input) input_file="$2"; shift 2 ;;
    --summary-json) summary_file="$2"; shift 2 ;;
    *) shift ;;
  esac
done

cnt=10
if [ -f "$input_file" ]; then
  cnt=$(wc -l < "$input_file")
fi
[ "$cnt" -lt 1 ] && cnt=1

if [ -n "$summary_file" ]; then
  cat << JSON > "$summary_file"
{
  "items_total": $cnt,
  "transition_attempts": $cnt,
  "transition_attempts_by_outcome": {
    "ALREADY_IN_TARGET": $cnt
  },
  "transport_errors": {}
}
JSON
fi
exit 0
EOF

cat << 'EOF' > "$STUBS_DIR/rgw-tier-helper"
#!/usr/bin/env bash
echo "SUCCESS_OR_LATE_STALE"
exit 0
EOF

chmod +x "$STUBS_DIR/"*
export PATH="$STUBS_DIR:/usr/bin:/bin:$PATH"
export CEPH_BIN="$STUBS_DIR"
export CEPH_CONF="$SELF_WS/ceph.conf"
touch "$SELF_WS/ceph.conf"
export IT_MOCK_DAEMON="$STUBS_DIR/stub_daemon"
export DAEMON_BIN="$STUBS_DIR/stub_daemon"
export DAEMON_TESTHOOKS_BIN="$STUBS_DIR/stub_daemon"
export CLI_BIN="$STUBS_DIR/rgw-tier-transition-cli"
export RAMP_BIN="$STUBS_DIR/rgw-tier-transition-ramp"
export HELPER_BIN="$STUBS_DIR/rgw-tier-helper"

PASS_CNT=0
FAIL_CNT=0

assert_selftest() {
  local num="$1"
  local desc="$2"
  local cond="$3"
  if eval "$cond"; then
    echo "[PASS] Assertion $num: $desc"
    PASS_CNT=$((PASS_CNT + 1))
  else
    echo "[FAIL] Assertion $num: $desc" >&2
    FAIL_CNT=$((FAIL_CNT + 1))
  fi
}

echo "=========================================================="
echo " Starting Integration Harness Selftest (FIX_v6 §15)"
echo " Workspace: $SELF_WS"
echo "=========================================================="

# 1. run.sh SELF_PASS -> exit 0; manifest results only SELF_PASS
rc=0
RUN_ID="self_pass" "$SCRIPT_DIR/run.sh" SELF_PASS >/dev/null 2>&1 || rc=$?
manifest="$SELF_WS/evidence/self_pass/manifest.json"
res_cnt="$(jq '.results | length' "$manifest" 2>/dev/null || echo "0")"
res_id="$(jq -r '.results[0].id // empty' "$manifest" 2>/dev/null || true)"
res_status="$(jq -r '.results[0].status // empty' "$manifest" 2>/dev/null || true)"
assert_selftest 1 "run.sh SELF_PASS -> exit 0 and manifest has only SELF_PASS" \
  '[ $rc -eq 0 ] && [ "$res_cnt" -eq 1 ] && [ "$res_id" = "SELF_PASS" ] && [ "$res_status" = "PASS" ]'

# 2. run.sh NOPE -> exit 2; no evidence/run dirs created
test_ws2="$(mktemp -d /tmp/it_selftest_ws2.XXXXXX)"
rc=0
IT_WS="$test_ws2" "$SCRIPT_DIR/run.sh" NOPE >/dev/null 2>&1 || rc=$?
ev_exists=0
[ -d "$test_ws2/evidence" ] && ev_exists=1
[ -d "$test_ws2/run" ] && ev_exists=1
rm -rf "$test_ws2"
assert_selftest 2 "run.sh NOPE -> exit 2; no evidence/run directory created" \
  '[ $rc -eq 2 ] && [ $ev_exists -eq 0 ]'

# 3. SELF_FAIL -> 1; SELF_INCONCLUSIVE -> 3; SELF_PASS SELF_INCONCLUSIVE -> 3
rc_fail=0
RUN_ID="self_fail" "$SCRIPT_DIR/run.sh" SELF_FAIL >/dev/null 2>&1 || rc_fail=$?
rc_inc=0
RUN_ID="self_inc" "$SCRIPT_DIR/run.sh" SELF_INCONCLUSIVE >/dev/null 2>&1 || rc_inc=$?
rc_pass_inc=0
RUN_ID="self_pass_inc" "$SCRIPT_DIR/run.sh" SELF_PASS SELF_INCONCLUSIVE >/dev/null 2>&1 || rc_pass_inc=$?
assert_selftest 3 "Exit codes: SELF_FAIL -> 1, SELF_INCONCLUSIVE -> 3, PASS+INCONCLUSIVE -> 3" \
  '[ $rc_fail -eq 1 ] && [ $rc_inc -eq 3 ] && [ $rc_pass_inc -eq 3 ]'

# 4. SELF_ERROR -> exit 1, status ERROR, assertion after false not recorded
rc_err=0
RUN_ID="self_err" "$SCRIPT_DIR/run.sh" SELF_ERROR >/dev/null 2>&1 || rc_err=$?
manifest="$SELF_WS/evidence/self_err/manifest.json"
status_err="$(jq -r '.results[] | select(.id == "SELF_ERROR") | .status' "$manifest" 2>/dev/null || true)"
err_ev="$SELF_WS/evidence/self_err/SELF_ERROR"
unreach_cnt="$(grep -c 'unreachable_after_error' "$err_ev/assertions.txt" 2>/dev/null || true)"
assert_selftest 4 "SELF_ERROR -> exit 1, status ERROR, code after false aborted" \
  '[ $rc_err -eq 1 ] && [ "$status_err" = "ERROR" ] && [ "$unreach_cnt" -eq 0 ]'

# 5. SELF_NOSTATUS -> exit 1, status ERROR (no_status)
rc_nostat=0
RUN_ID="self_nostat" "$SCRIPT_DIR/run.sh" SELF_NOSTATUS >/dev/null 2>&1 || rc_nostat=$?
manifest="$SELF_WS/evidence/self_nostat/manifest.json"
status_nostat="$(jq -r '.results[] | select(.id == "SELF_NOSTATUS") | .status' "$manifest" 2>/dev/null || true)"
reason_nostat="$(jq -r '.results[] | select(.id == "SELF_NOSTATUS") | .error_reason' "$manifest" 2>/dev/null || true)"
assert_selftest 5 "SELF_NOSTATUS -> exit 1, status ERROR with no_status reason" \
  '[ $rc_nostat -eq 1 ] && [ "$status_nostat" = "ERROR" ] && [ "$reason_nostat" = "no_status" ]'

# 6. SELF_SIGNAL SELF_PASS -> exit 1; SELF_SIGNAL is ERROR (signal); SELF_PASS in not_executed; sleep PID dead
rc_sig=0
RUN_ID="self_sig" "$SCRIPT_DIR/run.sh" SELF_SIGNAL SELF_PASS >/dev/null 2>&1 || rc_sig=$?
manifest="$SELF_WS/evidence/self_sig/manifest.json"
status_sig="$(jq -r '.results[] | select(.id == "SELF_SIGNAL") | .status' "$manifest" 2>/dev/null || true)"
reason_sig="$(jq -r '.results[] | select(.id == "SELF_SIGNAL") | .error_reason' "$manifest" 2>/dev/null || true)"
not_exec="$(jq -r '.not_executed | contains(["SELF_PASS"])' "$manifest" 2>/dev/null || echo "false")"
sig_ev="$SELF_WS/evidence/self_sig/SELF_SIGNAL"
unreach_sig="$(grep -c 'unreachable_after_signal' "$sig_ev/assertions.txt" 2>/dev/null || true)"
valid_json=0
jq . "$manifest" >/dev/null 2>&1 && valid_json=1
sig_sleep_dead=0
if [ -f "$sig_ev/sleep.pid" ]; then
  s_pid="$(cat "$sig_ev/sleep.pid" 2>/dev/null || echo 0)"
  if [ "$s_pid" -gt 0 ] && ! kill -0 "$s_pid" 2>/dev/null; then
    sig_sleep_dead=1
  fi
fi
assert_selftest 6 "SELF_SIGNAL -> runner handles signal, aborts suite, valid manifest, specific sleep PID dead" \
  '[ $rc_sig -eq 1 ] && [ "$status_sig" = "ERROR" ] && [ "$reason_sig" = "signal" ] && [ "$not_exec" = "true" ] && [ "$unreach_sig" -eq 0 ] && [ $valid_json -eq 1 ] && [ $sig_sleep_dead -eq 1 ]'

# 7. SELF_BG -> all registered PIDs dead, stopped PID resumed and reaped
rc_bg=0
RUN_ID="self_bg" "$SCRIPT_DIR/run.sh" SELF_BG >/dev/null 2>&1 || rc_bg=$?
bg_pids_file="$SELF_WS/evidence/self_bg/SELF_BG/bg.pids"
bg_pids_dead=1
if [ -f "$bg_pids_file" ]; then
  while IFS= read -r p; do
    [ -z "$p" ] && continue
    if kill -0 "$p" 2>/dev/null; then
      bg_pids_dead=0
      break
    fi
  done < "$bg_pids_file"
else
  bg_pids_dead=0
fi
assert_selftest 7 "SELF_BG -> specific registered and stopped PIDs dead" \
  '[ $rc_bg -eq 1 ] && [ $bg_pids_dead -eq 1 ]'

# 8. Bucket cleanup: pass-mode keeps failed bucket; always-mode deletes both; never-mode deletes none
rm -f "$SELF_WS/deleted_buckets" "$SELF_WS/retained_buckets.txt"
IT_CLEANUP="pass" RUN_ID="self_bkt_pass" "$SCRIPT_DIR/run.sh" SELF_BUCKET_FAIL SELF_BUCKET_PASS >/dev/null 2>&1 || true
del_pass_file="$SELF_WS/deleted_buckets"
pass_ok=0
if [ -f "$del_pass_file" ] && grep -Fxq "b-pass" "$del_pass_file" && ! grep -Fxq "b-fail" "$del_pass_file"; then
  pass_ok=1
fi

rm -f "$SELF_WS/deleted_buckets" "$SELF_WS/retained_buckets.txt"
IT_CLEANUP="always" RUN_ID="self_bkt_always" "$SCRIPT_DIR/run.sh" SELF_BUCKET_FAIL SELF_BUCKET_PASS >/dev/null 2>&1 || true
del_always_file="$SELF_WS/deleted_buckets"
always_ok=0
if [ -f "$del_always_file" ] && grep -Fxq "b-pass" "$del_always_file" && grep -Fxq "b-fail" "$del_always_file"; then
  always_ok=1
fi

rm -f "$SELF_WS/deleted_buckets" "$SELF_WS/retained_buckets.txt"
IT_CLEANUP="never" RUN_ID="self_bkt_never" "$SCRIPT_DIR/run.sh" SELF_BUCKET_FAIL SELF_BUCKET_PASS >/dev/null 2>&1 || true
del_never_file="$SELF_WS/deleted_buckets"
ret_never_file="$SELF_WS/retained_buckets.txt"
never_ok=0
if [ ! -f "$del_never_file" ] || ( ! grep -Fxq "b-pass" "$del_never_file" && ! grep -Fxq "b-fail" "$del_never_file" ); then
  if [ -f "$ret_never_file" ] && grep -Fxq "b-pass" "$ret_never_file" && grep -Fxq "b-fail" "$ret_never_file"; then
    never_ok=1
  fi
fi

assert_selftest 8 "Bucket cleanup: pass-mode keeps fail; always-mode deletes both; never-mode retains both" \
  '[ $pass_ok -eq 1 ] && [ $always_ok -eq 1 ] && [ $never_ok -eq 1 ]'

# 9. Lock exclusivity: external flock causes daemon_start to return error -> case ERROR via runner; lock file & inode untouched
lock_dir="$SELF_WS/run/lock_test/cases/SELF_LOCK"
mkdir -p "$lock_dir"
touch "$lock_dir/transition.lock"
orig_inode="$(stat -c '%i' "$lock_dir/transition.lock")"
(
  exec 9>"$lock_dir/transition.lock"
  flock -n 9
  sleep 5
) &
holder_pid=$!
sleep 0.1

rc_lock=0
RUN_ID="lock_test" "$SCRIPT_DIR/run.sh" SELF_LOCK >/dev/null 2>&1 || rc_lock=$?
kill -KILL "$holder_pid" 2>/dev/null || true
wait "$holder_pid" 2>/dev/null || true

lock_manifest="$SELF_WS/evidence/lock_test/manifest.json"
lock_status="$(jq -r '.results[] | select(.id == "SELF_LOCK") | .status' "$lock_manifest" 2>/dev/null || true)"
new_inode="$(stat -c '%i' "$lock_dir/transition.lock" 2>/dev/null || echo "0")"
assert_selftest 9 "Lock exclusivity: external flock blocks case via run.sh with status ERROR without inode change" \
  '[ $rc_lock -eq 1 ] && [ "$lock_status" = "ERROR" ] && [ "$orig_inode" = "$new_inode" ]'

# 10. log_poll.py assertions
log_test_dir="$SELF_WS/log_poll_test"
mkdir -p "$log_test_dir"

# 10a. Delayed 1s line -> found (exit 0)
f_delayed="$log_test_dir/delayed.log"
: > "$f_delayed"
( sleep 1; echo '{"event":"transition","job_id":"job1","decision":"row5"}' >> "$f_delayed" ) &
rc_lp_delay=1
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_delayed" --job "job1" --deadline-s 3.0 >/dev/null 2>&1 && rc_lp_delay=0

# 10b. File with missing job_id -> regex-mismatch / not_found (exit 1)
f_regex="$log_test_dir/nomatch.log"
echo '{"event":"transition","job_id":"job_other","decision":"row5"}' > "$f_regex"
rc_lp_regex=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_regex" --job "job_target" --deadline-s 0.2 >/dev/null 2>&1 || rc_lp_regex=$?

# 10c. Invalid JSON line -> invalid-json (exit 2)
f_inv="$log_test_dir/invalid.log"
echo 'this is not valid json' > "$f_inv"
rc_lp_inv=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_inv" --job "job1" --deadline-s 0.2 >/dev/null 2>&1 || rc_lp_inv=$?

# 10d. Final metrics line with log_records_dropped > 0 -> dropped (exit 10)
f_drop="$log_test_dir/drop.log"
echo '{"event":"metrics","log_records_dropped":5}' > "$f_drop"
rc_lp_drop=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_drop" --job "job1" --deadline-s 0.2 --after-stop >/dev/null 2>&1 || rc_lp_drop=$?

# 10e. Final metrics line with log_records_dropped == 0 -> nodrop (exit 1)
f_nodrop="$log_test_dir/nodrop.log"
echo '{"event":"metrics","log_records_dropped":0}' > "$f_nodrop"
rc_lp_nodrop=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_nodrop" --job "job1" --deadline-s 0.2 --after-stop >/dev/null 2>&1 || rc_lp_nodrop=$?

# 10f. Non-transition event with matching job_id -> not_found (exit 1)
f_metricjob="$log_test_dir/metricjob.log"
echo '{"event":"metrics","job_id":"job_metric"}' > "$f_metricjob"
rc_lp_metricjob=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_metricjob" --job "job_metric" --deadline-s 0.2 >/dev/null 2>&1 || rc_lp_metricjob=$?

assert_selftest 10 "log_poll.py: delay found(0), regex-mismatch(1), invalid-json(2), dropped(10), nodrop(1), metric-filter(1)" \
  '[ $rc_lp_delay -eq 0 ] && [ $rc_lp_regex -eq 1 ] && [ $rc_lp_inv -eq 2 ] && [ $rc_lp_drop -eq 10 ] && [ $rc_lp_nodrop -eq 1 ] && [ $rc_lp_metricjob -eq 1 ]'

# 11. SELF_REGISTRY: list from run.sh --list matches registry.txt exactly
list_out="$(IT_SELFTEST=0 "$SCRIPT_DIR/run.sh" --list)"
reg_out="$(cat "$SCRIPT_DIR/registry.txt")"
assert_selftest 11 "SELF_REGISTRY: run.sh --list matches registry.txt exactly" \
  '[ "$list_out" = "$reg_out" ]'

# 12. report.sh generates valid report across all selftest runs (PASS, FAIL, INCONCLUSIVE, ERROR, signal)
rep_runs_ok=1
for r_name in self_pass self_fail self_inc self_err self_sig; do
  r_dir="$SELF_WS/evidence/$r_name"
  [ -d "$r_dir" ] || continue
  rep_out="$("$SCRIPT_DIR/report.sh" "$r_dir" 2>&1)" || { rep_runs_ok=0; break; }
  echo "$rep_out" | grep -q "Binary and Harness Checksums" || { rep_runs_ok=0; break; }
done
# Check that specific statuses appear in their respective reports
rep_pass="$("$SCRIPT_DIR/report.sh" "$SELF_WS/evidence/self_pass" 2>&1)"
rep_fail="$("$SCRIPT_DIR/report.sh" "$SELF_WS/evidence/self_fail" 2>&1)"
rep_inc="$("$SCRIPT_DIR/report.sh" "$SELF_WS/evidence/self_inc" 2>&1)"
rep_err="$("$SCRIPT_DIR/report.sh" "$SELF_WS/evidence/self_err" 2>&1)"
rep_sig="$("$SCRIPT_DIR/report.sh" "$SELF_WS/evidence/self_sig" 2>&1)"

status_matrix_ok=0
if echo "$rep_pass" | grep -q "| SELF_PASS | PASS |" && \
   echo "$rep_fail" | grep -q "| SELF_FAIL | FAIL |" && \
   echo "$rep_inc" | grep -q "| SELF_INCONCLUSIVE | INCONCLUSIVE |" && \
   echo "$rep_err" | grep -q "| SELF_ERROR | ERROR |" && \
   echo "$rep_sig" | grep -q "| SELF_SIGNAL | ERROR |"; then
  status_matrix_ok=1
fi
assert_selftest 12 "report.sh generates valid markdown with full checksums and correct status matrix" \
  '[ $rep_runs_ok -eq 1 ] && [ $status_matrix_ok -eq 1 ]'

# 13. SELF_SETUP_FAIL: stub create-bucket exit 1 while bucket stats returns ID -> case ERROR
rc_setup_fail=0
RUN_ID="self_setup_fail" "$SCRIPT_DIR/run.sh" SELF_SETUP_FAIL >/dev/null 2>&1 || rc_setup_fail=$?
manifest_setup="$SELF_WS/evidence/self_setup_fail/manifest.json"
status_setup="$(jq -r '.results[] | select(.id == "SELF_SETUP_FAIL") | .status' "$manifest_setup" 2>/dev/null || true)"
assert_selftest 13 "SELF_SETUP_FAIL: stub create-bucket exit 1 -> case ERROR" \
  '[ $rc_setup_fail -eq 1 ] && [ "$status_setup" = "ERROR" ]'

# 14. HEAD 404 + LIST: (a) exit 255; (b) empty stdout; (c) JSON with wrong syntax; (d) {"Versions":123}; (e) DeleteMarkers is a string; (f) IsTruncated:true; (g) valid list containing the exact key/version -> (a)-(g) FAIL; only a valid list without the identity -> PASS (FIX_v6 §15 Probe 14)
p14_ok=1
for sub in exit255 empty syntax versions_num dm_string truncated match_key; do
  rc_sub=0
  STUB_LIST_MODE="$sub" RUN_ID="p14_${sub}" "$SCRIPT_DIR/run.sh" SELF_ABSENT_ERR >/dev/null 2>&1 || rc_sub=$?
  man_sub="$SELF_WS/evidence/p14_${sub}/manifest.json"
  stat_sub="$(jq -r '.results[] | select(.id == "SELF_ABSENT_ERR") | .status' "$man_sub" 2>/dev/null || true)"
  if [ $rc_sub -ne 1 ] || [ "$stat_sub" != "FAIL" ]; then
    p14_ok=0
    break
  fi
done

rc_p14_pass=0
STUB_LIST_MODE="pass" RUN_ID="p14_pass" "$SCRIPT_DIR/run.sh" SELF_ABSENT_ERR >/dev/null 2>&1 || rc_p14_pass=$?
man_p14_pass="$SELF_WS/evidence/p14_pass/manifest.json"
stat_p14_pass="$(jq -r '.results[] | select(.id == "SELF_ABSENT_ERR") | .status' "$man_p14_pass" 2>/dev/null || true)"
if [ $rc_p14_pass -ne 0 ] || [ "$stat_p14_pass" != "PASS" ]; then
  p14_ok=0
fi

assert_selftest 14 "HEAD 404 + LIST: (a)-(g) FAIL; only a valid list without the identity -> PASS" \
  '[ $p14_ok -eq 1 ]'

# 15. SELF_FIELD_MISSING: response missing id_tag_real -> assert_response id_tag=0 FAIL
rc_fld=0
RUN_ID="self_field_missing" "$SCRIPT_DIR/run.sh" SELF_FIELD_MISSING >/dev/null 2>&1 || rc_fld=$?
ev_fld="$SELF_WS/evidence/self_field_missing/SELF_FIELD_MISSING/assertions.txt"
fld_assertion_fail=0
if [ -f "$ev_fld" ] && grep -q "FAIL response_id_tag" "$ev_fld"; then
  fld_assertion_fail=1
fi
assert_selftest 15 "SELF_FIELD_MISSING: response missing id_tag_real -> assert_response id_tag=0 FAIL" \
  '[ $rc_fld -eq 1 ] && [ $fld_assertion_fail -eq 1 ]'

# 16. SELF_CLEANUP_FAIL: stub delete-objects returns .Errors, head-bucket 500 -> status ERROR (cleanup_failed), bucket retained
rc_clean=0
RUN_ID="self_clean_fail" "$SCRIPT_DIR/run.sh" SELF_CLEANUP_FAIL >/dev/null 2>&1 || rc_clean=$?
manifest_clean="$SELF_WS/evidence/self_clean_fail/manifest.json"
status_clean="$(jq -r '.results[] | select(.id == "SELF_CLEANUP_FAIL") | .status' "$manifest_clean" 2>/dev/null || true)"
reason_clean="$(jq -r '.results[] | select(.id == "SELF_CLEANUP_FAIL") | .error_reason' "$manifest_clean" 2>/dev/null || true)"
retained_bkt_ok=0
if [ -f "$SELF_WS/retained_buckets.txt" ] && grep -Fxq "b-cleanfail" "$SELF_WS/retained_buckets.txt"; then
  retained_bkt_ok=1
fi
assert_selftest 16 "SELF_CLEANUP_FAIL: delete-objects .Errors -> status ERROR (cleanup_failed), bucket retained" \
  '[ $rc_clean -eq 1 ] && [ "$status_clean" = "ERROR" ] && [ "$reason_clean" = "cleanup_failed" ] && [ $retained_bkt_ok -eq 1 ]'

# 17. SELF_SEQ: four s3 head-object in command substitution and bg -> 4 distinct sequence numbers
rc_seq=0
RUN_ID="self_seq" "$SCRIPT_DIR/run.sh" SELF_SEQ >/dev/null 2>&1 || rc_seq=$?
ev_seq_dir="$SELF_WS/evidence/self_seq/SELF_SEQ/s3"
seq_cnt=0
if [ -d "$ev_seq_dir" ]; then
  seq_cnt="$(find "$ev_seq_dir" -name "*.rc" | sed -n 's|.*/\([0-9]\+\)-.*|\1|p' | sort -u | wc -l)"
fi
assert_selftest 17 "SELF_SEQ: 4 concurrent s3 calls produce 4 distinct atomic sequence numbers" \
  '[ $rc_seq -eq 0 ] && [ "$seq_cnt" -eq 4 ]'

# 18. SELF_DAEMON_RESTART: stub daemon started twice -> two invocation dirs, first marker intact
rc_restart=0
RUN_ID="self_restart" "$SCRIPT_DIR/run.sh" SELF_DAEMON_RESTART >/dev/null 2>&1 || rc_restart=$?
manifest_restart="$SELF_WS/evidence/self_restart/manifest.json"
status_restart="$(jq -r '.results[] | select(.id == "SELF_DAEMON_RESTART") | .status' "$manifest_restart" 2>/dev/null || true)"
ev_restart_dir="$SELF_WS/evidence/self_restart/SELF_DAEMON_RESTART/daemon"
dirs_ok=0
if [ -d "$ev_restart_dir/01-main" ] && [ -d "$ev_restart_dir/02-main" ] && [ -f "$ev_restart_dir/01-main/marker" ]; then
  dirs_ok=1
fi
assert_selftest 18 "SELF_DAEMON_RESTART: two daemon starts produce separate invocation dirs preserving artifacts" \
  '[ $rc_restart -eq 0 ] && [ "$status_restart" = "PASS" ] && [ $dirs_ok -eq 1 ]'

# 19. SELF_CHILD: background shell function with child sleep -> after cleanup, grandchild sleep dead
rc_child=0
RUN_ID="self_child" "$SCRIPT_DIR/run.sh" SELF_CHILD >/dev/null 2>&1 || rc_child=$?
child_pid_file="$SELF_WS/evidence/self_child/SELF_CHILD/child.pid"
child_dead=0
if [ -f "$child_pid_file" ]; then
  c_pid="$(cat "$child_pid_file" 2>/dev/null || echo 0)"
  if [ "$c_pid" -gt 0 ] && ! kill -0 "$c_pid" 2>/dev/null; then
    child_dead=1
  fi
fi
assert_selftest 19 "SELF_CHILD: grandchild process spawned by shell function reaped on cleanup" \
  '[ $rc_child -eq 1 ] && [ $child_dead -eq 1 ]'

# 20. SELF_LARGE_ERR: stub CLI: (a) exit 5; (b) outcome STALE; (c) decision log row1; (d) delete-object exit 1
# Expectation: Case ERROR (large_object_measure_failed), cache valid=false
large_err_ok=1

# (a) exit 5
rc_l_a=0
STUB_CLI_MEASURE_MODE="exit5" RUN_ID="self_large_err_a" "$SCRIPT_DIR/run.sh" SELF_LARGE_ERR >/dev/null 2>&1 || rc_l_a=$?
manifest_a="$SELF_WS/evidence/self_large_err_a/manifest.json"
status_a="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .status' "$manifest_a" 2>/dev/null || true)"
reason_a="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .error_reason' "$manifest_a" 2>/dev/null || true)"
cache_a="$SELF_WS/run/self_large_err_a/large_object.json"
cache_valid_a="$(jq -r '.valid' "$cache_a" 2>/dev/null || echo "missing")"
if [ $rc_l_a -ne 1 ] || [ "$status_a" != "ERROR" ] || [ "$reason_a" != "large_object_measure_failed" ] || [ "$cache_valid_a" != "false" ]; then
  large_err_ok=0
fi

# (b) outcome STALE
rc_l_b=0
STUB_CLI_MEASURE_MODE="stale" RUN_ID="self_large_err_b" "$SCRIPT_DIR/run.sh" SELF_LARGE_ERR >/dev/null 2>&1 || rc_l_b=$?
manifest_b="$SELF_WS/evidence/self_large_err_b/manifest.json"
status_b="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .status' "$manifest_b" 2>/dev/null || true)"
reason_b="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .error_reason' "$manifest_b" 2>/dev/null || true)"
cache_b="$SELF_WS/run/self_large_err_b/large_object.json"
cache_valid_b="$(jq -r '.valid' "$cache_b" 2>/dev/null || echo "missing")"
if [ $rc_l_b -ne 1 ] || [ "$status_b" != "ERROR" ] || [ "$reason_b" != "large_object_measure_failed" ] || [ "$cache_valid_b" != "false" ]; then
  large_err_ok=0
fi

# (c) decision row1
rc_l_c=0
STUB_CLI_MEASURE_MODE="row1" RUN_ID="self_large_err_c" "$SCRIPT_DIR/run.sh" SELF_LARGE_ERR >/dev/null 2>&1 || rc_l_c=$?
manifest_c="$SELF_WS/evidence/self_large_err_c/manifest.json"
status_c="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .status' "$manifest_c" 2>/dev/null || true)"
reason_c="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .error_reason' "$manifest_c" 2>/dev/null || true)"
cache_c="$SELF_WS/run/self_large_err_c/large_object.json"
cache_valid_c="$(jq -r '.valid' "$cache_c" 2>/dev/null || echo "missing")"
if [ $rc_l_c -ne 1 ] || [ "$status_c" != "ERROR" ] || [ "$reason_c" != "large_object_measure_failed" ] || [ "$cache_valid_c" != "false" ]; then
  large_err_ok=0
fi

# (d) delete-object exit 1
rc_l_d=0
STUB_AWS_DEL_ERR=1 RUN_ID="self_large_err_d" "$SCRIPT_DIR/run.sh" SELF_LARGE_ERR >/dev/null 2>&1 || rc_l_d=$?
manifest_d="$SELF_WS/evidence/self_large_err_d/manifest.json"
status_d="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .status' "$manifest_d" 2>/dev/null || true)"
reason_d="$(jq -r '.results[] | select(.id == "SELF_LARGE_ERR") | .error_reason' "$manifest_d" 2>/dev/null || true)"
cache_d="$SELF_WS/run/self_large_err_d/large_object.json"
cache_valid_d="$(jq -r '.valid' "$cache_d" 2>/dev/null || echo "missing")"
if [ $rc_l_d -ne 1 ] || [ "$status_d" != "ERROR" ] || [ "$reason_d" != "large_object_measure_failed" ] || [ "$cache_valid_d" != "false" ]; then
  large_err_ok=0
fi

assert_selftest 20 "Stub CLI: (a) exit 5; (b) outcome STALE; (c) decision log row1; (d) delete-object exit 1 -> Case ERROR and cache valid=false" \
  '[ $large_err_ok -eq 1 ]'

# 21. Report regression probes (V5-09, V5-10)
report_fixtures_ok=1
rep_fix_dir="$SELF_WS/report_fixtures"
mkdir -p "$rep_fix_dir"

# 21a. Fixture COMPLETED without decision log -> report marks missing_decision and omits "All regression checks passed"
fix1="$rep_fix_dir/fix1"
mkdir -p "$fix1/F02/responses" "$fix1/F02/daemon/01-main"
cat << 'EOF' > "$fix1/manifest.json"
{
  "run_id": "fix1_comp_nodec",
  "started_at": "2026-10-06T10:00:00Z",
  "ended_at": "2026-10-06T10:01:00Z",
  "runner_exit_code": 0,
  "summary": {"total": 1, "passed": 1, "failed": 0, "error": 0, "inconclusive": 0, "not_run": 0},
  "results": [{"id": "F02", "status": "PASS", "error_reason": null}]
}
EOF
echo '{"outcome":"COMPLETED","job_id":"job_nodec_1"}' > "$fix1/F02/responses/main.json"
echo '{"job_id":"job_nodec_1","invocation":"main","invocation_id":"01-main"}' > "$fix1/F02/responses/main.meta.json"
: > "$fix1/F02/daemon/01-main/stdout"

rep_fix1_out="$("$SCRIPT_DIR/report.sh" "$fix1" 2>&1)" || true
if ! echo "$rep_fix1_out" | grep -q "missing_decision"; then
  report_fixtures_ok=0
fi
if echo "$rep_fix1_out" | grep -q "All regression checks passed"; then
  report_fixtures_ok=0
fi

# 21b. Fixture main/retry different decisions -> each line has correct decision
fix2="$rep_fix_dir/fix2"
mkdir -p "$fix2/R2/responses" "$fix2/R2/daemon/01-main"
cat << 'EOF' > "$fix2/manifest.json"
{
  "run_id": "fix2_diff_dec",
  "started_at": "2026-10-06T10:00:00Z",
  "ended_at": "2026-10-06T10:01:00Z",
  "runner_exit_code": 0,
  "summary": {"total": 1, "passed": 1, "failed": 0, "error": 0, "inconclusive": 0, "not_run": 0},
  "results": [{"id": "R2", "status": "PASS", "error_reason": null}]
}
EOF
echo '{"outcome":"UNKNOWN","job_id":"job_r2_m"}' > "$fix2/R2/responses/main.json"
echo '{"job_id":"job_r2_m","invocation":"main","invocation_id":"01-main"}' > "$fix2/R2/responses/main.meta.json"
echo '{"outcome":"STALE","job_id":"job_r2_r"}' > "$fix2/R2/responses/retry.json"
echo '{"job_id":"job_r2_r","invocation":"main","invocation_id":"01-main"}' > "$fix2/R2/responses/retry.meta.json"

cat << 'EOF' > "$fix2/R2/daemon/01-main/stdout"
{"event":"transition","job_id":"job_r2_m","decision":"row4b"}
{"event":"transition","job_id":"job_r2_r","decision":"pre_expected_mtime_mismatch"}
EOF

rep_fix2_out="$("$SCRIPT_DIR/report.sh" "$fix2" 2>&1)" || true
if ! echo "$rep_fix2_out" | grep "| R2 |" | grep -q "row4b"; then
  report_fixtures_ok=0
fi
if ! echo "$rep_fix2_out" | grep "| R2 (retry) |" | grep -q "pre_expected_mtime_mismatch"; then
  report_fixtures_ok=0
fi

# 21c. Fixture H8b FAIL lacking helper evidence -> hypotheses inconclusive
fix3="$rep_fix_dir/fix3"
mkdir -p "$fix3/H8b"
cat << 'EOF' > "$fix3/manifest.json"
{
  "run_id": "fix3_h8b_fail",
  "started_at": "2026-10-06T10:00:00Z",
  "ended_at": "2026-10-06T10:01:00Z",
  "runner_exit_code": 1,
  "summary": {"total": 1, "passed": 0, "failed": 1, "error": 0, "inconclusive": 0, "not_run": 0},
  "results": [{"id": "H8b", "status": "FAIL", "error_reason": "helper_not_published"}]
}
EOF
cat << 'EOF' > "$fix3/H8b/observations.json"
{
  "t_old_count": 0,
  "helper_published": false,
  "t_new_disjoint": false,
  "gc_purged_all": false,
  "main_outcome": "UNKNOWN",
  "main_decision": "row8"
}
EOF

rep_fix3_out="$("$SCRIPT_DIR/report.sh" "$fix3" 2>&1)" || true
if ! echo "$rep_fix3_out" | grep "H0" | grep -q "inconclusive"; then
  report_fixtures_ok=0
fi
if ! echo "$rep_fix3_out" | grep "H1b" | grep -q "inconclusive"; then
  report_fixtures_ok=0
fi

# 21d. Directory with >= 3 responses (verifies no SIGPIPE / exit 141 and full report generation)
fix4="$rep_fix_dir/fix4"
mkdir -p "$fix4/L1/responses"
cat << 'EOF' > "$fix4/manifest.json"
{
  "run_id": "fix4_multi_resp",
  "started_at": "2026-10-06T10:00:00Z",
  "ended_at": "2026-10-06T10:01:00Z",
  "runner_exit_code": 0,
  "summary": {"total": 1, "passed": 1, "failed": 0, "error": 0, "inconclusive": 0, "not_run": 0},
  "results": [{"id": "L1", "status": "PASS", "error_reason": null}]
}
EOF
echo '{"outcome":"ALREADY_IN_TARGET"}' > "$fix4/L1/responses/main.json"
echo '{"outcome":"ALREADY_IN_TARGET"}' > "$fix4/L1/responses/r1.json"
echo '{"outcome":"ALREADY_IN_TARGET"}' > "$fix4/L1/responses/r2.json"
echo '{"outcome":"ALREADY_IN_TARGET"}' > "$fix4/L1/responses/r3.json"

rc_fix4=0
rep_fix4_out="$("$SCRIPT_DIR/report.sh" "$fix4" 2>&1)" || rc_fix4=$?
if [ $rc_fix4 -ne 0 ]; then
  report_fixtures_ok=0
fi
if ! echo "$rep_fix4_out" | grep -q "Binary and Harness Checksums"; then
  report_fixtures_ok=0
fi
if ! echo "$rep_fix4_out" | grep -q "| L1 (r3) |"; then
  report_fixtures_ok=0
fi

assert_selftest 21 "Report regression probes: missing_decision violation, per-row decision, H8b inconclusive, >=3 responses no 141" \
  '[ $report_fixtures_ok -eq 1 ]'

# 22. Probe 22: Run on its own a fake case that depends on large objects, empty cache, stub CLI 256 MiB = 2 s, 512 MiB = 6 s
# Start measure on its own, choose 512, selected_duration_ns = sample 512, invocation main starts after measure
rc_p22=0
RUN_ID="self_large_ok" "$SCRIPT_DIR/run.sh" SELF_LARGE_OK >/dev/null 2>&1 || rc_p22=$?
manifest_p22="$SELF_WS/evidence/self_large_ok/manifest.json"
status_p22="$(jq -r '.results[] | select(.id == "SELF_LARGE_OK") | .status' "$manifest_p22" 2>/dev/null || true)"
cache_p22="$SELF_WS/run/self_large_ok/large_object.json"
sel_mib_p22="$(jq -r '.selected_mib // empty' "$cache_p22" 2>/dev/null || true)"
sel_dur_p22="$(jq -r '.selected_duration_ns // empty' "$cache_p22" 2>/dev/null || true)"
meas_by_p22="$(jq -r '.measured_by // empty' "$cache_p22" 2>/dev/null || true)"
inv_id_p22="$(jq -r '.invocation_id // empty' "$cache_p22" 2>/dev/null || true)"
ev_p22_dir="$SELF_WS/evidence/self_large_ok/SELF_LARGE_OK/daemon"

p22_ok=0
if [ $rc_p22 -eq 0 ] && [ "$status_p22" = "PASS" ] && [ "$sel_mib_p22" = "512" ] && \
   [ -n "$sel_dur_p22" ] && [ "$sel_dur_p22" -ge 5000000000 ] && \
   [ "$meas_by_p22" = "SELF_LARGE_OK" ] && [ "$inv_id_p22" = "01-measure" ] && \
   [ -d "$ev_p22_dir/01-measure" ] && [ -d "$ev_p22_dir/02-main" ]; then
  p22_ok=1
fi

assert_selftest 22 "Run on its own a fake case that depends on large objects: starts measure on its own, chooses 512, duration >= 5s, main starts after measure" \
  '[ $p22_ok -eq 1 ]'

# 23. copy_proof.py: metrics before send; metrics after send busy=0; broken JSON; job already present; missing field (FIX_v6 §15 Probe 23)
proof_fix_dir="$SELF_WS/copy_proof_fixtures"
mkdir -p "$proof_fix_dir"

# (1) metrics before send -> rc 1
echo '{"event":"metrics","ts":"2023-11-14T22:13:20Z","busy_workers":1,"inflight":1}' > "$proof_fix_dir/f1.log"
rc_p23_1=0
python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$proof_fix_dir/f1.log" --job "j1" --after-ns 1700000000000000000 >/dev/null 2>&1 || rc_p23_1=$?

# (2) metrics after send busy=0 -> rc 1
echo '{"event":"metrics","ts":"2023-11-14T22:13:21Z","busy_workers":0,"inflight":1}' > "$proof_fix_dir/f2.log"
rc_p23_2=0
python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$proof_fix_dir/f2.log" --job "j1" --after-ns 1700000000000000000 >/dev/null 2>&1 || rc_p23_2=$?

# (3) broken JSON -> rc 2
echo '{"event":"metrics"' > "$proof_fix_dir/f3.log"
rc_p23_3=0
python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$proof_fix_dir/f3.log" --job "j1" --after-ns 1700000000000000000 >/dev/null 2>&1 || rc_p23_3=$?

# (4) job already present -> rc 3
cat << 'EOF' > "$proof_fix_dir/f4.log"
{"event":"metrics","ts":"2023-11-14T22:13:21Z","busy_workers":1,"inflight":1}
{"event":"transition","job_id":"j1"}
EOF
rc_p23_4=0
python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$proof_fix_dir/f4.log" --job "j1" --after-ns 1700000000000000000 >/dev/null 2>&1 || rc_p23_4=$?

# (5) missing field -> rc 2
echo '{"event":"metrics","ts":"2023-11-14T22:13:21Z","inflight":1}' > "$proof_fix_dir/f5.log"
rc_p23_5=0
python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$proof_fix_dir/f5.log" --job "j1" --after-ns 1700000000000000000 >/dev/null 2>&1 || rc_p23_5=$?

# (6) metrics after send busy>=1 + job missing -> rc 0
echo '{"event":"metrics","ts":"2023-11-14T22:13:21Z","busy_workers":1,"inflight":1}' > "$proof_fix_dir/f6.log"
rc_p23_6=0
python3 "$SCRIPT_DIR/copy_proof.py" --stdout "$proof_fix_dir/f6.log" --job "j1" --after-ns 1700000000000000000 >/dev/null 2>&1 || rc_p23_6=$?

p23_ok=0
if [ $rc_p23_1 -eq 1 ] && [ $rc_p23_2 -eq 1 ] && [ $rc_p23_3 -eq 2 ] && \
   [ $rc_p23_4 -eq 3 ] && [ $rc_p23_5 -eq 2 ] && [ $rc_p23_6 -eq 0 ]; then
  p23_ok=1
fi

assert_selftest 23 "copy_proof.py: metrics before send (1), busy=0 (1), broken JSON (2), job already present (3), missing field (2), valid (0)" \
  '[ $p23_ok -eq 1 ]'

# 24. Async timing: CLI stub finishes right after the poll is satisfied -> timing.json has every field, overlap=false -> INCONCLUSIVE, not FAIL (FIX_v6 §15 Probe 24)
rc_p24=0
RUN_ID="self_async_timing" "$SCRIPT_DIR/run.sh" SELF_ASYNC_TIMING >/dev/null 2>&1 || rc_p24=$?
manifest_p24="$SELF_WS/evidence/self_async_timing/manifest.json"
status_p24="$(jq -r '.results[] | select(.id == "SELF_ASYNC_TIMING") | .status' "$manifest_p24" 2>/dev/null || true)"
timing_p24="$SELF_WS/evidence/self_async_timing/SELF_ASYNC_TIMING/timing.json"

p24_ok=0
if [ "$status_p24" = "INCONCLUSIVE" ] && [ -f "$timing_p24" ]; then
  p24_overlap="$(jq -r '.overlap' "$timing_p24" 2>/dev/null || echo "")"
  p24_main="$(jq -r '.main_name // empty' "$timing_p24" 2>/dev/null || echo "")"
  p24_job="$(jq -r '.job_id // empty' "$timing_p24" 2>/dev/null || echo "")"
  p24_inv="$(jq -r '.invocation_id // empty' "$timing_p24" 2>/dev/null || echo "")"
  p24_act="$(jq -r '.action // empty' "$timing_p24" 2>/dev/null || echo "")"
  p24_tact="$(jq -r '.t_action_ns // 0' "$timing_p24" 2>/dev/null || echo 0)"
  p24_trecv="$(jq -r '.t_recv_ns // 0' "$timing_p24" 2>/dev/null || echo 0)"
  p24_proof="$(jq -r '.proof.metrics_line // empty' "$timing_p24" 2>/dev/null || echo "")"

  if [ "$p24_overlap" = "false" ] && [ -n "$p24_main" ] && [ -n "$p24_job" ] && \
     [ -n "$p24_inv" ] && [ -n "$p24_act" ] && [ "$p24_tact" -gt 0 ] && \
     [ "$p24_trecv" -gt 0 ] && [ -n "$p24_proof" ]; then
    p24_ok=1
  fi
fi

assert_selftest 24 "Async timing: CLI stub finishes right after the poll is satisfied -> timing.json has every field, overlap=false -> INCONCLUSIVE, not FAIL" \
  '[ $p24_ok -eq 1 ]'

# 25. F20 drop: metrics log_records_dropped:0, no shutdown_forced -> FAIL (FIX_v6 §15 Probe 25)
rc_p25=0
RUN_ID="self_f20_nodrop" "$SCRIPT_DIR/run.sh" SELF_F20_NODROP >/dev/null 2>&1 || rc_p25=$?
manifest_p25="$SELF_WS/evidence/self_f20_nodrop/manifest.json"
status_p25="$(jq -r '.results[] | select(.id == "SELF_F20_NODROP") | .status' "$manifest_p25" 2>/dev/null || true)"

assert_selftest 25 "F20 drop: metrics log_records_dropped:0, no shutdown_forced -> FAIL" \
  '[ $rc_p25 -eq 1 ] && [ "$status_p25" = "FAIL" ]'

# 26. L3 fixture: reader stops while the FIFO is empty, wchan has no pipe_write -> INCONCLUSIVE writer_not_blocked, not PASS (FIX_v6 §15 Probe 26)
rc_p26=0
RUN_ID="self_l3_fixture" "$SCRIPT_DIR/run.sh" SELF_L3_FIXTURE >/dev/null 2>&1 || rc_p26=$?
manifest_p26="$SELF_WS/evidence/self_l3_fixture/manifest.json"
status_p26="$(jq -r '.results[] | select(.id == "SELF_L3_FIXTURE") | .status' "$manifest_p26" 2>/dev/null || true)"
ev_p26="$SELF_WS/evidence/self_l3_fixture/SELF_L3_FIXTURE/assertions.txt"
p26_inc_ok=0
if [ -f "$ev_p26" ] && grep -q "writer_not_blocked" "$ev_p26"; then
  p26_inc_ok=1
fi

assert_selftest 26 "L3 fixture: reader stops while the FIFO is empty, wchan has no pipe_write -> INCONCLUSIVE writer_not_blocked, not PASS" \
  '[ "$status_p26" = "INCONCLUSIVE" ] && [ "$status_p26" != "PASS" ] && [ $p26_inc_ok -eq 1 ]'

# 27. Tail grammar: (a) different prefix with the same marker/count; (b) oid without a numeric suffix; (c) head oid mixed in; (d) missing manifest field; (e) multipart P ≠ <key>.<upload_id>; (f) multipart head_size ≠ 0 (FIX_v6 §15 Probe 27)
p27_rm_file="$SELF_WS/p27_rados_rm.txt"
rm -f "$p27_rm_file"
p27_fix_dir="$SELF_WS/p27_fixtures"
mkdir -p "$p27_fix_dir"

p27_ok=0
(
  source "$SCRIPT_DIR/lib.sh"
  export STUB_RADOS_RM_FILE="$p27_rm_file"
  export CURRENT_CASE_DIR="$p27_fix_dir"

  base_stat='{"accounted_size":67108864,"manifest":{"head_size":4194304,"rules":[{"val":{"stripe_max_size":4194304}}],"prefix":"test_pfx","tail_placement":{"bucket":{"marker":"test_mkr"},"placement_rule":"default-placement"}}}'

  # (a) different prefix with the same marker/count:
  echo "$base_stat" > "$p27_fix_dir/stat_a.json"
  cat << RL > "$p27_fix_dir/radoslist_a.txt"
test_mkr_obj_a
test_mkr__shadow_OTHER_PFX1
test_mkr__shadow_OTHER_PFX2
RL
  export STUB_OBJECT_STAT_FILE="$p27_fix_dir/stat_a.json"
  export STUB_RADOSLIST_FILE="$p27_fix_dir/radoslist_a.txt"
  rc_a=0
  out_a="$(get_proven_tail_set "b" "obj_a" atomic 0 0 "" "" "" "" "" "a" 2>&1)" || rc_a=$?

  # (b) oid without a numeric suffix:
  echo "$base_stat" > "$p27_fix_dir/stat_b.json"
  cat << RL > "$p27_fix_dir/radoslist_b.txt"
test_mkr_obj_b
test_mkr__shadow_test_pfx_nonnumeric
RL
  export STUB_OBJECT_STAT_FILE="$p27_fix_dir/stat_b.json"
  export STUB_RADOSLIST_FILE="$p27_fix_dir/radoslist_b.txt"
  rc_b=0
  out_b="$(get_proven_tail_set "b" "obj_b" atomic 0 0 "" "" "" "" "" "b" 2>&1)" || rc_b=$?

  # (c) head oid mixed in:
  echo "$base_stat" > "$p27_fix_dir/stat_c.json"
  cat << RL > "$p27_fix_dir/radoslist_c.txt"
test_mkr_obj_c
test_mkr_other_obj
test_mkr__shadow_test_pfx1
RL
  export STUB_OBJECT_STAT_FILE="$p27_fix_dir/stat_c.json"
  export STUB_RADOSLIST_FILE="$p27_fix_dir/radoslist_c.txt"
  rc_c=0
  out_c="$(get_proven_tail_set "b" "obj_c" atomic 0 0 "" "" "" "" "" "c" 2>&1)" || rc_c=$?

  # (d) missing manifest field:
  echo '{"accounted_size":67108864,"manifest":{"prefix":"test_pfx"}}' > "$p27_fix_dir/stat_d.json"
  export STUB_OBJECT_STAT_FILE="$p27_fix_dir/stat_d.json"
  export STUB_RADOSLIST_FILE="$p27_fix_dir/radoslist_a.txt"
  rc_d=0
  out_d="$(get_proven_tail_set "b" "obj_d" atomic 0 0 "" "" "" "" "" "d" 2>&1)" || rc_d=$?

  # (e) multipart P != <key>.<upload_id>:
  echo '{"accounted_size":67108864,"manifest":{"head_size":0,"rules":[{"val":{"stripe_max_size":16777216}}],"prefix":"wrong_prefix","tail_placement":{"bucket":{"marker":"test_mkr"},"placement_rule":"default-placement"}}}' > "$p27_fix_dir/stat_e.json"
  export STUB_OBJECT_STAT_FILE="$p27_fix_dir/stat_e.json"
  export STUB_RADOSLIST_FILE="$p27_fix_dir/radoslist_a.txt"
  rc_e=0
  out_e="$(get_proven_tail_set "b" "obj_e" multipart 4 16777216 "up123" "" "" "" "" "e" 2>&1)" || rc_e=$?

  # (f) multipart head_size != 0:
  echo '{"accounted_size":67108864,"manifest":{"head_size":4096,"rules":[{"val":{"stripe_max_size":16777216}}],"prefix":"obj_f.up123","tail_placement":{"bucket":{"marker":"test_mkr"},"placement_rule":"default-placement"}}}' > "$p27_fix_dir/stat_f.json"
  export STUB_OBJECT_STAT_FILE="$p27_fix_dir/stat_f.json"
  export STUB_RADOSLIST_FILE="$p27_fix_dir/radoslist_a.txt"
  rc_f=0
  out_f="$(get_proven_tail_set "b" "obj_f" multipart 4 16777216 "up123" "" "" "" "" "f" 2>&1)" || rc_f=$?

  if [ $rc_a -ne 0 ] && [[ "$out_a" == *"tail_not_proven"* ]] && \
     [ $rc_b -ne 0 ] && [[ "$out_b" == *"tail_not_proven"* ]] && \
     [ $rc_c -ne 0 ] && [[ "$out_c" == *"tail_not_proven"* ]] && \
     [ $rc_d -ne 0 ] && [[ "$out_d" == *"tail_not_proven"* ]] && \
     [ $rc_e -ne 0 ] && [[ "$out_e" == *"tail_not_proven"* ]] && \
     [ $rc_f -ne 0 ] && [[ "$out_f" == *"tail_not_proven"* ]]; then
    exit 0
  fi
  exit 1
) && p27_ok=1 || p27_ok=0

p27_rm_called=0
[ -f "$p27_rm_file" ] && [ -s "$p27_rm_file" ] && p27_rm_called=1

assert_selftest 27 "Tail grammar: (a)-(f) return tail_not_proven, stub rados rm is not called" \
  '[ $p27_ok -eq 1 ] && [ $p27_rm_called -eq 0 ]'

# 28. H8b: helper rc0 but mtime differs from G1; helper rc0 with a different md5; GC rc != 0; response {}; main COMPLETED; main STALE; missing stderr line in the expected branch (FIX_v6 §15 Probe 28)

# (1) helper rc0 but mtime differs from G1 -> INCONCLUSIVE
rc_p28_1=0
STUB_H8B_MODE="mtime_diff" RUN_ID="p28_1" "$SCRIPT_DIR/run.sh" SELF_H8B >/dev/null 2>&1 || rc_p28_1=$?
stat_p28_1="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_1/manifest.json" 2>/dev/null || true)"

# (2) helper rc0 with a different md5 -> INCONCLUSIVE
rc_p28_2=0
STUB_H8B_MODE="md5_mismatch" RUN_ID="p28_2" "$SCRIPT_DIR/run.sh" SELF_H8B >/dev/null 2>&1 || rc_p28_2=$?
stat_p28_2="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_2/manifest.json" 2>/dev/null || true)"

# (3) GC rc != 0 -> ERROR
rc_p28_3=0
STUB_H8B_MODE="gc_err" RUN_ID="p28_3" "$SCRIPT_DIR/run.sh" SELF_H8B >"$SELF_WS/p28_3.log" 2>&1 || rc_p28_3=$?
stat_p28_3="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_3/manifest.json" 2>/dev/null || true)"

# (4) response {} -> FAIL
rc_p28_4=0
STUB_H8B_MODE="resp_empty" RUN_ID="p28_4" "$SCRIPT_DIR/run.sh" SELF_H8B >/dev/null 2>&1 || rc_p28_4=$?
stat_p28_4="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_4/manifest.json" 2>/dev/null || true)"

# (5) main COMPLETED -> INCONCLUSIVE (not a class FAIL)
rc_p28_5=0
STUB_H8B_MODE="completed" RUN_ID="p28_5" "$SCRIPT_DIR/run.sh" SELF_H8B >/dev/null 2>&1 || rc_p28_5=$?
stat_p28_5="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_5/manifest.json" 2>/dev/null || true)"

# (6) main STALE -> INCONCLUSIVE with retry.json
rc_p28_6=0
STUB_H8B_MODE="stale" RUN_ID="p28_6" "$SCRIPT_DIR/run.sh" SELF_H8B >/dev/null 2>&1 || rc_p28_6=$?
stat_p28_6="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_6/manifest.json" 2>/dev/null || true)"
has_retry_p28_6=0
[ -f "$SELF_WS/evidence/p28_6/SELF_H8B/responses/retry.json" ] && has_retry_p28_6=1

# (7) missing stderr line in the expected branch -> FAIL
rc_p28_7=0
STUB_H8B_MODE="missing_stderr" RUN_ID="p28_7" "$SCRIPT_DIR/run.sh" SELF_H8B >/dev/null 2>&1 || rc_p28_7=$?
stat_p28_7="$(jq -r '.results[] | select(.id == "SELF_H8B") | .status' "$SELF_WS/evidence/p28_7/manifest.json" 2>/dev/null || true)"

p28_ok=0
if [ "$stat_p28_1" = "INCONCLUSIVE" ] && \
   [ "$stat_p28_2" = "INCONCLUSIVE" ] && \
   [ "$stat_p28_3" = "ERROR" ] && \
   [ "$stat_p28_4" = "FAIL" ] && \
   [ "$stat_p28_5" = "INCONCLUSIVE" ] && \
   [ "$stat_p28_6" = "INCONCLUSIVE" ] && [ $has_retry_p28_6 -eq 1 ] && \
   [ "$stat_p28_7" = "FAIL" ]; then
  p28_ok=1
fi

assert_selftest 28 "H8b: mtime_diff (INC), md5_mismatch (INC), gc_err (ERR), resp_empty (FAIL), COMPLETED (INC), STALE (INC+retry), missing_stderr (FAIL)" \
  '[ $p28_ok -eq 1 ]'

# 29. Report identity: key 'a' vs 'aa'; key with metachar 'a.b*[x]'; 'null' vs version ID; two generations of the same key; restart with the same label + repeated job ID in two invocations (FIX_v6 §15 Probe 29)
p29_run_dir="$SELF_WS/evidence/p29_run"
mkdir -p "$p29_run_dir"
cat <<'EOF' > "$p29_run_dir/manifest.json"
{
  "run_id": "p29_run",
  "ceph_version": "18.2.5",
  "objectstore": "bluestore",
  "scratch_device": "/dev/sdX",
  "runner_exit_code": 0,
  "results": [
    {"id": "P29", "status": "PASS", "error_reason": null}
  ],
  "not_executed": []
}
EOF

p29_case_dir="$p29_run_dir/P29"
mkdir -p "$p29_case_dir/responses" "$p29_case_dir/daemon/01-main" "$p29_case_dir/daemon/02-main"

# 1. Responses and metas:
# (a) key "a" vs "aa"
cat <<'EOF' > "$p29_case_dir/responses/resp_a.json"
{"outcome": "COMPLETED", "job_id": "job_a", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_a.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_a", "bucket": "b1", "key": "a", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

cat <<'EOF' > "$p29_case_dir/responses/resp_aa.json"
{"outcome": "COMPLETED", "job_id": "job_aa", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_aa.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_aa", "bucket": "b1", "key": "aa", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

# (b) key with metachar "a.b*[x]"
cat <<'EOF' > "$p29_case_dir/responses/resp_meta.json"
{"outcome": "COMPLETED", "job_id": "job_meta", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_meta.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_meta", "bucket": "b1", "key": "a.b*[x]", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

# (c) null vs version ID
cat <<'EOF' > "$p29_case_dir/responses/resp_null.json"
{"outcome": "COMPLETED", "job_id": "job_null", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_null.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_null", "bucket": "b1", "key": "obj_v", "version": "null", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

cat <<'EOF' > "$p29_case_dir/responses/resp_v1.json"
{"outcome": "COMPLETED", "job_id": "job_v1", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_v1.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_v1", "bucket": "b1", "key": "obj_v", "version": "v1", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

# (d) two generations same key: response for gen_obj
cat <<'EOF' > "$p29_case_dir/responses/resp_gen.json"
{"outcome": "COMPLETED", "job_id": "job_gen", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_gen.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_gen", "bucket": "b1", "key": "gen_obj", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

# (e) restart same label + repeated job ID in two invocations
cat <<'EOF' > "$p29_case_dir/responses/resp_inv1.json"
{"outcome": "COMPLETED", "job_id": "dup_job", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_inv1.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "dup_job", "bucket": "b1", "key": "k_inv1", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

cat <<'EOF' > "$p29_case_dir/responses/resp_inv2.json"
{"outcome": "COMPLETED", "job_id": "dup_job", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_inv2.meta.json"
{"invocation": "main", "invocation_id": "02-main", "job_id": "dup_job", "bucket": "b1", "key": "k_inv2", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

# (f) missing invocation and missing S3
cat <<'EOF' > "$p29_case_dir/responses/resp_missing.json"
{"outcome": "COMPLETED", "job_id": "job_missing", "mtime_ns": "100"}
EOF
cat <<'EOF' > "$p29_case_dir/responses/resp_missing.meta.json"
{"invocation": "main", "job_id": "job_missing", "bucket": "b1", "key": "missing_obj", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

# 2. Daemon logs:
echo '{"event": "transition", "job_id": "dup_job", "decision": "row1"}' > "$p29_case_dir/daemon/01-main/stdout"
echo '{"event": "transition", "job_id": "dup_job", "decision": "row5"}' > "$p29_case_dir/daemon/02-main/stdout"

# 3. s3_assertions.jsonl
cat <<'EOF' > "$p29_case_dir/s3_assertions.jsonl"
{"seq": "0001", "label": "s3_object", "bucket": "b1", "key": "a", "version": "-", "phase": "final", "status": "PASS", "actual": "STANDARD/md5_a", "expected": "STANDARD/md5_a"}
{"seq": "0002", "label": "s3_object", "bucket": "b1", "key": "aa", "version": "-", "phase": "final", "status": "PASS", "actual": "COLD/md5_aa", "expected": "COLD/md5_aa"}
{"seq": "0003", "label": "s3_object", "bucket": "b1", "key": "a.b*[x]", "version": "-", "phase": "final", "status": "PASS", "actual": "COLD/md5_meta", "expected": "COLD/md5_meta"}
{"seq": "0004", "label": "s3_object", "bucket": "b1", "key": "aXb1x", "version": "-", "phase": "final", "status": "PASS", "actual": "STANDARD/md5_regex_match", "expected": "STANDARD/md5_regex_match"}
{"seq": "0005", "label": "s3_object", "bucket": "b1", "key": "obj_v", "version": "null", "phase": "final", "status": "PASS", "actual": "STANDARD/md5_null", "expected": "STANDARD/md5_null"}
{"seq": "0006", "label": "s3_object", "bucket": "b1", "key": "obj_v", "version": "v1", "phase": "final", "status": "PASS", "actual": "COLD/md5_v1", "expected": "COLD/md5_v1"}
{"seq": "0007", "label": "s3_object", "bucket": "b1", "key": "gen_obj", "version": "-", "phase": "final", "status": "PASS", "actual": "STANDARD/gen1", "expected": "STANDARD/gen1"}
{"seq": "0008", "label": "s3_object", "bucket": "b1", "key": "gen_obj", "version": "-", "phase": "final", "status": "PASS", "actual": "COLD/gen2", "expected": "COLD/gen2"}
EOF

report_p29="$("$SCRIPT_DIR/report.sh" "$p29_run_dir")"

p29_ok=0
has_a="$(echo "$report_p29" | grep 'resp_a' | grep -F '| a: STANDARD/md5_a |' || true)"
has_aa="$(echo "$report_p29" | grep 'resp_aa' | grep -F '| aa: COLD/md5_aa |' || true)"
has_meta="$(echo "$report_p29" | grep 'resp_meta' | grep -F '| a.b*[x]: COLD/md5_meta |' || true)"
has_null="$(echo "$report_p29" | grep 'resp_null' | grep -F '| obj_v(null): STANDARD/md5_null |' || true)"
has_v1="$(echo "$report_p29" | grep 'resp_v1' | grep -F '| obj_v(v1): COLD/md5_v1 |' || true)"
has_gen="$(echo "$report_p29" | grep 'resp_gen' | grep -F '| gen_obj: COLD/gen2 |' || true)"
has_inv1="$(echo "$report_p29" | grep 'resp_inv1' | grep -F '| row1 |' || true)"
has_inv2="$(echo "$report_p29" | grep 'resp_inv2' | grep -F '| row5 |' || true)"
has_missing="$(echo "$report_p29" | grep 'resp_missing' | grep -F '| missing_invocation |' | grep -F '| missing |' || true)"

if [ -n "$has_a" ] && [ -n "$has_aa" ] && [ -n "$has_meta" ] && \
   [ -n "$has_null" ] && [ -n "$has_v1" ] && [ -n "$has_gen" ] && \
   [ -n "$has_inv1" ] && [ -n "$has_inv2" ] && [ -n "$has_missing" ]; then
  p29_ok=1
fi

assert_selftest 29 "Report identity: key a vs aa; metachar a.b*[x]; null vs version ID; two generations; restart dup job ID" \
  '[ $p29_ok -eq 1 ]'

# 30. Report regression: forbidden decision in the first fill request (ramp summary outcome UNKNOWN); log has a broken JSON line after assertion found; decision appears only at shutdown (FIX_v6 §15 Probe 30)
p30_run_dir="$SELF_WS/evidence/self_probe30"
p30_case_dir="$p30_run_dir/P30_CASE"
mkdir -p "$p30_case_dir/daemon/01-main" "$p30_case_dir/ramp" "$p30_case_dir/responses"

# Part A: Decision appearing only at shutdown is resolved after stop
sleep 30 &
p30_dpid=$!
echo "$p30_dpid" > "$p30_case_dir/daemon/01-main/pid"
touch "$p30_case_dir/daemon/01-main/stdout" "$p30_case_dir/daemon/01-main/stderr"
echo '{"shutdown_grace_ms": 1000}' > "$p30_case_dir/daemon/01-main/config.json"
printf "%s\t%s\t%s\t%s\n" "$p30_dpid" "$p30_dpid" "01-main" "$p30_case_dir/daemon/01-main" > "$p30_case_dir/daemons.tsv"

p30_had_pending=0
(
  source "$SCRIPT_DIR/lib.sh"
  export CURRENT_CASE_DIR="$p30_case_dir"
  export CURRENT_DAEMON_INV_ID="01-main"
  export CURRENT_DAEMON_INVOCATION="main"
  export CURRENT_DAEMON_INV_DIR="$p30_case_dir/daemon/01-main"
  export DAEMON_PID="$p30_dpid"
  REGISTERED_DAEMON_PIDS["$p30_dpid"]="$p30_dpid"

  # Assert decision while daemon is running but before decision logged -> pending
  assert_decision "01-main" "job_shutdown" "rc_ok"
)
[ -f "$p30_case_dir/pending_decisions.tsv" ] && grep -q "job_shutdown" "$p30_case_dir/pending_decisions.tsv" && p30_had_pending=1

# Decision appears at shutdown
echo '{"event": "transition", "job_id": "job_shutdown", "decision": "rc_ok"}' >> "$p30_case_dir/daemon/01-main/stdout"
kill "$p30_dpid" 2>/dev/null || true
wait "$p30_dpid" 2>/dev/null || true
echo 0 > "$p30_case_dir/daemon/01-main/exit_code"

# Resolve pending decisions
(
  source "$SCRIPT_DIR/lib.sh"
  export CURRENT_CASE_DIR="$p30_case_dir"
  export CURRENT_DAEMON_INV_ID="01-main"
  export CURRENT_DAEMON_INVOCATION="main"
  export CURRENT_DAEMON_INV_DIR="$p30_case_dir/daemon/01-main"
  export DAEMON_PID="$p30_dpid"

  resolve_pending_decisions "01-main" "$p30_case_dir/daemon/01-main"
)

p30_pending_resolved=0
if [ $p30_had_pending -eq 1 ] && [ -f "$p30_case_dir/assertions.txt" ] && grep -q "PASS.*decision.*rc_ok" "$p30_case_dir/assertions.txt" 2>/dev/null; then
  if [ ! -f "$p30_case_dir/pending_decisions.tsv" ] || [ ! -s "$p30_case_dir/pending_decisions.tsv" ]; then
    p30_pending_resolved=1
  fi
fi

# Part B: Malformed log line AFTER assertion found + ramp summary with outcome UNKNOWN
echo "THIS_IS_A_MALFORMED_JSON_LOG_LINE" >> "$p30_case_dir/daemon/01-main/stdout"

cat <<'EOF' > "$p30_case_dir/ramp/fill.summary.json"
{
  "items_total": 1,
  "transition_attempts": 1,
  "items_by_final": {"UNKNOWN": 1},
  "transition_attempts_by_outcome": {"UNKNOWN": 1}
}
EOF

cat <<'EOF' > "$p30_case_dir/responses/main.json"
{"outcome": "COMPLETED", "job_id": "job_shutdown"}
EOF
cat <<'EOF' > "$p30_case_dir/responses/main.meta.json"
{"invocation": "main", "invocation_id": "01-main", "job_id": "job_shutdown", "bucket": "b1", "key": "k1", "version": "", "op": "transition", "t_send_ns": 1, "t_recv_ns": 2, "cli_rc": 0}
EOF

cat <<'EOF' > "$p30_run_dir/manifest.json"
{
  "run_id": "self_probe30",
  "started_at": "2026-10-07T00:00:00Z",
  "ended_at": "2026-10-07T00:01:00Z",
  "source_revision": "test",
  "ceph_version": "18.2.5",
  "objectstore": "bluestore",
  "scratch_device": "/scratch",
  "runner_exit_code": 0,
  "summary": {"total": 1, "passed": 1, "failed": 0, "error": 0, "inconclusive": 0, "not_run": 0},
  "results": [{"id": "P30_CASE", "status": "PASS"}],
  "not_executed": []
}
EOF

report_p30="$("$SCRIPT_DIR/report.sh" "$p30_run_dir")"

p30_violations_ok=0
has_ramp_viol="$(echo "$report_p30" | grep -F "ramp summary" | grep -F "UNKNOWN" || true)"
has_log_viol="$(echo "$report_p30" | grep -F "log_invalid" || true)"
no_all_passed=0
if ! echo "$report_p30" | grep -Fq "All regression checks passed"; then
  no_all_passed=1
fi

if [ $p30_pending_resolved -eq 1 ] && [ -n "$has_ramp_viol" ] && [ -n "$has_log_viol" ] && [ $no_all_passed -eq 1 ]; then
  p30_violations_ok=1
fi

assert_selftest 30 "Report regression: forbidden decision in the first fill request; broken JSON log; pending decision resolved after stop" \
  '[ $p30_violations_ok -eq 1 ]'

# 31. Cleanup: stub LIST retained hangs; stub ceph osd metadata hangs; mode never; restart with a different grace (FIX_v6 §15 Probe 31)
touch "$SELF_WS/ceph.conf"
rc_bounded=0
CEPH_BIN="$STUBS_DIR" CEPH_CONF="$SELF_WS/ceph.conf" \
  IT_CLEANUP="never" IT_CLEANUP_CMD_TIMEOUT_S=1 IT_MANIFEST_CMD_TIMEOUT_S=1 IT_SELFTEST_STUB_S3=1 \
  RUN_ID="self_cleanup_bounded" "$SCRIPT_DIR/run.sh" SELF_CLEANUP_BOUNDED >/dev/null 2>&1 || rc_bounded=$?

manifest_bounded="$SELF_WS/evidence/self_cleanup_bounded/manifest.json"
retained_bounded="$SELF_WS/evidence/self_cleanup_bounded/SELF_CLEANUP_BOUNDED/retained_buckets.txt"
objstore_bounded="$(jq -r '.objectstore' "$manifest_bounded" 2>/dev/null || echo "")"
ec_first="$(cat "$SELF_WS/evidence/self_cleanup_bounded/SELF_CLEANUP_BOUNDED/daemon/01-first/exit_code" 2>/dev/null || echo "")"
ec_second="$(cat "$SELF_WS/evidence/self_cleanup_bounded/SELF_CLEANUP_BOUNDED/daemon/02-second/exit_code" 2>/dev/null || echo "")"
no_daemon_exit_file="$(test ! -f "$SELF_WS/evidence/self_cleanup_bounded/SELF_CLEANUP_BOUNDED/daemon.exit_code" && echo 1 || echo 0)"

bounded_ok=0
if [ -f "$manifest_bounded" ] && \
   [[ "$objstore_bounded" == unknown* ]] && \
   grep -q "retained_list_error" "$retained_bounded" 2>/dev/null && \
   [ "$ec_first" = "0" ] && \
   [ "$ec_second" != "127" ] && \
   [ "$no_daemon_exit_file" -eq 1 ]; then
  bounded_ok=1
fi

assert_selftest 31 "Cleanup: stub LIST retained hangs; stub ceph osd metadata hangs; mode never; restart with a different grace" \
  '[ $bounded_ok -eq 1 ]'

# 32. wire_decode.py: golden V3, V4 decode every field correctly; frame 13 byte outcome 10; wrong magic; reserved != 0; wrong payload_len; LP out of bounds; flags bit 3; extra bytes (FIX_v6 §15 Probe 32)
p32_ok=0
if python3 -c '
import sys
sys.path.insert(0, "'"$SCRIPT_DIR"'")
from wire_decode import decode_response

# Golden V3
v3_hex = "52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000"
v3 = decode_response(bytes.fromhex(v3_hex))
assert v3["outcome"] == 2
assert v3["snapshot_flags"] == 7
assert v3["error_code"] == 0
assert v3["mtime_ns"] == "1789203252479380042"
assert v3["olh_epoch"] == "0"
assert v3["size"] == 1048576
assert v3["duration_us"] == 2500000
assert v3["storage_class"] == "COLD"
assert v3["job_id"] == "job-1"
assert v3["message"] == ""

# Golden V4
v4_hex = "52475754018100000000004e04030000ffffff8318d486e40ae47f620000000000000000000000000000100000000000000004b0000000085354414e44415244000000056a6f622d310000000d6d74696d65206368616e676564"
v4 = decode_response(bytes.fromhex(v4_hex))
assert v4["outcome"] == 4
assert v4["snapshot_flags"] == 3
assert v4["error_code"] == -125
assert v4["mtime_ns"] == "1789203265966341986"
assert v4["olh_epoch"] == "0"
assert v4["size"] == 4096
assert v4["duration_us"] == 1200
assert v4["storage_class"] == "STANDARD"
assert v4["job_id"] == "job-1"
assert v4["message"] == "mtime changed"

def must_fail(b, desc):
    try:
        decode_response(bytes(b))
        sys.stderr.write(f"FAILED: did not raise ValueError for {desc}\n")
        sys.exit(1)
    except ValueError:
        pass

# 13 byte frame outcome 10
must_fail(bytes.fromhex("5247575401810000000000010a"), "13-byte frame outcome 10")

v3_b = bytearray(bytes.fromhex(v3_hex))

# wrong magic
b = bytearray(v3_b)
b[0:4] = b"BADM"
must_fail(b, "wrong magic")

# header reserved != 0
b = bytearray(v3_b)
b[6] = 1
must_fail(b, "header reserved != 0")

# payload reserved != 0
b = bytearray(v3_b)
b[14] = 1
must_fail(b, "payload reserved != 0")

# wrong payload_len
b = bytearray(v3_b)
b[11] = 0x50
must_fail(b, "wrong payload_len")

# LP out of bounds
b = bytearray(v3_b)
b[55] = 0xFF
must_fail(b, "LP out of bounds")

# flags bit 3 set
b = bytearray(v3_b)
b[13] |= 0x08
must_fail(b, "flags bit 3 set")

# byte thua
b = bytearray(v3_b)
b.append(0x00)
b[11] += 1
must_fail(b, "trailing bytes")
'; then
  p32_ok=1
fi

assert_selftest 32 "wire_decode.py: golden V3, V4 decode correctly; frame 13b, magic, reserved, payload_len, LP, flags bit 3, extra bytes raise ValueError" \
  '[ $p32_ok -eq 1 ]'

# 33. package_evidence.sh: fixture has ceph.conf; absolute symlink; file contains a stub secret value (FIX_v6 §15 Probe 33)
p33_ws="$(mktemp -d "$SELF_WS/p33_test.XXXXXX")"

# Base clean fixture with manifest.json
mkdir -p "$p33_ws/clean_run/P1"
cat <<EOF > "$p33_ws/clean_run/manifest.json"
{
  "run_id": "clean_run",
  "started_at": "2026-10-07T00:00:00Z",
  "ended_at": "2026-10-07T00:01:00Z",
  "source_revision": "test",
  "ceph_version": "18.2.5",
  "objectstore": "bluestore",
  "scratch_device": "/scratch",
  "runner_exit_code": 0,
  "summary": {"total": 1, "passed": 1, "failed": 0, "error": 0, "inconclusive": 0, "not_run": 0},
  "results": [{"id": "P1", "status": "PASS"}],
  "not_executed": []
}
EOF
echo "sample data" > "$p33_ws/clean_run/P1/data.txt"
(cd "$p33_ws/clean_run/P1" && ln -s data.txt rel_link.txt)

# (a) Fixture has ceph.conf -> exit 1, lists file
mkdir -p "$p33_ws/ceph_run"
cp -r "$p33_ws/clean_run/." "$p33_ws/ceph_run/"
touch "$p33_ws/ceph_run/ceph.conf"
rc_p33_ceph=0
err_p33_ceph="$("$SCRIPT_DIR/package_evidence.sh" "$p33_ws/ceph_run" "$p33_ws/out_ceph" 2>&1)" || rc_p33_ceph=$?

# (b) Fixture has absolute symlink -> exit 1, lists file
mkdir -p "$p33_ws/sym_run/P1"
cp -r "$p33_ws/clean_run/." "$p33_ws/sym_run/"
ln -s /etc/hosts "$p33_ws/sym_run/P1/abs_link.txt"
rc_p33_sym=0
err_p33_sym="$("$SCRIPT_DIR/package_evidence.sh" "$p33_ws/sym_run" "$p33_ws/out_sym" 2>&1)" || rc_p33_sym=$?

# (c) Fixture contains secret stub value -> exit 1, lists match
mkdir -p "$p33_ws/sec_run/P1"
cp -r "$p33_ws/clean_run/." "$p33_ws/sec_run/"
echo "key = AQAA12345678901234567890==" > "$p33_ws/sec_run/P1/secret.txt"
rc_p33_sec=0
err_p33_sec="$("$SCRIPT_DIR/package_evidence.sh" "$p33_ws/sec_run" "$p33_ws/out_sec" 2>&1)" || rc_p33_sec=$?

# (d) Clean fixture -> exit 0, package_verify.txt OK
rc_p33_clean=0
"$SCRIPT_DIR/package_evidence.sh" "$p33_ws/clean_run" "$p33_ws/out_clean" >/dev/null 2>&1 || rc_p33_clean=$?

p33_ok=0
if [ $rc_p33_ceph -eq 1 ] && echo "$err_p33_ceph" | grep -q "ceph.conf" && \
   [ $rc_p33_sym -eq 1 ] && echo "$err_p33_sym" | grep -q "Absolute symlink" && \
   [ $rc_p33_sec -eq 1 ] && echo "$err_p33_sec" | grep -q "secret scan failed" && \
   [ $rc_p33_clean -eq 0 ] && [ -f "$p33_ws/out_clean/package_verify.txt" ] && \
   grep -q "status=OK" "$p33_ws/out_clean/package_verify.txt"; then
  p33_ok=1
fi

assert_selftest 33 "package_evidence.sh: fixture has ceph.conf; absolute symlink; secret stub exit 1; clean fixture exit 0, verify OK" \
  '[ $p33_ok -eq 1 ]'

echo "=========================================================="
echo " Selftest Execution Finished: $PASS_CNT Passed, $FAIL_CNT Failed"
echo "=========================================================="

if [ $FAIL_CNT -gt 0 ]; then
  exit 1
fi
exit 0
