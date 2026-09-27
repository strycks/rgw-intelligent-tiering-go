#!/usr/bin/env bash
# selftest.sh — Integration harness self-test suite per FIX_v4 §6.7.
#
# Responsibility: Verifies run.sh execution model, exit code semantics,
# error handling, signals, resource cleanup, lock exclusivity, log_poll.py,
# registry consistency, and report generation in an isolated environment.
# Inputs/Outputs: Runs run.sh with IT_SELFTEST=1 in isolated tmpdir -> exit 0 on all 12 PASS.
# Ownership: Integration harness verification suite.
# What it does NOT do: Does not connect to Ceph or S3.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SELF_WS="$(mktemp -d /tmp/it_selftest_ws.XXXXXX)"
trap 'rm -rf "$SELF_WS"' EXIT

export IT_SELFTEST=1
export IT_WS="$SELF_WS"
export PATH="/usr/bin:/bin:$PATH"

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
echo " Starting Integration Harness Selftest (FIX_v4 §6.7)"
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
status_err="$(jq -r '.results[] | select(.id == "SELF_ERROR") | .status' "$manifest")"
err_ev="$SELF_WS/evidence/self_err/SELF_ERROR"
unreach_cnt="$(grep -c 'unreachable_after_error' "$err_ev/assertions.txt" 2>/dev/null || true)"
assert_selftest 4 "SELF_ERROR -> exit 1, status ERROR, code after false aborted" \
  '[ $rc_err -eq 1 ] && [ "$status_err" = "ERROR" ] && [ "$unreach_cnt" -eq 0 ]'

# 5. SELF_NOSTATUS -> exit 1, status ERROR (no_status)
rc_nostat=0
RUN_ID="self_nostat" "$SCRIPT_DIR/run.sh" SELF_NOSTATUS >/dev/null 2>&1 || rc_nostat=$?
manifest="$SELF_WS/evidence/self_nostat/manifest.json"
status_nostat="$(jq -r '.results[] | select(.id == "SELF_NOSTATUS") | .status' "$manifest")"
reason_nostat="$(jq -r '.results[] | select(.id == "SELF_NOSTATUS") | .error_reason' "$manifest")"
assert_selftest 5 "SELF_NOSTATUS -> exit 1, status ERROR with no_status reason" \
  '[ $rc_nostat -eq 1 ] && [ "$status_nostat" = "ERROR" ] && [ "$reason_nostat" = "no_status" ]'

# 6. SELF_SIGNAL SELF_PASS -> exit 1; SELF_SIGNAL is ERROR (signal); SELF_PASS in not_executed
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
assert_selftest 6 "SELF_SIGNAL -> runner handles signal, aborts suite, valid manifest" \
  '[ $rc_sig -eq 1 ] && [ "$status_sig" = "ERROR" ] && [ "$reason_sig" = "signal" ] && [ "$not_exec" = "true" ] && [ "$unreach_sig" -eq 0 ] && [ $valid_json -eq 1 ]'

# 7. SELF_BG -> all registered PIDs dead, stopped PID resumed and reaped
rc_bg=0
RUN_ID="self_bg" "$SCRIPT_DIR/run.sh" SELF_BG >/dev/null 2>&1 || rc_bg=$?
sleep_pids="$(pgrep -f 'sleep 300' || true)"
assert_selftest 7 "SELF_BG -> background and stopped PIDs completely reaped" \
  '[ $rc_bg -eq 1 ] && [ -z "$sleep_pids" ]'

# 8. SELF_BUCKET_FAIL SELF_BUCKET_PASS -> FAIL bucket kept, PASS bucket deleted; always deletes both
rm -f "$SELF_WS/deleted_buckets"
IT_CLEANUP="pass" RUN_ID="self_bkt_pass" "$SCRIPT_DIR/run.sh" SELF_BUCKET_FAIL SELF_BUCKET_PASS >/dev/null 2>&1 || true
del_pass_mode="$(cat "$SELF_WS/deleted_buckets" 2>/dev/null || true)"

rm -f "$SELF_WS/deleted_buckets"
IT_CLEANUP="always" RUN_ID="self_bkt_always" "$SCRIPT_DIR/run.sh" SELF_BUCKET_FAIL SELF_BUCKET_PASS >/dev/null 2>&1 || true
del_always_mode="$(cat "$SELF_WS/deleted_buckets" 2>/dev/null || true)"

assert_selftest 8 "Bucket cleanup: pass-mode keeps failed bucket; always-mode deletes both" \
  'echo "$del_pass_mode" | grep -qv "b-fail" && echo "$del_pass_mode" | grep -q "b-pass" && echo "$del_always_mode" | grep -q "b-fail" && echo "$del_always_mode" | grep -q "b-pass"'

# 9. Lock exclusivity: external flock causes daemon_start to return error -> case ERROR; lock file & inode untouched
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

source "$SCRIPT_DIR/lib.sh"
export CASE_ID="SELF_LOCK"
export RUN_ID="lock_test"
export CURRENT_CASE_DIR="$SELF_WS/evidence/lock_test/SELF_LOCK"
mkdir -p "$CURRENT_CASE_DIR"
lock_start_rc=0
daemon_start "sleep" "/dev/null" >/dev/null 2>&1 || lock_start_rc=$?

kill -KILL "$holder_pid" 2>/dev/null || true
wait "$holder_pid" 2>/dev/null || true

new_inode="$(stat -c '%i' "$lock_dir/transition.lock" 2>/dev/null || echo "0")"
assert_selftest 9 "Lock exclusivity: external flock blocks daemon_start without inode change" \
  '[ $lock_start_rc -ne 0 ] && [ "$orig_inode" = "$new_inode" ]'

# 10. log_poll.py assertions
log_test_dir="$SELF_WS/log_poll_test"
mkdir -p "$log_test_dir"

# 10a. Delayed 1s line -> found (exit 0)
f_delayed="$log_test_dir/delayed.log"
: > "$f_delayed"
( sleep 1; echo '{"event":"transition","job_id":"job1","decision":"row5"}' >> "$f_delayed" ) &
rc_lp_delay=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_delayed" --job "job1" --deadline-s 3 >/dev/null 2>&1 || rc_lp_delay=$?

# 10b. job job.1* does not match jobX1 -> exit 1
f_regex="$log_test_dir/regex.log"
echo '{"event":"transition","job_id":"jobX1","decision":"row5"}' > "$f_regex"
rc_lp_regex=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_regex" --job "job.1*" --deadline-s 0.2 >/dev/null 2>&1 || rc_lp_regex=$?

# 10c. Invalid JSON line -> exit 2 even when match is before it
f_invalid="$log_test_dir/invalid.log"
echo '{"event":"transition","job_id":"job_match","decision":"row5"}' > "$f_invalid"
echo "NOT_JSON_LINE" >> "$f_invalid"
rc_lp_inv=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_invalid" --job "job_match" --deadline-s 0.2 >/dev/null 2>&1 || rc_lp_inv=$?

# 10d. Final metrics log_records_dropped=12 + --after-stop -> exit 10
f_dropped="$log_test_dir/dropped.log"
echo '{"event":"metrics","log_records_dropped":12}' > "$f_dropped"
rc_lp_drop=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_dropped" --job "job_missing" --deadline-s 0.2 --after-stop >/dev/null 2>&1 || rc_lp_drop=$?

# 10e. No drops -> exit 1
f_nodrop="$log_test_dir/nodrop.log"
echo '{"event":"metrics","log_records_dropped":0}' > "$f_nodrop"
rc_lp_nodrop=0
python3 "$SCRIPT_DIR/log_poll.py" --file "$f_nodrop" --job "job_missing" --deadline-s 0.2 --after-stop >/dev/null 2>&1 || rc_lp_nodrop=$?

# 10f. event=metrics having matching job_id -> not treated as found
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

# 12. report.sh generates valid report for evidence directory
rep_ev_dir="$SELF_WS/evidence/self_pass"
report_out=""
rc_rep=0
report_out="$("$SCRIPT_DIR/report.sh" "$rep_ev_dir" 2>&1)" || rc_rep=$?
rep_has_summary=0
echo "$report_out" | grep -q "Summary" && rep_has_summary=1
assert_selftest 12 "report.sh generates valid markdown with summary" \
  '[ $rc_rep -eq 0 ] && [ $rep_has_summary -eq 1 ]'

echo "=========================================================="
echo " Selftest Execution Finished: $PASS_CNT Passed, $FAIL_CNT Failed"
echo "=========================================================="

if [ $FAIL_CNT -gt 0 ]; then
  exit 1
fi
exit 0
