#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Offline harness validation for rgw-tiering-agent integration test runner (no Ceph required).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.5 and docs/PLANS/gc/FIX_v1.md section 7.5.
# Key Invariant: Tests runner validation, exit codes, and result enforcement across all failure/success modes.
# Boundary: Pure offline shell test; runs without Ceph, RADOS, or daemon dependencies.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "=== Step 1: Running itlib_selftest.py ==="
python3 "${SCRIPT_DIR}/itlib_selftest.py"
echo "itlib_selftest.py passed!"

echo "=== Step 1b: Verify run.sh and report.py registries match ==="
python3 -c '
import re, sys

with open("'"${SCRIPT_DIR}"'/run.sh") as f:
    run_content = f.read()
m_run = re.search(r"DEFAULT_REGISTRY=\(\s*([^)]+)\)", run_content)
if not m_run:
    sys.exit("Could not find DEFAULT_REGISTRY in run.sh")
run_reg = [x.strip("\x22\x27\t ") for x in m_run.group(1).split() if x.strip("\x22\x27\t ")]

with open("'"${SCRIPT_DIR}"'/report.py") as f:
    report_content = f.read()
m_rep = re.search(r"INTEGRATION_REGISTRY\s*=\s*\[([^\]]+)\]", report_content)
if not m_rep:
    sys.exit("Could not find INTEGRATION_REGISTRY in report.py")
rep_reg = [x.strip("\x22\x27\t ,") for x in m_rep.group(1).split() if x.strip("\x22\x27\t ,")]

if run_reg != rep_reg:
    sys.exit(f"Registry mismatch:\nrun.sh: {run_reg}\nreport.py: {rep_reg}")
print(f"Registry match: {len(run_reg)} cases verified.")
'

echo "=== Step 1c: Syntax check cases/gc.sh and cases/wo.sh ==="
bash -n "${SCRIPT_DIR}/cases/gc.sh"
bash -n "${SCRIPT_DIR}/cases/wo.sh"
echo "cases/gc.sh and cases/wo.sh syntax OK"

echo "=== Step 2: Running runner selftests ==="

TMP_WS=$(mktemp -d /tmp/agent-selftest.XXXXXX)
trap 'rm -rf "$TMP_WS"' EXIT

export WS="$TMP_WS"
export RUN_ID="selftest-$(date +%s)"
export CEPH_BUILD="/mock/ceph-build"
export RGW_ENDPOINT="http://fake"
source "${SCRIPT_DIR}/evlib.sh"
source "${SCRIPT_DIR}/lib.sh"

mkdir -p "${WS}/bin" "${WS}/run" "${WS}/fake-s3"
export FAKE_S3_DIR="${WS}/fake-s3"
export PATH="${WS}/bin:${PATH}"

cat <<'EOF' > "${WS}/bin/aws"
#!/usr/bin/env python3
import sys, os, json, shutil

fake_dir = os.environ.get("FAKE_S3_DIR", "")
if not fake_dir:
    sys.stderr.write("FAKE_S3_DIR not set\n")
    sys.exit(1)

os.makedirs(fake_dir, exist_ok=True)
log_file = os.path.join(fake_dir, "aws.log")
with open(log_file, "a") as f:
    f.write(" ".join(sys.argv[1:]) + "\n")

args = sys.argv[1:]
subcmd = None
opts = {}
i = 0
while i < len(args):
    arg = args[i]
    if arg == "s3api":
        i += 1
        if i < len(args):
            subcmd = args[i]
        i += 1
        continue
    if arg.startswith("--"):
        opt_name = arg[2:]
        if "=" in opt_name:
            k, v = opt_name.split("=", 1)
            opts[k] = v
        elif i + 1 < len(args) and not args[i+1].startswith("--"):
            opts[opt_name] = args[i+1]
            i += 1
        else:
            opts[opt_name] = True
    i += 1

bucket = opts.get("bucket", "")
key = opts.get("key", "")
bkt_dir = os.path.join(fake_dir, bucket) if bucket else ""
uploads_dir = os.path.join(bkt_dir, ".uploads") if bkt_dir else ""

if subcmd == "get-bucket-versioning":
    sys.exit(0)

elif subcmd == "put-object":
    os.makedirs(bkt_dir, exist_ok=True)
    obj_path = os.path.join(bkt_dir, key)
    os.makedirs(os.path.dirname(obj_path), exist_ok=True)
    with open(obj_path, "w") as f:
        f.write("dummy")
    print(json.dumps({"ETag": "\"dummy\""}))
    sys.exit(0)

elif subcmd == "delete-object":
    if bkt_dir and key:
        obj_path = os.path.join(bkt_dir, key)
        if os.path.exists(obj_path):
            os.remove(obj_path)
    print("{}")
    sys.exit(0)

elif subcmd == "create-multipart-upload":
    os.makedirs(uploads_dir, exist_ok=True)
    uid = f"mp-{len(os.listdir(uploads_dir)) + 1}"
    up_path = os.path.join(uploads_dir, uid)
    with open(up_path, "w") as f:
        json.dump({"Key": key, "UploadId": uid}, f)
    print(json.dumps({"UploadId": uid, "Key": key}))
    sys.exit(0)

elif subcmd == "abort-multipart-upload":
    uid = opts.get("upload-id", "")
    if uploads_dir and uid:
        up_path = os.path.join(uploads_dir, uid)
        if os.path.exists(up_path):
            os.remove(up_path)
    print("{}")
    sys.exit(0)

elif subcmd == "list-multipart-uploads":
    uploads = []
    prefix = opts.get("prefix", "")
    if uploads_dir and os.path.exists(uploads_dir):
        for f in sorted(os.listdir(uploads_dir)):
            try:
                with open(os.path.join(uploads_dir, f)) as ufile:
                    data = json.load(ufile)
                    if not prefix or data.get("Key", "").startswith(prefix):
                        uploads.append(data)
            except Exception:
                pass
    out = {"Uploads": uploads} if uploads else {}
    print(json.dumps(out))
    sys.exit(0)

elif subcmd == "list-objects-v2":
    prefix = opts.get("prefix", "")
    contents = []
    if bkt_dir and os.path.exists(bkt_dir):
        for root, dirs, files in os.walk(bkt_dir):
            if ".uploads" in dirs:
                dirs.remove(".uploads")
            for fname in sorted(files):
                rel = os.path.relpath(os.path.join(root, fname), bkt_dir)
                if not prefix or rel.startswith(prefix):
                    contents.append({"Key": rel})
    out = {"Contents": contents} if contents else {}
    print(json.dumps(out))
    sys.exit(0)

elif subcmd == "list-buckets":
    prefix = opts.get("prefix", "")
    bkts = []
    if os.path.exists(fake_dir):
        for entry in sorted(os.listdir(fake_dir)):
            full = os.path.join(fake_dir, entry)
            if os.path.isdir(full) and entry != ".uploads" and not entry.startswith("."):
                if not prefix or entry.startswith(prefix):
                    bkts.append({"Name": entry})
    print(json.dumps({"Buckets": bkts}))
    sys.exit(0)

elif subcmd == "delete-bucket":
    if bkt_dir and os.path.exists(bkt_dir):
        shutil.rmtree(bkt_dir)
    print("{}")
    sys.exit(0)

else:
    print("{}")
    sys.exit(0)
EOF
chmod +x "${WS}/bin/aws"

# Create mock it-omap binary in WS/bin if needed
touch "${WS}/bin/it-omap"
chmod +x "${WS}/bin/it-omap"

echo "=== Step 2a: Mock it-omap fault injection and helper validation ==="
cat <<'EOF' > "${WS}/bin/mock-it-omap"
#!/usr/bin/env python3
# Mock it-omap for selftest: serves one ACTIVE control ".b_inst" and fails on demand via MOCK_FAIL.
import json, os, sys
args = sys.argv[1:]
mode = args[0]
opts = dict(zip(args[1::2], args[2::2]))
pool, oid, key_hex = opts.get("--pool"), opts.get("--oid", ""), opts.get("--key-hex", "")
kind = "control" if (pool == "tiering-control" and oid == ".b_inst") else "data"
for spec in filter(None, os.environ.get("MOCK_FAIL", "").split(",")):
    parts = spec.split(":")
    if parts[0] == mode and parts[1] == pool and (len(parts) < 3 or parts[2] == kind):
        sys.stderr.write("mock rados error\n")
        sys.exit(1)
if mode == "ls":
    oids = json.loads(os.environ.get("MOCK_SCHED_OIDS", "[]")) if pool == "tiering-schedule" else []
    print(json.dumps({"oids": oids}))
    sys.exit(0)
if kind == "control":
    fields = {"bucket_name": "b", "shard_version": "0", "num_shards": "1",
              "reshard_status": "ACTIVE", "target_num_shards": "1"}
    name = bytes.fromhex(key_hex).decode()
    if name in fields:
        print(json.dumps({"object_exists": True, "key_present": True, "value_hex": fields[name].encode().hex()}))
    else:
        print(json.dumps({"object_exists": True, "key_present": False, "value_hex": ""}))
    sys.exit(0)
present = pool == "tiering-schedule" and key_hex == os.environ.get("MOCK_SCHED_KEY_HEX", "")
print(json.dumps({"object_exists": present, "key_present": present, "value_hex": "31" if present else ""}))
EOF
chmod +x "${WS}/bin/mock-it-omap"

(
  export IT_OMAP_BIN="${WS}/bin/mock-it-omap"
  export ITLIB_PY="${SCRIPT_DIR}/itlib.py"
  source "${SCRIPT_DIR}/lib.sh"
  init_case "SELFTEST"

  echo "--- Testing failure matrix F1..F8 ---"
  run_f() {
    local label="$1"
    shift
    set +e
    "$@" > /dev/null 2>&1
    local rc=$?
    set -e
    if [[ "$rc" -eq 0 ]]; then
      echo "FAIL: $label unexpectedly succeeded (rc=0)" >&2
      exit 1
    fi
    echo "  OK: $label rc=$rc"
  }

  dummy_var=""
  MOCK_FAIL="get:tiering-state:data" run_f "F1 state_raw_inst data fail" state_raw_inst dummy_var ns b_inst 6b31
  MOCK_FAIL="get:tiering-cnt" run_f "F2 cnt_raw_inst cnt fail" cnt_raw_inst dummy_var ns b_inst 6b31 1
  MOCK_FAIL="get:tiering-schedule" run_f "F3 schedule_has_inst sched fail" schedule_has_inst dummy_var ns 5 b_inst 6b31
  MOCK_FAIL="get:tiering-control:control" run_f "F4 schedule_has_inst ctrl fail" schedule_has_inst dummy_var ns 5 b_inst 6b31
  MOCK_FAIL="ls:tiering-schedule" run_f "F5 schedule_days_inst ls fail" schedule_days_inst dummy_var ns b_inst 6b31
  MOCK_SCHED_OIDS='["5..b_inst.0.0"]' MOCK_FAIL="get:tiering-schedule" run_f "F6 schedule_days_inst get fail" schedule_days_inst dummy_var ns b_inst 6b31
  MOCK_FAIL="get:tiering-control:control" run_f "F7 control_fields_inst ctrl fail" control_fields_inst dummy_var ns b_inst
  MOCK_FAIL="ls:tiering-cnt" run_f "F8 bucket_oids_inst ls fail" bucket_oids_inst dummy_var tiering-cnt ns b_inst

  echo "--- Testing success paths G1..G4 ---"
  out=""
  schedule_has_inst out ns 5 b_inst 6b31
  jq -e '.key_present == false and .oid == "5..b_inst.0.0"' <<< "$out" >/dev/null
  echo "  OK: G1 schedule_has_inst absent"

  MOCK_SCHED_KEY_HEX="6b31" schedule_has_inst out ns 5 b_inst 6b31
  jq -e '.key_present == true' <<< "$out" >/dev/null
  echo "  OK: G2 schedule_has_inst present"

  MOCK_SCHED_OIDS='["5..b_inst.0.0"]' MOCK_SCHED_KEY_HEX="6b31" schedule_days_inst out ns b_inst 6b31
  jq -e '. == [5]' <<< "$out" >/dev/null
  echo "  OK: G3 schedule_days_inst [5]"

  cnt_raw_inst out ns b_inst 6b31 1
  jq -e '.key_present == false' <<< "$out" >/dev/null
  echo "  OK: G4 cnt_raw_inst absent"

  echo "--- Testing key_jobs_summary L1..L4 ---"
  cat <<'EOF' > "${WS}/l1.log"
{"event":"job","key_hex":"6b31","path":"gc","result":"committed","state_deleted":true,"counters_deleted":1}
{"event":"job","key_hex":"6b31","path":"no_data","result":"committed"}
{"event":"job","key_hex":"6b32","path":"k0"}
{"event":"pass_summary"}
EOF
  s1=$(key_jobs_summary "${WS}/l1.log" "6b31")
  jq -e '.total == 2 and .gc_count == 1 and .first_path == "gc" and .other_not_no_data == 0 and .gc.counters_deleted == 1' <<< "$s1" >/dev/null
  echo "  OK: L1 key_jobs_summary gc committed"

  cat <<'EOF' > "${WS}/l2.log"
{"event":"job","key_hex":"6b31","path":"gc","result":"dropped"}
{"event":"job","key_hex":"6b31","path":"gc","result":"committed"}
EOF
  s2=$(key_jobs_summary "${WS}/l2.log" "6b31")
  jq -e '.gc_count == 2 and .gc == null' <<< "$s2" >/dev/null
  echo "  OK: L2 key_jobs_summary multiple gc"

  cat <<'EOF' > "${WS}/l3.log"
{"event":"job","key_hex":"6b31","path":"gc","result":"committed"}
{"event":"job","key_hex":"6b31","path":"k0","result":"committed"}
EOF
  s3=$(key_jobs_summary "${WS}/l3.log" "6b31")
  jq -e '.other_not_no_data == 1' <<< "$s3" >/dev/null
  echo "  OK: L3 key_jobs_summary other not no_data"

  cat <<'EOF' > "${WS}/l4.log"
{"event":"job","key_hex":"6b31","path":"no_data","result":"dropped"}
EOF
  s4=$(key_jobs_summary "${WS}/l4.log" "6b31")
  jq -e '.other_not_no_data == 1 and .gc_count == 0 and .first_path == "no_data"' <<< "$s4" >/dev/null
  echo "  OK: L4 key_jobs_summary no_data dropped"
)

MOCK_CASES_DIR="${WS}/mock_cases"
mkdir -p "$MOCK_CASES_DIR"

SCENARIOS_RUN=0
LAST_RUN_ID=""

run_scenario() {
  local desc="$1"
  local cid="$2"
  local case_fn_body="$3"
  local expected_status="$4"
  local expected_exit="$5"
  local run_arg="${6:-$cid}"

  SCENARIOS_RUN=$((SCENARIOS_RUN + 1))
  echo "Testing scenario: $desc..."

  # Setup fresh case file
  cat <<EOF > "${MOCK_CASES_DIR}/mock.sh"
#!/usr/bin/env bash
${cid//-/_}() {
${case_fn_body}
}
EOF

  local run_id="run-$(date -u +%s%N)"
  local out_file="${WS}/${run_id}.out"
  local actual_exit=0

  set +e
  RUN_ID="$run_id" IT_REQUIRE_DAEMONS=0 IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "$run_arg" > "$out_file" 2>&1
  actual_exit=$?
  set -e

  # Verify exit code
  if [[ "$actual_exit" -ne "$expected_exit" ]]; then
    echo "FAIL [$desc]: expected exit code $expected_exit, got $actual_exit" >&2
    cat "$out_file" >&2
    exit 1
  fi

  # Verify output status string if not an argument rejection
  if [[ -n "$expected_status" ]]; then
    if ! grep -q -- "--- ${expected_status} ${cid}" "$out_file"; then
      echo "FAIL [$desc]: expected status '--- ${expected_status} ${cid}' in output" >&2
      cat "$out_file" >&2
      exit 1
    fi
  fi

  LAST_RUN_ID="$run_id"
  echo "  OK: $desc (exit=$actual_exit, status=${expected_status:-none})"
}

# 1. Valid PASS -> --- PASS, exit 0
run_scenario "valid PASS" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  write_result "I-CAS-01" "PASS"
' "PASS" 0

# 2. FAIL (one ok=false) -> --- FAIL, exit 1
run_scenario "FAIL one ok=false" "I-CAS-01" '
  record_assertion "assert1" "1" "2" "false"
  write_result "I-CAS-01" "FAIL"
' "FAIL" 1

# 3. false command in case -> ERROR, exit 2
run_scenario "false command mid-case" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  false
  write_result "I-CAS-01" "PASS"
' "ERROR" 2

# 4. result not recorded -> ERROR, exit 2
run_scenario "no result written" "I-CAS-01" '
  :
' "ERROR" 2

# 5. Corrupt JSON -> ERROR, exit 2
run_scenario "JSON hong" "I-CAS-01" '
  mkdir -p "${WS}/it/${RUN_ID}/results"
  echo "{broken json" > "${WS}/it/${RUN_ID}/results/I-CAS-01.json"
' "ERROR" 2

# 6. wrong .id -> ERROR, exit 2
run_scenario "wrong .id" "I-CAS-01" '
  record_assertion "assert1" "1" "1" "true"
  write_result "WRONG-ID" "PASS"
' "ERROR" 2

# 7. PASS with ok=false -> ERROR, exit 2
run_scenario "PASS but with ok=false" "I-CAS-01" '
  record_assertion "assert1" "1" "2" "false"
  # Force status to PASS despite false assertion
  CURRENT_STATUS="PASS"
  write_result "I-CAS-01" "PASS"
' "ERROR" 2

# 8. NOT_RUN without reason -> ERROR, exit 2
run_scenario "NOT_RUN without reason" "I-CAS-01" '
  write_result "I-CAS-01" "NOT_RUN" ""
' "ERROR" 2

# 9. Unknown ID on command line -> exit 2, runs no case
run_scenario "unknown ID on command line" "UNKNOWN-ID-99" '
  :
' "" 2 "UNKNOWN-ID-99"

# 10. OBSERVED for non-O-01 ID -> ERROR, exit 2
run_scenario "OBSERVED for ID other than O-01" "I-CAS-01" '
  record_assertion "obs1" "obs" "obs" "true"
  write_result "I-CAS-01" "OBSERVED"
' "ERROR" 2

# 11. helper error schedule -> ERROR, exit 2
export IT_OMAP_BIN="${WS}/bin/mock-it-omap"
export ITLIB_PY="${SCRIPT_DIR}/itlib.py"
export MOCK_FAIL="get:tiering-schedule"
run_scenario "helper schedule error" "I-GC-01" '
  init_case I-GC-01
  local s
  schedule_has_inst s ns 5 b_inst 6b31
  assert_eq x false "$(jq -r .key_present <<< "$s")"
  write_result I-GC-01 "$CURRENT_STATUS"
' "ERROR" 2

res_file="${WS}/it/${LAST_RUN_ID}/results/I-GC-01.json"
if [[ -f "$res_file" ]]; then
  if jq -e '.assertions[]? | select(.name == "x" and .ok == true)' "$res_file" >/dev/null 2>&1; then
    echo "FAIL [helper schedule error]: result file contains assertion x with ok=true" >&2
    exit 1
  fi
fi
unset MOCK_FAIL

# 12. drain error listing -> ERROR, exit 2
cat <<'EOF' > "${WS}/bin/rgw-tiering-agent"
#!/usr/bin/env bash
echo '{"event":"job","key_hex":"6b31","path":"gc","result":"committed"}'
exit 0
EOF
chmod +x "${WS}/bin/rgw-tiering-agent"

export MOCK_FAIL="ls:tiering-schedule"
run_scenario "drain listing error" "I-GC-01" '
  init_case I-GC-01
  gc_drain drain b_inst 6b31 5 4
  write_result I-GC-01 PASS
' "ERROR" 2
unset MOCK_FAIL

# 13. dependency not PASS -> dependent case NOT_RUN
SCENARIOS_RUN=$((SCENARIOS_RUN + 1))
echo "Testing scenario: dependency not PASS..."
run_id="run-dep-$(date -u +%s%N)"
cat <<EOF > "${MOCK_CASES_DIR}/mock.sh"
#!/usr/bin/env bash
I_E2E_01() {
  record_assertion "a" "1" "2" "false"
  write_result "I-E2E-01" "FAIL"
}
I_E2E_02() {
  record_assertion "a" "1" "1" "true"
  write_result "I-E2E-02" "PASS"
}
EOF
out_dep="${WS}/dep.out"
set +e
RUN_ID="$run_id" IT_REQUIRE_DAEMONS=0 IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "I-E2E-01" "I-E2E-02" > "$out_dep" 2>&1
dep_exit=$?
set -e
if ! grep -q -- "--- NOT_RUN I-E2E-02" "$out_dep"; then
  echo "FAIL [dependency not PASS]: expected '--- NOT_RUN I-E2E-02' in output" >&2
  cat "$out_dep" >&2
  exit 1
fi
echo "  OK: dependency not PASS (status=NOT_RUN)"

echo "=== Step 3: Running new M6 selftest scenarios (§8.8) ==="

# S1. cleanup-runs-on-error
TMP_T="${WS}/cleanup_test_dir"
mkdir -p "$TMP_T"
run_scenario "cleanup-runs-on-error" "I-CAS-01" "
  register_cleanup c1 -- touch '${TMP_T}/c1'
  false
  write_result I-CAS-01 PASS
" "ERROR" 2

if [[ -f "${TMP_T}/c1" ]]; then
  cl_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-c1.rc")
  if [[ "$cl_rc" -eq 0 ]]; then
    echo "OK: cleanup-runs-on-error"
  else
    echo "FAIL: cleanup-runs-on-error: 01-c1.rc=$cl_rc != 0" >&2
    exit 1
  fi
else
  echo "FAIL: cleanup-runs-on-error: ${TMP_T}/c1 does not exist" >&2
  exit 1
fi

# S2. cleanup-failure-is-error
run_scenario "cleanup-failure-is-error" "I-CAS-01" "
  register_cleanup c1 -- false
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
if [[ "$err_reason" == "cleanup failed" ]]; then
  echo "OK: cleanup-failure-is-error"
else
  echo "FAIL: cleanup-failure-is-error: error_reason='$err_reason' (expected 'cleanup failed')" >&2
  exit 1
fi

# S3. bg-leak-detected
cp /bin/sleep "${WS}/bin/rgw-tiering-agent"
chmod +x "${WS}/bin/rgw-tiering-agent"
run_scenario "bg-leak-detected" "I-CAS-01" "
  local bg_p
  start_bg agent_leak bg_p --keep -- '${WS}/bin/rgw-tiering-agent' 300
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
rem_pids=($(ev_pids_by_exe_name "rgw-tiering-agent"))
if [[ "$err_reason" == "leaked process"* && ${#rem_pids[@]} -eq 0 ]]; then
  echo "OK: bg-leak-detected"
else
  echo "FAIL: bg-leak-detected: error_reason='$err_reason', rem_pids='${rem_pids[*]}'" >&2
  exit 1
fi

# S4. timeout-runs-cleanup
TMP_TIMEOUT_CLEAN="${TMP_T}/timeout_cleaned"
rm -f "$TMP_TIMEOUT_CLEAN"
run_id="run-timeout-$(date -u +%s%N)"
cat <<EOF > "${MOCK_CASES_DIR}/mock.sh"
#!/usr/bin/env bash
I_CAS_01() {
  register_cleanup c_timeout -- touch '${TMP_TIMEOUT_CLEAN}'
  sleep 30
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
}
EOF
out_timeout="${WS}/timeout.out"
set +e
RUN_ID="$run_id" IT_REQUIRE_DAEMONS=0 IT_CASE_TIMEOUT=2 IT_CASES_DIR="$MOCK_CASES_DIR" bash "${SCRIPT_DIR}/run.sh" "I-CAS-01" > "$out_timeout" 2>&1
timeout_exit=$?
set -e

if grep -q -- "--- ERROR I-CAS-01" "$out_timeout" && [[ -f "$TMP_TIMEOUT_CLEAN" ]]; then
  echo "OK: timeout-runs-cleanup"
else
  echo "FAIL: timeout-runs-cleanup: timeout_cleaned file missing or not ERROR" >&2
  cat "$out_timeout" >&2
  exit 1
fi

# S5. pids-by-exe-long-name
cp /bin/sleep "${WS}/bin/rgw-tier-transitiond"
chmod +x "${WS}/bin/rgw-tier-transitiond"
"${WS}/bin/rgw-tier-transitiond" 30 &
trans_pid=$!
sleep 0.2

found_pids=($(ev_pids_by_exe_name "rgw-tier-transitiond"))
trunc_pids=($(ev_pids_by_exe_name "rgw-tier-transi"))
stop_pid "$trans_pid" "${WS}/bin/rgw-tier-transitiond"

if [[ "${found_pids[*]}" == *"$trans_pid"* && ${#trunc_pids[@]} -eq 0 ]]; then
  echo "OK: pids-by-exe-long-name"
else
  echo "FAIL: pids-by-exe-long-name: found='${found_pids[*]}', trunc='${trunc_pids[*]}'" >&2
  exit 1
fi

# S6. capture-raw-evidence
(
  source "${SCRIPT_DIR}/lib.sh"
  init_case "I-CAS-01"
  v=""
  capture v c1 -- bash -c 'echo dummy > "$ITLIB_RAW_DIR/01-x.out"; echo hi'
  found_raw=0
  for ev in "${CURRENT_EVIDENCE[@]}"; do
    if [[ "$ev" == "results/I-CAS-01/01-c1.raw/01-x.out" ]]; then
      found_raw=1
      break
    fi
  done
  if [[ "$v" == "hi" && -f "${CURRENT_CASE_DIR}/01-c1.cmd" && -f "${CURRENT_CASE_DIR}/01-c1.out" && -f "${CURRENT_CASE_DIR}/01-c1.err" && -f "${CURRENT_CASE_DIR}/01-c1.rc" && -f "${CURRENT_CASE_DIR}/01-c1.raw/01-x.out" && $found_raw -eq 1 ]]; then
    echo "OK: capture-raw-evidence"
  else
    echo "FAIL: capture-raw-evidence: v='$v', evidence count=${#CURRENT_EVIDENCE[@]}, found_raw=$found_raw" >&2
    exit 1
  fi
)

# S7. no-helper-substitution
sub_matches=$(grep -nE '\$\((bucket_id|identity|cnt_total|schedule_has|schedule_days|bucket_oids|ing_cnt|state_raw_inst|cnt_raw_inst|schedule_has_inst|schedule_days_inst|control_fields_inst|bucket_oids_inst)\b' "${SCRIPT_DIR}"/cases/*.sh "${SCRIPT_DIR}"/lib.sh || true)
forbidden_matches=$(grep -nE '\|\| true|/dev/null|pgrep|pidof|pkill' "${SCRIPT_DIR}"/cases/*.sh "${SCRIPT_DIR}"/run.sh "${SCRIPT_DIR}"/setup.sh || true)

if [[ -z "$sub_matches" && -z "$forbidden_matches" ]]; then
  echo "OK: no-helper-substitution"
else
  echo "FAIL: no-helper-substitution:" >&2
  [[ -n "$sub_matches" ]] && echo "  substitutions: $sub_matches" >&2
  [[ -n "$forbidden_matches" ]] && echo "  forbidden: $forbidden_matches" >&2
  exit 1
fi

# M4 Scenarios (§9.8)
# restore-mode-set-fails
cat <<'EOF' > "${WS}/bin/rgw-tiering-agent"
#!/usr/bin/env bash
exit 3
EOF
chmod +x "${WS}/bin/rgw-tiering-agent"

ingress_started_file="${TMP_T}/ingress-started"
rm -f "$ingress_started_file"
cat <<EOF > "${WS}/bin/rgw-tiering-ingress"
#!/usr/bin/env bash
touch "$ingress_started_file"
exit 0
EOF
chmod +x "${WS}/bin/rgw-tiering-ingress"
touch "${WS}/agent.json"

run_scenario "restore-mode-set-fails" "I-CAS-01" "
  register_cleanup restore_mode -- restore_mode_60
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
cl_rc=""
[[ -f "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-restore_mode.rc" ]] && cl_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-restore_mode.rc")

if [[ "$err_reason" == "cleanup failed" && "$cl_rc" == "3" && ! -f "$ingress_started_file" ]]; then
  echo "OK: restore-mode-set-fails"
else
  echo "FAIL: restore-mode-set-fails: err_reason='$err_reason', cl_rc='$cl_rc', ingress_started=$([ -f "$ingress_started_file" ] && echo true || echo false)" >&2
  exit 1
fi

# restart-stop-fails
cat <<'EOF' > "${WS}/bin/rgw-tiering-agent"
#!/usr/bin/env bash
exit 0
EOF
chmod +x "${WS}/bin/rgw-tiering-agent"

rm -f "$ingress_started_file"
sleep 300 &
sleep_pid=$!

mkdir -p "${WS}/run"
echo "$sleep_pid" > "${WS}/run/ingress.pid"
touch "${WS}/run/access.sock" "${WS}/run/ingress.lock"

run_scenario "restart-stop-fails" "I-CAS-01" "
  register_cleanup restore_mode -- restore_mode_60
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
sock_exists=$([ -f "${WS}/run/access.sock" ] && echo true || echo false)
lock_exists=$([ -f "${WS}/run/ingress.lock" ] && echo true || echo false)

kill -9 "$sleep_pid" 2>/dev/null || true
wait "$sleep_pid" 2>/dev/null || true

if [[ "$err_reason" == "cleanup failed" && ! -f "$ingress_started_file" && "$sock_exists" == "true" && "$lock_exists" == "true" ]]; then
  echo "OK: restart-stop-fails"
else
  echo "FAIL: restart-stop-fails: err_reason='$err_reason', ingress_started=$([ -f "$ingress_started_file" ] && echo true || echo false), sock=$sock_exists, lock=$lock_exists" >&2
  exit 1
fi
rm -f "${WS}/run/access.sock" "${WS}/run/ingress.lock" "${WS}/run/ingress.pid"

# cleanup-continues-after-failure
marker_file="${TMP_T}/marker"
touch "$marker_file"

run_scenario "cleanup-continues-after-failure" "I-CAS-01" "
  register_cleanup rm_marker -- rm -f '${marker_file}'
  register_cleanup fail -- python3 -c 'import sys; sys.exit(4)'
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
" "ERROR" 2

fail_rc=""
rm_rc=""
[[ -f "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-fail.rc" ]] && fail_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-fail.rc")
[[ -f "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/02-rm_marker.rc" ]] && rm_rc=$(<"${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/02-rm_marker.rc")

if [[ "$fail_rc" == "4" && "$rm_rc" == "0" && ! -f "$marker_file" ]]; then
  echo "OK: cleanup-continues-after-failure"
else
  echo "FAIL: cleanup-continues-after-failure: fail_rc='$fail_rc', rm_rc='$rm_rc', marker_exists=$([ -f "$marker_file" ] && echo true || echo false)" >&2
  exit 1
fi

# no-pid-substitution
pid_sub_matches=$(grep -nE '<\(ev_pids_by_exe_name|\(\$\(ev_pids_by_exe_name' "${SCRIPT_DIR}/run.sh" "${SCRIPT_DIR}/setup.sh" "${SCRIPT_DIR}/lib.sh" "${SCRIPT_DIR}/validate_buildhost.sh" "${SCRIPT_DIR}"/cases/*.sh || true)
if [[ -z "$pid_sub_matches" ]]; then
  echo "OK: no-pid-substitution"
else
  echo "FAIL: no-pid-substitution: $pid_sub_matches" >&2
  exit 1
fi

# S3 Selftest scenarios (§9.8)
FAKE_S3_STORE="${WS}/fake-s3"

# put-then-fail-cleans
rm -rf "${FAKE_S3_STORE:?}"/*
run_scenario "put-then-fail-cleans" "I-CAS-01" '
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "case-I-CAS-01-x" --body /etc/issue
  register_cleanup purge_x -- python3 "$ITLIB_PY" s3_purge_key it-unver "case-I-CAS-01-x"
  false
  write_result I-CAS-01 PASS
' "ERROR" 2

has_del_transcript=0
for f in "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01/cleanup/01-purge_x.raw/"*aws-delete-object*; do
  [[ -e "$f" ]] && has_del_transcript=1 && break
done

if [[ ! -f "${FAKE_S3_STORE}/it-unver/case-I-CAS-01-x" && $has_del_transcript -eq 1 ]]; then
  echo "OK: put-then-fail-cleans"
else
  echo "FAIL: put-then-fail-cleans: key_exists=$([ -f "${FAKE_S3_STORE}/it-unver/case-I-CAS-01-x" ] && echo true || echo false), transcript=$has_del_transcript" >&2
  exit 1
fi

# multipart-then-fail-cleans
rm -rf "${FAKE_S3_STORE:?}"/*
run_scenario "multipart-then-fail-cleans" "I-CAS-01" '
  aws --endpoint-url "$endpoint" s3api create-multipart-upload --bucket it-unver --key "case-I-CAS-01-mp"
  register_cleanup purge_mp -- python3 "$ITLIB_PY" s3_purge_key it-unver "case-I-CAS-01-mp"
  false
  write_result I-CAS-01 PASS
' "ERROR" 2

up_count=$(ls -1 "${FAKE_S3_STORE}/it-unver/.uploads" 2>/dev/null | wc -l)
if [[ $up_count -eq 0 ]]; then
  echo "OK: multipart-then-fail-cleans"
else
  echo "FAIL: multipart-then-fail-cleans: remaining uploads: $up_count" >&2
  exit 1
fi

# leak-detected
rm -rf "${FAKE_S3_STORE:?}"/*
run_scenario "leak-detected" "I-CAS-01" '
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "case-I-CAS-01-y" --body /etc/issue
  record_assertion a 1 1 true
  write_result I-CAS-01 PASS
' "ERROR" 2

err_reason=$(jq -r '.error_reason // empty' "${WS}/it/${LAST_RUN_ID}/results/I-CAS-01.json")
if [[ "$err_reason" == "leaked object: it-unver/case-I-CAS-01-y"* && ! -f "${FAKE_S3_STORE}/it-unver/case-I-CAS-01-y" ]]; then
  echo "OK: leak-detected"
else
  echo "FAIL: leak-detected: err_reason='$err_reason', key_exists=$([ -f "${FAKE_S3_STORE}/it-unver/case-I-CAS-01-y" ] && echo true || echo false)" >&2
  exit 1
fi

# run-cleanup
rm -rf "${FAKE_S3_STORE:?}"/*
run_scenario "run-cleanup" "I-E2E-01" '
  aws --endpoint-url "$endpoint" s3api put-object --bucket it-unver --key "case-I-E2E-01-z" --body /etc/issue
  register_run_cleanup it-unver "case-I-E2E-01-z"
  record_assertion a 1 1 true
  write_result I-E2E-01 PASS
' "PASS" 0

out_run="${WS}/${LAST_RUN_ID}.out"
if grep -q "run_cleanup total=1 failed=0" "$out_run" && [[ ! -f "${FAKE_S3_STORE}/it-unver/case-I-E2E-01-z" ]]; then
  echo "OK: run-cleanup"
else
  echo "FAIL: run-cleanup: missing run_cleanup summary or key still present" >&2
  cat "$out_run" >&2
  exit 1
fi

# cleanup-allowlist
bad_cleanups=$(grep -n "register_cleanup" "${SCRIPT_DIR}/lib.sh" "${SCRIPT_DIR}"/cases/*.sh | grep -v 'register_cleanup()' | grep -v 'unregister_cleanup' | grep -vE '\b(python3|rm|stop_pid|restore_mode_60)\b' || true)
if [[ -z "$bad_cleanups" ]]; then
  echo "OK: cleanup-allowlist"
else
  echo "FAIL: cleanup-allowlist: $bad_cleanups" >&2
  exit 1
fi

# itlib-single-subprocess
subproc_count=$(grep -c 'subprocess.run' "${SCRIPT_DIR}/itlib.py" || true)
banned_get=$(grep -nE '\.get\("(object_exists|key_present|value_hex|oids)"' "${SCRIPT_DIR}/itlib.py" || true)
if [[ "$subproc_count" -eq 1 && -z "$banned_get" ]]; then
  echo "OK: itlib-single-subprocess"
else
  echo "FAIL: itlib-single-subprocess: count=$subproc_count, banned=$banned_get" >&2
  exit 1
fi

# stop-pid-py-exe (§4.6)
CURRENT_CASE_DIR="${TMP_T}/case_stop_pid"
mkdir -p "$CURRENT_CASE_DIR"
py_real=$(readlink -f "$(type -P python3)")
bg_py_pid=""
start_bg py_test bg_py_pid --keep -- python3 -c 'import signal, time; signal.signal(signal.SIGTERM, lambda s, f: exit(0)); time.sleep(30)'
register_cleanup stop_py_test -- stop_pid "$bg_py_pid" "$py_real"

# test stop_pid with basename "python3" on live process -> returns rc != 0
set +e
stop_pid "$bg_py_pid" python3 >"${CURRENT_CASE_DIR}/mismatch.out" 2>"${CURRENT_CASE_DIR}/mismatch.err"
basename_rc=$?
set -e
if [[ $basename_rc -eq 0 ]]; then
  echo "FAIL: stop_pid with basename expected non-zero rc on live process" >&2
  exit 1
fi

# test stop_pid with real py_exe -> succeeds (rc 0, process exited)
stop_pid "$bg_py_pid" "$py_real"
if [[ -d "/proc/$bg_py_pid" ]]; then
  echo "FAIL: stop_pid with real py_exe failed to terminate process $bg_py_pid" >&2
  exit 1
fi
unregister_cleanup "stop_py_test"
echo "OK: stop-pid-py-exe"

# static checks for TEST_HOOKS and stop_pid basename in cases/wo.sh (§4.6)
test_hooks_matches=$(grep -n 'TEST_HOOKS=' "${SCRIPT_DIR}"/cases/*.sh || true)
if [[ -n "$test_hooks_matches" ]]; then
  echo "FAIL: TEST_HOOKS= found in cases: $test_hooks_matches" >&2
  exit 1
fi

stop_pid_basename_matches=$(grep -nE 'stop_pid "[^"]*" [a-z]' "${SCRIPT_DIR}/cases/wo.sh" || true)
if [[ -n "$stop_pid_basename_matches" ]]; then
  echo "FAIL: stop_pid basename found in wo.sh: $stop_pid_basename_matches" >&2
  exit 1
fi
echo "OK: wo-static-checks"

echo "=== All selftest scenarios passed successfully! ==="
exit 0
