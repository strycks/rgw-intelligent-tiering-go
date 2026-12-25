#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Test runner and dispatcher for rgw-tiering-agent integration tests.
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.2, section 8.4; docs/PLANS/sched-recon/PLAN_v1.md §9.1; docs/PLANS/sched-recon/FIX_v1.md §3.1.5; docs/PLANS/agent-backoff/PLAN_v1.md §9.2; docs/PLANS/agent-backoff/FIX_v1.md §3.7; docs/PLANS/sched-scale/PLAN_v1.md §9.2
# Key Invariant: Enforces strict registry validation, subshell isolation, timeout, and result validation.
# Boundary: Test harness runner; exits 0 on PASS, 1 on FAIL, 2 on harness error.

set -euo pipefail

IT_REQUIRE_DAEMONS="${IT_REQUIRE_DAEMONS:-1}"
IT_CASE_TIMEOUT="${IT_CASE_TIMEOUT:-1800}"
printf 'runner_config require_daemons=%s case_timeout=%s\n' "$IT_REQUIRE_DAEMONS" "$IT_CASE_TIMEOUT"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${WS:?WS environment variable must be set}"
source "${SCRIPT_DIR}/evlib.sh"
source "${SCRIPT_DIR}/lib.sh"

DEFAULT_REGISTRY=(
  "I-CAS-01"
  "I-CAS-02"
  "I-CAS-03"
  "I-CAS-04"
  "I-ING-01"
  "I-ING-02"
  "I-ING-04"
  "O-01"
  "I-ING-05"
  "I-ING-06"
  "I-ING-07"
  "I-ING-08"
  "I-ING-09"
  "I-MODE-01"
  "I-E2E-01"
  "I-E2E-02"
  "I-E2E-03"
  "I-E2E-04"
  "I-E2E-05"
  "I-WK-03"
  "I-WK-04"
  "I-WK-05"
  "I-WK-07"
  "I-WK-08"
  "I-SCH-01"
  "I-SCH-02"
  "I-SCH-03"
  "I-SCH-04"
  "I-REC-01"
  "I-MODE-02"
  "I-GC-01"
  "I-GC-02"
  "I-GC-03"
  "I-GC-04"
  "I-GC-05"
  "I-GC-06"
  "I-WO-01"
  "I-WO-02"
  "I-WO-03"
  "I-SR-01"
  "I-SR-02"
  "I-AB-01"
  "I-AB-02"
  "I-SS-01"
  "I-SS-02"
  "I-SS-03"
)

# 1. Validate requested CLI arguments against static registry
declare -a TARGET_CASES=()
if [[ $# -gt 0 ]]; then
  for arg in "$@"; do
    valid=false
    for reg_id in "${DEFAULT_REGISTRY[@]}"; do
      if [[ "$arg" == "$reg_id" ]]; then
        valid=true
        break
      fi
    done
    if [[ "$valid" != "true" ]]; then
      echo "Unknown test case ID: $arg" >&2
      exit 2
    fi
    TARGET_CASES+=("$arg")
  done
else
  TARGET_CASES=("${DEFAULT_REGISTRY[@]}")
fi

# 2. RUN_ID and fresh results directory
RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
export RUN_ID
RESULTS_DIR="${WS}/it/${RUN_ID}/results"

if [[ -d "$RESULTS_DIR" ]]; then
  echo "Error: Results directory already exists for RUN_ID ${RUN_ID}: ${RESULTS_DIR}" >&2
  exit 2
fi
mkdir -p "$RESULTS_DIR"

CASES_DIR="${IT_CASES_DIR:-${SCRIPT_DIR}/cases}"

# Function name dispatcher mapping (I-CAS-01 -> I_CAS_01, O-01 -> O_01)
dispatch_name() {
  local id="$1"
  echo "${id//-/_}"
}

check_dependency() {
  local cid="$1"
  local dep=""
  case "$cid" in
    I-E2E-02|I-E2E-03) dep="I-E2E-01" ;;
    I-SCH-03)          dep="I-SCH-02" ;;
    O-01)              dep="I-ING-04" ;;
  esac

  if [[ -n "$dep" ]]; then
    local dep_file="${RESULTS_DIR}/${dep}.json"
    if [[ ! -f "$dep_file" ]]; then
      echo "dependency ${dep} did not run"
      return 1
    fi
    local dep_status
    dep_status=$(python3 -c '
import sys, json
try:
    with open(sys.argv[1]) as f:
        print(json.load(f).get("status", "ERROR"))
except Exception:
    print("ERROR")
' "$dep_file")
    if [[ "$dep_status" != "PASS" ]]; then
      echo "dependency ${dep} did not PASS (status: ${dep_status})"
      return 1
    fi
  fi
  return 0
}

validate_result_json() {
  local cid="$1"
  local res_file="${RESULTS_DIR}/${cid}.json"

  python3 -c '
import os, sys, json

cid = sys.argv[1]
res_file = sys.argv[2]
ws = sys.argv[3]
run_id = sys.argv[4]

def write_error(msg, raw_data=None):
    err_obj = {
        "id": cid,
        "status": "ERROR",
        "error_reason": msg,
        "assertions": raw_data.get("assertions", []) if isinstance(raw_data, dict) else [],
        "evidence": raw_data.get("evidence", []) if isinstance(raw_data, dict) else []
    }
    with open(res_file, "w") as f:
        json.dump(err_obj, f, indent=2)
    print("ERROR")
    sys.exit(0)

if not os.path.exists(res_file):
    write_error("result file missing")

try:
    with open(res_file, "r") as f:
        data = json.load(f)
except Exception as e:
    write_error(f"invalid JSON: {e}")

if not isinstance(data, dict):
    write_error("result root is not a JSON object", data)

if data.get("id") != cid:
    actual_id = data.get("id")
    write_error(f"result id mismatch: expected {cid}, got {actual_id}", data)

status = data.get("status")
valid_statuses = ["PASS", "FAIL", "NOT_RUN", "OBSERVED", "ERROR"]
if status not in valid_statuses:
    write_error(f"invalid status: {status}", data)

assertions = data.get("assertions")
if not isinstance(assertions, list):
    write_error("assertions must be a list", data)

for i, a in enumerate(assertions):
    if not isinstance(a, dict):
        write_error(f"assertion {i} is not an object", data)
    for field in ["name", "expected", "actual", "ok"]:
        if field not in a:
            write_error(f"assertion {i} missing field {field}", data)
    if not isinstance(a["ok"], bool):
        write_error(f"assertion {i} field ok must be a boolean", data)

if status == "PASS":
    if len(assertions) < 1:
        write_error("PASS status requires at least 1 assertion", data)
    if any(a["ok"] is not True for a in assertions):
        write_error("PASS status contains assertion with ok=false", data)

elif status == "FAIL":
    if not any(a["ok"] is False for a in assertions):
        write_error("FAIL status requires at least 1 assertion with ok=false", data)

elif status == "NOT_RUN":
    reason = data.get("reason")
    if not reason or not str(reason).strip():
        write_error("NOT_RUN status requires non-empty reason", data)

elif status == "OBSERVED":
    if cid not in ("O-01", "I-SR-01", "I-AB-01", "I-SS-02", "I-SS-03"):
        write_error(f"OBSERVED status is only valid for O-01, I-SR-01, I-AB-01, I-SS-02 and I-SS-03, got {cid}", data)

elif status == "ERROR":
    err_reason = data.get("error_reason") or data.get("reason")
    if not err_reason or not str(err_reason).strip():
        write_error("ERROR status requires non-empty error_reason", data)

# Verify evidence files exist
evidence = data.get("evidence", [])
if not isinstance(evidence, list):
    write_error("evidence must be a list", data)

for ev_path in evidence:
    if os.path.isabs(ev_path):
        target = ev_path
    else:
        target = os.path.join(ws, "it", run_id, ev_path)
        if not os.path.exists(target):
            target = os.path.join(ws, ev_path)
    if not os.path.exists(target):
        write_error(f"evidence file does not exist: {ev_path}", data)

print(status)
' "$cid" "$res_file" "$WS" "$RUN_ID"
}

count_error=0
count_fail=0
count_pass=0
count_notrun=0
count_observed=0

for cid in "${TARGET_CASES[@]}"; do
  printf '=== RUN %s\n' "$cid"

  # Check dependency
  dep_err=""
  if ! dep_err=$(check_dependency "$cid"); then
    # Write NOT_RUN result
    python3 -c '
import os, sys, json
cid, reason, res_file = sys.argv[1], sys.argv[2], sys.argv[3]
data = {
    "id": cid,
    "status": "NOT_RUN",
    "reason": reason,
    "assertions": [],
    "evidence": []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$dep_err" "${RESULTS_DIR}/${cid}.json"

    val_status=$(validate_result_json "$cid")
    printf -- '--- %s %s\n' "$val_status" "$cid"
    count_notrun=$((count_notrun + 1))
    continue
  fi

  fn_name=$(dispatch_name "$cid")

  # Subshell execution with timeout
  set +e
  timeout --signal=TERM --kill-after=60 "$IT_CASE_TIMEOUT" bash -c "
    set -euo pipefail
    source '${SCRIPT_DIR}/evlib.sh'
    source '${SCRIPT_DIR}/lib.sh'
    for c in '${CASES_DIR}'/*.sh; do
      if [[ -f \"\$c\" ]]; then
        source \"\$c\"
      fi
    done
    init_case '${cid}'
    trap 'exit 143' TERM
    trap 'case_cleanup' EXIT
    ${fn_name}
  "
  subshell_rc=$?
  set -e

  res_file="${RESULTS_DIR}/${cid}.json"

  if [[ $subshell_rc -eq 124 ]]; then
    python3 -c '
import os, sys, json
cid, timeout_s, res_file = sys.argv[1], sys.argv[2], sys.argv[3]
data = {
    "id": cid,
    "status": "ERROR",
    "error_reason": f"timeout ({timeout_s}s exceeded)",
    "assertions": [],
    "evidence": []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$IT_CASE_TIMEOUT" "$res_file"
  elif [[ $subshell_rc -gt 128 ]]; then
    sig=$((subshell_rc - 128))
    python3 -c '
import os, sys, json
cid, sig, res_file = sys.argv[1], sys.argv[2], sys.argv[3]
data = {
    "id": cid,
    "status": "ERROR",
    "error_reason": f"killed by signal {sig}",
    "assertions": [],
    "evidence": []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$sig" "$res_file"
  elif [[ $subshell_rc -eq 99 ]]; then
    python3 -c '
import os, sys, json
cid, res_file = sys.argv[1], sys.argv[2]
raw = {}
if os.path.exists(res_file):
    try:
        raw = json.load(open(res_file))
    except Exception:
        pass
data = {
    "id": cid,
    "status": "ERROR",
    "error_reason": "cleanup failed",
    "assertions": raw.get("assertions", []) if isinstance(raw, dict) else [],
    "evidence": raw.get("evidence", []) if isinstance(raw, dict) else []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$res_file"
  elif [[ $subshell_rc -ne 0 ]]; then
    python3 -c '
import os, sys, json
cid, rc, res_file = sys.argv[1], sys.argv[2], sys.argv[3]
raw = {}
if os.path.exists(res_file):
    try:
        raw = json.load(open(res_file))
    except Exception:
        pass
data = {
    "id": cid,
    "status": "ERROR",
    "error_reason": f"subshell exited with code {rc}",
    "assertions": raw.get("assertions", []) if isinstance(raw, dict) else [],
    "evidence": raw.get("evidence", []) if isinstance(raw, dict) else []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$subshell_rc" "$res_file"
  else
    if [[ -f "${RESULTS_DIR}/${cid}/cleanup.rc" ]]; then
      cl_rc=""
      read -r cl_rc < "${RESULTS_DIR}/${cid}/cleanup.rc"
      if [[ "$cl_rc" -ne 0 ]]; then
        python3 -c '
import os, sys, json
cid, res_file = sys.argv[1], sys.argv[2]
raw = {}
if os.path.exists(res_file):
    try:
        raw = json.load(open(res_file))
    except Exception:
        pass
data = {
    "id": cid,
    "status": "ERROR",
    "error_reason": "cleanup failed",
    "assertions": raw.get("assertions", []) if isinstance(raw, dict) else [],
    "evidence": raw.get("evidence", []) if isinstance(raw, dict) else []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$res_file"
      fi
    fi
  fi

  # Post-case leak checks
  postcase_dir="${RESULTS_DIR}/${cid}.postcase"
  mkdir -p "$postcase_dir"
  leak_file="${RESULTS_DIR}/${cid}.leak.txt"

  # 1. Check agent and agent-testhooks
  for proc_name in "rgw-tiering-agent" "rgw-tiering-agent-testhooks"; do
    pids=()
    if ! ev_pids_into pids "$proc_name"; then
      python3 -c '
import sys, json, os
cid, res_file, reason = sys.argv[1], sys.argv[2], sys.argv[3]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        data["status"] = "ERROR"
        data["error_reason"] = reason
        json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file" "process discovery failed: $proc_name"
      continue
    fi
    if [[ ${#pids[@]} -gt 0 ]]; then
      echo "leaked process: $proc_name ${pids[*]}" >> "$leak_file"
      for p in "${pids[@]}"; do
        ev_step "$postcase_dir" "stop_leak_${proc_name}_${p}" -- stop_pid "$p" "${WS}/bin/${proc_name}"
      done
      python3 -c '
import sys, json, os
cid, res_file, reason = sys.argv[1], sys.argv[2], sys.argv[3]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        if data.get("status") in ("PASS", "FAIL", "OBSERVED"):
            data["status"] = "ERROR"
            data["error_reason"] = reason
            json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file" "leaked process: $proc_name ${pids[*]}"
    fi
  done

  # 2 & 3. Check daemons if required
  if [[ "$IT_REQUIRE_DAEMONS" -eq 1 ]]; then
    ingress_ok=true
    ing_pid=""
    if [[ -f "${WS}/run/ingress.pid" ]]; then
      read -r ing_pid < "${WS}/run/ingress.pid"
      if [[ -n "$ing_pid" && -d "/proc/$ing_pid" ]]; then
        ing_exe=$(python3 -c 'import os, sys; print(os.readlink(sys.argv[1]) if os.path.exists(sys.argv[1]) else "")' "/proc/$ing_pid/exe")
        ing_exe="${ing_exe% (deleted)}"
        if [[ "$ing_exe" != "${WS}/bin/rgw-tiering-ingress" ]]; then
          ingress_ok=false
        fi
      else
        ingress_ok=false
      fi
    else
      ingress_ok=false
    fi
    ev_step "$postcase_dir" "check_ingress" --allow-fail -- test "$ingress_ok" = "true"
    if [[ "$ingress_ok" != "true" ]]; then
      python3 -c '
import sys, json, os
cid, res_file = sys.argv[1], sys.argv[2]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        data["status"] = "ERROR"
        data["error_reason"] = "ingress not running after case"
        json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file"
    fi

    # 2b. Check mode
    ev_step "$postcase_dir" "mode_get" --allow-fail -- "${WS}/bin/rgw-tiering-agent" mode get --config "${WS}/agent.json"
    agent_ds=$(jq -er .day_seconds "${postcase_dir}/mode_get.out" 2>&1) || agent_ds="error"
    ingress_ds="missing"
    if [[ -f "${WS}/run/ingress.ds" ]]; then
      read -r ingress_ds < "${WS}/run/ingress.ds" || ingress_ds="missing"
    fi
    printf 'agent_ds=%s ingress_ds=%s\n' "$agent_ds" "$ingress_ds" > "${postcase_dir}/mode_check.txt"
    if [[ "$agent_ds" != "60" || "$ingress_ds" != "60" ]]; then
      python3 -c '
import sys, json, os
cid, res_file, reason = sys.argv[1], sys.argv[2], sys.argv[3]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        data["status"] = "ERROR"
        data["error_reason"] = reason
        json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file" "mode drift: agent_ds=${agent_ds} ingress_ds=${ingress_ds}"
    fi

    trans_ok=true
    trans_pid=""
    if [[ -f "${WS}/run/transitiond.pid" ]]; then
      read -r trans_pid < "${WS}/run/transitiond.pid"
      if [[ -n "$trans_pid" && -d "/proc/$trans_pid" ]]; then
        trans_exe=$(python3 -c 'import os, sys; print(os.readlink(sys.argv[1]) if os.path.exists(sys.argv[1]) else "")' "/proc/$trans_pid/exe")
        trans_exe="${trans_exe% (deleted)}"
        trans_expected="${CEPH_BUILD}/bin/rgw-tier-transitiond"
        if [[ -L "$trans_expected" ]]; then
          trans_expected=$(readlink -f "$trans_expected")
        fi
        if [[ "$trans_exe" != "$trans_expected" && "$trans_exe" != "${CEPH_BUILD}/bin/rgw-tier-transitiond" ]]; then
          trans_ok=false
        fi
      else
        trans_ok=false
      fi
    else
      trans_ok=false
    fi
    ev_step "$postcase_dir" "check_transitiond" --allow-fail -- test "$trans_ok" = "true"
    if [[ "$trans_ok" != "true" ]]; then
      python3 -c '
import sys, json, os
cid, res_file = sys.argv[1], sys.argv[2]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        data["status"] = "ERROR"
        data["error_reason"] = "transitiond not running after case"
        json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file"
    fi
  fi

  # 4. Check hook files
  hook_files=()
  for hf in "${WS}"/p5*; do
    if [[ -e "$hf" ]]; then
      hook_files+=("$hf")
    fi
  done
  if [[ ${#hook_files[@]} -gt 0 ]]; then
    echo "leaked files: ${hook_files[*]}" >> "$leak_file"
    for hf in "${hook_files[@]}"; do
      hf_base=$(basename "$hf")
      ev_step "$postcase_dir" "rm_leak_${hf_base}" -- rm -f "$hf"
    done
    python3 -c '
import sys, json, os
cid, res_file, reason = sys.argv[1], sys.argv[2], sys.argv[3]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        if data.get("status") in ("PASS", "FAIL", "OBSERVED"):
            data["status"] = "ERROR"
            data["error_reason"] = reason
            json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file" "leaked file: ${hook_files[*]}"
  fi

  # 5. Check object and bucket leaks
  declare -a check_prefixes=()
  case "$cid" in
    I-ING-04|I-E2E-01|I-E2E-02|I-SCH-02)
      check_prefixes=()
      ;;
    O-01)
      check_prefixes=("case-O-01-" "case-I-ING-04-")
      ;;
    I-E2E-03)
      check_prefixes=("case-I-E2E-01-" "case-I-E2E-02-" "case-I-E2E-03-")
      ;;
    I-SCH-03)
      check_prefixes=("case-I-SCH-02-" "case-I-SCH-03-")
      ;;
    *)
      check_prefixes=("case-${cid}-")
      ;;
  esac

  leak_step_seq=0
  leak_find_error=0

  for bkt in "it-unver" "it-ver"; do
    for pfx in "${check_prefixes[@]}"; do
      leak_step_seq=$((leak_step_seq + 1))
      printf -v lseq '%02d' "$leak_step_seq"
      step_name="${lseq}-find_${bkt}_${pfx}"
      raw_dir="${postcase_dir}/${step_name}.raw"
      mkdir -p "$raw_dir"
      find_rc=0
      ev_step "$postcase_dir" "$step_name" --allow-fail -- env "ITLIB_RAW_DIR=${raw_dir}" python3 "${SCRIPT_DIR}/itlib.py" s3_find_prefix "$bkt" "$pfx" || find_rc=$?
      if [[ $find_rc -ne 0 ]]; then
        leak_find_error=1
        continue
      fi
      find_out="${postcase_dir}/${step_name}.out"
      if [[ -f "$find_out" ]]; then
        python3 -c '
import sys, json
try:
    data = json.load(open(sys.argv[1]))
    bkt = data.get("bucket", "")
    leak_file = sys.argv[2]
    keys = set()
    for o in data.get("objects", []):
        k = o.get("key")
        if k:
            keys.add(k)
    for u in data.get("uploads", []):
        k = u.get("key")
        if k:
            keys.add(k)
    with open(leak_file, "a") as f:
        for k in sorted(keys):
            f.write(f"leaked object: {bkt}/{k}\n")
    for k in sorted(keys):
        print(k)
except Exception:
    sys.exit(1)
' "$find_out" "$leak_file" > "${postcase_dir}/${step_name}.keys" || leak_find_error=1

        if [[ -f "${postcase_dir}/${step_name}.keys" ]]; then
          while IFS= read -r k || [[ -n "$k" ]]; do
            [[ -n "$k" ]] || continue
            leak_step_seq=$((leak_step_seq + 1))
            printf -v lseq '%02d' "$leak_step_seq"
            purge_step="${lseq}-purge_${bkt}_${k}"
            purge_raw="${postcase_dir}/${purge_step}.raw"
            mkdir -p "$purge_raw"
            ev_step "$postcase_dir" "$purge_step" --allow-fail -- env "ITLIB_RAW_DIR=${purge_raw}" python3 "${SCRIPT_DIR}/itlib.py" s3_purge_key "$bkt" "$k"
          done < "${postcase_dir}/${step_name}.keys"
        fi
      fi
    done
  done

  # I-GC-06: check s3_find_buckets it-gc-
  if [[ "$cid" == "I-GC-06" ]]; then
    leak_step_seq=$((leak_step_seq + 1))
    printf -v lseq '%02d' "$leak_step_seq"
    step_name="${lseq}-find_buckets_gc"
    raw_dir="${postcase_dir}/${step_name}.raw"
    mkdir -p "$raw_dir"
    find_rc=0
    ev_step "$postcase_dir" "$step_name" --allow-fail -- env "ITLIB_RAW_DIR=${raw_dir}" python3 "${SCRIPT_DIR}/itlib.py" s3_find_buckets "it-gc-" || find_rc=$?
    if [[ $find_rc -ne 0 ]]; then
      leak_find_error=1
    else
      find_out="${postcase_dir}/${step_name}.out"
      if [[ -f "$find_out" ]]; then
        python3 -c '
import sys, json
try:
    buckets = json.load(open(sys.argv[1]))
    leak_file = sys.argv[2]
    with open(leak_file, "a") as f:
        for b in sorted(buckets):
            f.write(f"leaked bucket: {b}\n")
    for b in sorted(buckets):
        print(b)
except Exception:
    sys.exit(1)
' "$find_out" "$leak_file" > "${postcase_dir}/${step_name}.bkts" || leak_find_error=1

        if [[ -f "${postcase_dir}/${step_name}.bkts" ]]; then
          while IFS= read -r b || [[ -n "$b" ]]; do
            [[ -n "$b" ]] || continue
            leak_step_seq=$((leak_step_seq + 1))
            printf -v lseq '%02d' "$leak_step_seq"
            purge_step="${lseq}-purge_bucket_${b}"
            purge_raw="${postcase_dir}/${purge_step}.raw"
            mkdir -p "$purge_raw"
            ev_step "$postcase_dir" "$purge_step" --allow-fail -- env "ITLIB_RAW_DIR=${purge_raw}" python3 "${SCRIPT_DIR}/itlib.py" s3_purge_bucket "$b"
          done < "${postcase_dir}/${step_name}.bkts"
        fi
      fi
    fi
  fi

  if [[ $leak_find_error -ne 0 ]]; then
    python3 -c '
import sys, json, os
cid, res_file = sys.argv[1], sys.argv[2]
if os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        data["status"] = "ERROR"
        data["error_reason"] = "leak check failed"
        json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file"
  elif [[ -f "$leak_file" ]]; then
    python3 -c '
import sys, json, os
cid, res_file, leak_file = sys.argv[1], sys.argv[2], sys.argv[3]
first_line = ""
for line in open(leak_file):
    line = line.strip()
    if line.startswith("leaked object:") or line.startswith("leaked bucket:"):
        first_line = line
        break
if first_line and os.path.exists(res_file):
    try:
        data = json.load(open(res_file))
        if data.get("status") in ("PASS", "FAIL", "OBSERVED"):
            data["status"] = "ERROR"
            data["error_reason"] = first_line
            json.dump(data, open(res_file, "w"), indent=2)
    except Exception:
        pass
' "$cid" "$res_file" "$leak_file"
  fi

  # Validate result JSON
  val_status=$(validate_result_json "$cid")
  printf -- '--- %s %s\n' "$val_status" "$cid"

  case "$val_status" in
    PASS)     count_pass=$((count_pass + 1)) ;;
    FAIL)     count_fail=$((count_fail + 1)) ;;
    NOT_RUN)  count_notrun=$((count_notrun + 1)) ;;
    OBSERVED) count_observed=$((count_observed + 1)) ;;
    ERROR)    count_error=$((count_error + 1)) ;;
  esac
done

# Runner shared fixture cleanup
run_cleanup_tsv="${WS}/it/${RUN_ID}/run_cleanup.tsv"
run_cleanup_dir="${WS}/it/${RUN_ID}/run_cleanup"
run_cleanup_failed=0
if [[ -f "$run_cleanup_tsv" ]]; then
  mkdir -p "$run_cleanup_dir"
  declare -a unique_items=()
  declare -A seen_items=()
  while IFS=$'\t' read -r b k || [[ -n "$b" ]]; do
    [[ -n "$b" && -n "$k" ]] || continue
    item="${b}:::${k}"
    if [[ -z "${seen_items[$item]:-}" ]]; then
      seen_items[$item]=1
      unique_items+=("$item")
    fi
  done < "$run_cleanup_tsv"

  total_rc="${#unique_items[@]}"
  seq_rc=0
  for item in "${unique_items[@]}"; do
    seq_rc=$((seq_rc + 1))
    b="${item%%:::*}"
    k="${item#*:::}"
    printf -v s_str '%02d' "$seq_rc"
    step_name="${s_str}-purge"
    raw_dir="${run_cleanup_dir}/${step_name}.raw"
    mkdir -p "$raw_dir"
    rc=0
    ev_step "$run_cleanup_dir" "$step_name" --allow-fail -- env "ITLIB_RAW_DIR=${raw_dir}" python3 "${SCRIPT_DIR}/itlib.py" s3_purge_key "$b" "$k" || rc=$?
    if [[ $rc -ne 0 ]]; then
      run_cleanup_failed=$((run_cleanup_failed + 1))
    fi
  done
  echo "run_cleanup total=${total_rc} failed=${run_cleanup_failed}"
else
  echo "run_cleanup total=0 failed=0"
fi

runner_exit=0
if [[ $count_error -gt 0 || $run_cleanup_failed -gt 0 ]]; then
  runner_exit=2
elif [[ $count_fail -gt 0 ]]; then
  runner_exit=1
else
  runner_exit=0
fi

echo "$runner_exit" > "${WS}/it/${RUN_ID}/runner_exit.txt"
exit "$runner_exit"
