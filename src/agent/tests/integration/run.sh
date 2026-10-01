#!/usr/bin/env bash
# Purpose: Test runner and dispatcher for rgw-tiering-agent integration tests.
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.2, section 8.4.
# Key Invariant: Enforces strict registry validation, subshell isolation, timeout, and result validation.
# Boundary: Test harness runner; exits 0 on PASS, 1 on FAIL, 2 on harness error.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${WS:?WS environment variable must be set}"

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
    dep_status=$(jq -r '.status // empty' "$dep_file" 2>/dev/null || echo "ERROR")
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
    if cid != "O-01":
        write_error(f"OBSERVED status is only valid for O-01, got {cid}", data)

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

  # Subshell execution with timeout 1800
  set +e
  timeout 1800 bash -c "
    set -euo pipefail
    source '${SCRIPT_DIR}/lib.sh'
    for c in '${CASES_DIR}'/*.sh; do
      if [[ -f \"\$c\" ]]; then
        source \"\$c\"
      fi
    done
    init_case '${cid}'
    case_cleanup() { :; }
    trap case_cleanup EXIT
    ${fn_name}
  "
  subshell_rc=$?
  set -e

  res_file="${RESULTS_DIR}/${cid}.json"

  if [[ $subshell_rc -eq 124 ]]; then
    python3 -c '
import os, sys, json
cid, res_file = sys.argv[1], sys.argv[2]
data = {
    "id": cid,
    "status": "ERROR",
    "error_reason": "timeout (1800s exceeded)",
    "assertions": [],
    "evidence": []
}
with open(res_file, "w") as f:
    json.dump(data, f, indent=2)
' "$cid" "$res_file"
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

runner_exit=0
if [[ $count_error -gt 0 ]]; then
  runner_exit=2
elif [[ $count_fail -gt 0 ]]; then
  runner_exit=1
else
  runner_exit=0
fi

echo "$runner_exit" > "${WS}/it/${RUN_ID}/runner_exit.txt"
exit "$runner_exit"
