#!/usr/bin/env bash
# Validation report generator for Ceph RGW Tiering Algorithm Simulator.
# Spec reference: docs/PLANS/algo/PLAN_v1.md §15.2
# Key Invariant: Truthful extraction from go test -json and run artifacts; no fabrication.
# Boundary: Generates automated validation markdown from test logs and run directories.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REGISTRY_FILE="${ROOT_DIR}/tests/unit_registry.tsv"

EVIDENCE_DIR=""
RUNS_DIR=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --evidence)
      EVIDENCE_DIR="$2"
      shift 2
      ;;
    --runs)
      RUNS_DIR="$2"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

if [[ -z "${EVIDENCE_DIR}" ]]; then
  echo "Usage: $0 --evidence <evidence_dir> [--runs <runs_dir>]" >&2
  exit 1
fi

if [[ ! -f "${REGISTRY_FILE}" ]]; then
  echo "Error: Registry file not found at ${REGISTRY_FILE}" >&2
  exit 1
fi

python3 - "${EVIDENCE_DIR}" "${RUNS_DIR}" "${REGISTRY_FILE}" <<'EOF'
import os
import sys
import json
import glob

evidence_dir = sys.argv[1]
runs_dir = sys.argv[2]
registry_file = sys.argv[3]

# 1. Parse go test -json log
test_status = {}
log_files = glob.glob(os.path.join(evidence_dir, "**", "*.json"), recursive=True) + \
            glob.glob(os.path.join(evidence_dir, "*.json"))

for lf in log_files:
    if "test" in os.path.basename(lf):
        try:
            with open(lf, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        ev = json.loads(line)
                        test_name = ev.get("Test")
                        action = ev.get("Action")
                        if test_name and action in ("pass", "fail", "skip"):
                            test_status[test_name] = action.upper()
                    except json.JSONDecodeError:
                        pass
        except Exception as e:
            sys.stderr.write(f"Warning: reading {lf} failed: {e}\n")

# 2. Parse Registry TSV
matrix = []
pass_count = 0
fail_count = 0
skip_count = 0
not_run_count = 0

with open(registry_file, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 4:
            cid, pkg, fn, desc = parts[0], parts[1], parts[2], parts[3]
            if cid.lower() == "id" and fn.lower() == "test_func":
                continue
            status = test_status.get(fn, "NOT_RUN")
            if status == "PASS":
                pass_count += 1
            elif status == "FAIL":
                fail_count += 1
            elif status == "SKIP":
                skip_count += 1
            else:
                not_run_count += 1
            matrix.append((cid, pkg, fn, desc, status))

print("# Validation Report: Algorithm & Simulator (PLAN_v1)")
print("")
print("## 1. Unit Test Matrix")
print("")
print(f"- **Total Registered**: {len(matrix)}")
print(f"- **PASS**: {pass_count}")
print(f"- **FAIL**: {fail_count}")
print(f"- **SKIP**: {skip_count}")
print(f"- **NOT_RUN**: {not_run_count}")
print("")
print("| ID | Package | Test Function | Description | Status |")
print("|---|---|---|---|---|")
for cid, pkg, fn, desc, status in matrix:
    print(f"| {cid} | {pkg} | `{fn}` | {desc} | **{status}** |")
print("")

# 3. Append experiment run reports
report_files = []
if runs_dir and os.path.isdir(runs_dir):
    report_files += glob.glob(os.path.join(runs_dir, "**", "report.md"), recursive=True)
if evidence_dir and os.path.isdir(evidence_dir):
    report_files += glob.glob(os.path.join(evidence_dir, "**", "report.md"), recursive=True)

# Deduplicate report files
seen_paths = set()
unique_reports = []
for rf in sorted(report_files):
    norm = os.path.realpath(rf)
    if norm not in seen_paths:
        seen_paths.add(norm)
        unique_reports.append(rf)

if unique_reports:
    print("## 2. Experiment Run Artifacts")
    print("")
    for rf in unique_reports:
        run_name = os.path.basename(os.path.dirname(rf))
        print(f"### Run: `{run_name}`")
        print("")
        try:
            with open(rf, "r", encoding="utf-8") as f:
                print(f.read().strip())
        except Exception as e:
            print(f"> Error reading {rf}: {e}")
        print("")
        print("---")
        print("")
EOF
