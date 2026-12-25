#!/usr/bin/env bash
# SPDX-License-Identifier: LGPL-2.1-or-later
# Validation report generator for Ceph RGW Tiering Algorithm Simulator.
# Spec reference: docs/PLANS/algo/FIX_v1.md §12.2, docs/PLANS/algo/FIX_v2.md §11.2
# Key Invariant: F19: Separate normal/race evaluation strictly from JSON logs and registry; fail-closed reporting.
# Boundary: Automated validation report rendering from evidence artifacts and run outputs.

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

if [[ -z "${EVIDENCE_DIR}" || -z "${RUNS_DIR}" ]]; then
  echo "Usage: $0 --evidence <evidence_dir> --runs <runs_dir>" >&2
  exit 1
fi

if [[ ! -f "${REGISTRY_FILE}" ]]; then
  echo "Error: Registry file not found at ${REGISTRY_FILE}" >&2
  exit 1
fi

python3 - "${EVIDENCE_DIR}" "${RUNS_DIR}" "${REGISTRY_FILE}" <<'PYEOF'
import os
import sys
import json
import glob

evidence_dir = sys.argv[1]
runs_dir = sys.argv[2]
registry_file = sys.argv[3]

def find_file(name):
    # Try directly under evidence_dir, then under evidence_dir/unit/
    p1 = os.path.join(evidence_dir, name)
    if os.path.isfile(p1):
        return p1
    p2 = os.path.join(evidence_dir, "unit", name)
    if os.path.isfile(p2):
        return p2
    return None

def read_file_content(name):
    p = find_file(name)
    if not p or not os.path.isfile(p):
        return f"<file {name} not found>"
    with open(p, "r", encoding="utf-8") as f:
        content = f.read()
    if not content.strip():
        return "empty"
    return content.strip()

def parse_test_json(json_path):
    # Parses go test -json output into:
    # 1. pkg_failed: set of packages that failed at package level
    # 2. test_events: map of (pkg, test_name) -> list of actions
    pkg_failed = set()
    test_events = {}

    if not json_path or not os.path.isfile(json_path):
        return pkg_failed, test_events

    with open(json_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            pkg = ev.get("Package", "")
            test = ev.get("Test", "")
            action = ev.get("Action", "")

            if not test and action == "fail":
                pkg_failed.add(pkg)

            if test:
                key = (pkg, test)
                if key not in test_events:
                    test_events[key] = []
                test_events[key].append(action)

    return pkg_failed, test_events

def eval_status(pkg, test_func, pkg_failed, test_events):
    expected_pkg = "github.com/strycks/rgw-tiering-algo/" + pkg
    if expected_pkg in pkg_failed:
        return "FAIL"

    has_fail = False
    has_pass = False
    has_skip = False
    found = False

    prefix = test_func + "/"
    for (p, t), actions in test_events.items():
        if p != expected_pkg:
            continue
        if t == test_func or t.startswith(prefix):
            found = True
            for a in actions:
                if a == "fail":
                    has_fail = True
                elif a == "pass" and t == test_func:
                    has_pass = True
                elif a == "skip" and t == test_func:
                    has_skip = True

    if not found:
        return "NOT_RUN"
    if has_fail:
        return "FAIL"
    if has_pass:
        return "PASS"
    if has_skip:
        return "SKIP"
    return "NOT_RUN"

# 1. Parse Registry
registry = []
with open(registry_file, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 5:
            cid, pkg, fn, desc, status = parts[0], parts[1], parts[2], parts[3], parts[4]
            if cid.lower() == "id":
                continue
            registry.append({
                "id": cid,
                "pkg": pkg,
                "test_func": fn,
                "desc": desc,
                "status": status,
            })

normal_json_path = find_file("normal.json")
race_json_path = find_file("race.json")

norm_pkg_fail, norm_events = parse_test_json(normal_json_path)
race_pkg_fail, race_events = parse_test_json(race_json_path)

rows = []
total_pass = 0
total_fail = 0
total_skip = 0
total_not_run = 0
total_deferred = 0
total_retired = 0

for entry in registry:
    cid = entry["id"]
    pkg = entry["pkg"]
    fn = entry["test_func"]
    is_deferred = (entry["status"] == "deferred")
    is_retired = (entry["status"] == "retired")

    if is_deferred:
        norm_st = "DEFERRED"
        race_st = "DEFERRED"
        res = "DEFERRED"
        total_deferred += 1
    elif is_retired:
        norm_st = "RETIRED"
        race_st = "RETIRED"
        res = "RETIRED"
        total_retired += 1
    else:
        norm_st = eval_status(pkg, fn, norm_pkg_fail, norm_events)
        race_st = eval_status(pkg, fn, race_pkg_fail, race_events)
        if norm_st == "PASS" and race_st == "PASS":
            res = "PASS"
            total_pass += 1
        elif norm_st == "FAIL" or race_st == "FAIL":
            res = "FAIL"
            total_fail += 1
        elif norm_st == "SKIP" or race_st == "SKIP":
            res = "SKIP"
            total_skip += 1
        else:
            res = "NOT_RUN"
            total_not_run += 1

    rows.append({
        "id": cid,
        "pkg": pkg,
        "normal": norm_st,
        "race": race_st,
        "result": res,
    })

# 2. Print Markdown Report
print("### Unit Test Results")
print("")
print(f"- **Total Registered**: {len(rows)}")
print(f"- **PASS**: {total_pass}")
print(f"- **FAIL**: {total_fail}")
print(f"- **SKIP**: {total_skip}")
print(f"- **NOT_RUN**: {total_not_run}")
print(f"- **DEFERRED**: {total_deferred}")
print(f"- **RETIRED**: {total_retired}")
print("")
print("| ID | package | normal | race | result |")
print("|---|---|---|---|---|")
for r in rows:
    print(f"| {r['id']} | {r['pkg']} | {r['normal']} | {r['race']} | {r['result']} |")
print("")

print("### Environment and Build Verification")
print("")
print("#### `normal.rc`")
print("```")
print(read_file_content("normal.rc"))
print("```")
print("")
print("#### `race.rc`")
print("```")
print(read_file_content("race.rc"))
print("```")
print("")
print("#### `vet.rc`")
print("```")
print(read_file_content("vet.rc"))
print("```")
print("")
print("#### `gofmt.cmd`")
print("```")
print(read_file_content("gofmt.cmd"))
print("```")
print("")
print("#### `gofmt.raw`")
print("```")
print(read_file_content("gofmt.raw"))
print("```")
print("")
print("#### `gofmt.out`")
print("```")
print(read_file_content("gofmt.out"))
print("```")
print("")

print("#### `binary.txt` (VCS Metadata)")
print("```")
bin_content = read_file_content("binary.txt")
filtered_bin = []
for line in bin_content.splitlines():
    if "vcs.revision" in line or "vcs.modified" in line:
        filtered_bin.append(line.strip())
if filtered_bin:
    print("\n".join(filtered_bin))
else:
    print(bin_content)
print("```")
print("")

print("#### `head.txt`")
print("```")
print(read_file_content("head.txt"))
print("```")
print("")

print("#### `main_status.diff`")
print("```")
print(read_file_content("main_status.diff"))
print("```")
print("")

# 3. Print Run Directory Reports
run_dirs = []
if runs_dir and os.path.isdir(runs_dir):
    for entry in sorted(os.listdir(runs_dir)):
        p = os.path.join(runs_dir, entry)
        if os.path.isdir(p):
            run_dirs.append(p)

if run_dirs:
    print("### Experiment Run Outputs")
    print("")
    for rd in run_dirs:
        run_name = os.path.basename(rd)
        print(f"#### Run: `{run_name}`")
        print(f"- **RUN_ID**: `{run_name}`")
        print("")

        manifest_path = os.path.join(rd, "manifest.json")
        cats = []
        if os.path.isfile(manifest_path):
            try:
                with open(manifest_path, "r", encoding="utf-8") as mf:
                    mdata = json.load(mf)
                    exp_res = mdata.get("experiment_resolved", {})
                    cats = exp_res.get("size_categories", [])
            except Exception:
                pass

        if not cats:
            # Fallback to directories under categories/
            cats_dir = os.path.join(rd, "categories")
            if os.path.isdir(cats_dir):
                for cd in sorted(os.listdir(cats_dir)):
                    if os.path.isdir(os.path.join(cats_dir, cd)):
                        cats.append({"name": cd, "size_bytes": 0})

        print("| Category | Size | Status | Chosen ID | Train Ties |")
        print("|---|---|---|---|---|")
        for cat in cats:
            cname = cat.get("name", "")
            csize = cat.get("size_bytes", 0)
            prop_path = os.path.join(rd, "categories", cname, "proposal.json")
            prop_status = "UNKNOWN"
            chosen_id = "-"
            train_ties = "-"
            if os.path.isfile(prop_path):
                try:
                    with open(prop_path, "r", encoding="utf-8") as pf:
                        pdata = json.load(pf)
                        prop_status = pdata.get("status", "UNKNOWN")
                        cid = pdata.get("chosen_id")
                        if cid:
                            chosen_id = cid
                        ties = pdata.get("train_ties_with_chosen")
                        if ties is not None:
                            train_ties = str(ties)
                except Exception:
                    pass
            print(f"| {cname} | {csize} | {prop_status} | `{chosen_id}` | {train_ties} |")

        print("")

        # Sweep Alpha Counts Table per FIX_v3 §10.2
        print("##### Sweep Alpha Counts")
        print("")
        print("| Category | Alpha | Records Train | Records Test | Pairs Train | Pairs Test |")
        print("|---|---|---|---|---|---|")
        for cat in cats:
            cname = cat.get("name", "")
            sweep_path = os.path.join(rd, "categories", cname, "sweep.json")
            if os.path.isfile(sweep_path):
                try:
                    with open(sweep_path, "r", encoding="utf-8") as sf:
                        sdata = json.load(sf)
                        for a in sdata.get("alphas", []):
                            alpha_val = a.get("alpha", 0.0)
                            counts = a.get("counts", {})
                            rt = counts.get("records_train", 0)
                            rtest = counts.get("records_test", 0)
                            pt = counts.get("pairs_train", 0)
                            ptest = counts.get("pairs_test", 0)
                            print(f"| {cname} | {alpha_val} | {rt} | {rtest} | {pt} | {ptest} |")
                except Exception:
                    pass
        print("")

        report_md = os.path.join(rd, "report.md")
        if os.path.isfile(report_md):
            with open(report_md, "r", encoding="utf-8") as rf:
                print(rf.read().strip())
        else:
            print(f"> Error: report.md not found in {rd}")
        print("")
        print("---")
        print("")

PYEOF

echo "### Static Code Invariants"
echo ""
echo "#### \`grep -n 'fast.BuildThetaGrid' cmd/rgw-tiering-sim/main.go\`"
echo '```'
(cd "${ROOT_DIR}" && grep -n 'fast.BuildThetaGrid' cmd/rgw-tiering-sim/main.go || true)
echo '```'
echo ""
echo "#### \`grep -rn 'err == nil|Err == nil' ...\`"
echo '```'
(cd "${ROOT_DIR}" && grep -rn 'err == nil\|Err == nil' cmd internal/report internal/artifact internal/config internal/gen internal/trace --include='*.go' | grep -v '_test.go' || true)
echo '```'
