#!/usr/bin/env python3
"""Builds the TC01–TC05 vanilla/cancel comparison table (docs/PLANS/transition-cancel/PLAN_v1.md §3, §4.3).

Usage: cancel_report.py <vanilla_evidence_run_dir> <cancel_evidence_run_dir> > cancel_report.md
Every value comes from evidence files; a missing file is reported as MISSING and the exit status is 1.
"""
import glob
import json
import os
import sys

CASES = ["TC01", "TC02", "TC03", "TC04", "TC05"]
# (outcome, error_code, decision, patch log line) per variant; PLAN_v1 §3.
EXPECTED = {
    "vanilla": {
        "TC01": ("COMPLETED", None, "row5", "absent"),
        "TC02": ("STALE", -125, "row4", "absent"),
        "TC03": ("NOT_FOUND", None, "row3", "absent"),
        "TC04": ("NOT_FOUND", None, "row3", "absent"),
        "TC05": ("COMPLETED", None, "row5", "absent"),
    },
    "cancel": {
        "TC01": ("COMPLETED", None, "row5", "absent"),
        "TC02": ("STALE", -125, "row1", "present"),
        "TC03": ("STALE", -125, "row1", "present"),
        "TC04": ("STALE", -125, "row1", "present"),
        "TC05": ("COMPLETED", None, "row5", "absent"),
    },
}
MARKER = "final publication canceled"


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return None


def case_row(run_dir, case):
    d = os.path.join(run_dir, case)
    row = {"case": case}
    variant = read(os.path.join(d, "variant.txt"))
    row["variant"] = variant.split()[0].split("=", 1)[1] if variant else "MISSING"
    status = read(os.path.join(d, "status"))
    row["status"] = status.strip() if status else "MISSING"
    resp_raw = read(os.path.join(d, "responses", "main.json"))
    resp = json.loads(resp_raw) if resp_raw else None
    row["outcome"] = resp.get("outcome", "MISSING") if resp else "MISSING"
    row["error_code"] = resp.get("error_code", "MISSING") if resp else "MISSING"
    row["decision"] = "MISSING"
    job_id = resp.get("job_id") if resp else None
    marker = "MISSING"
    for out in glob.glob(os.path.join(d, "daemon", "*", "stdout")):
        for line in (read(out) or "").splitlines():
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("event") == "transition" and rec.get("job_id") == job_id:
                row["decision"] = rec.get("decision", "MISSING")
    errs = glob.glob(os.path.join(d, "daemon", "*", "stderr"))
    if errs:
        marker = "present" if any(MARKER in (read(e) or "") for e in errs) else "absent"
    row["marker"] = marker
    before = read(os.path.join(d, "cold_before.txt"))
    after = read(os.path.join(d, "cold_after.txt"))
    if before is None or after is None:
        row["cold_extra"] = "MISSING"
    else:
        row["cold_extra"] = len(set(after.split()) - set(before.split()))
    asserts = read(os.path.join(d, "assertions.txt")) or ""
    row["assert_fail"] = sum(1 for l in asserts.splitlines() if not l.startswith(("PASS", "NOT_RUN")))
    row["assert_pass"] = sum(1 for l in asserts.splitlines() if l.startswith("PASS"))
    return row


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: cancel_report.py <vanilla_run_dir> <cancel_run_dir>")
    ok = True
    print("# transition-cancel TC01–TC05\n")
    for variant, run_dir in (("vanilla", sys.argv[1]), ("cancel", sys.argv[2])):
        print(f"## {variant} (`{os.path.basename(os.path.normpath(run_dir))}`)\n")
        print("| Case | Status | Outcome | error_code | Decision | Patch log | COLD extra | Asserts PASS/FAIL | Matches PLAN §3 |")
        print("|---|---|---|---|---|---|---|---|---|")
        for case in CASES:
            r = case_row(run_dir, case)
            exp = EXPECTED[variant][case]
            match = (r["variant"] == variant and r["outcome"] == exp[0]
                     and (exp[1] is None or r["error_code"] == exp[1])
                     and r["decision"] == exp[2] and r["marker"] == exp[3])
            if "MISSING" in (str(v) for v in r.values()) or not match:
                ok = False
            print(f"| {case} | {r['status']} | {r['outcome']} | {r['error_code']} | {r['decision']} | {r['marker']} "
                  f"| {r['cold_extra']} | {r['assert_pass']}/{r['assert_fail']} | {'yes' if match else 'NO'} |")
        print()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
