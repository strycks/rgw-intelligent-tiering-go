#!/usr/bin/env python3
"""lookup_report.py — Generate markdown report for lookup integration tests (M6).

Usage: lookup_report.py <evidence_run_dir>
Prints markdown tables for:
  1. LK01-LK11 discover comparison (from LK*/lookup_compare.json)
  2. LK12 transition precheck comparison
  3. LK14 ramp measurements
If data for a table is missing, prints "not evidenced" for that section.
Exits 0 on empty directory.
"""

import glob
import json
import os
import sys


def report_compare_table(evidence_dir):
    pattern = os.path.join(evidence_dir, "LK*", "lookup_compare.json")
    files = sorted(glob.glob(pattern))
    rows = []

    for fpath in files:
        case_name = os.path.basename(os.path.dirname(fpath))
        try:
            with open(fpath, encoding="utf-8") as f:
                data = json.load(f)
                variants = data.get("variants", [])
                for v in variants:
                    rows.append({
                        "case": case_name,
                        "variant": v.get("name", ""),
                        "expected_path": v.get("expected_path", ""),
                        "point_path": v.get("point_path", ""),
                        "list_path": v.get("list_path", ""),
                        "point_outcome": v.get("point_outcome", ""),
                        "list_outcome": v.get("list_outcome", ""),
                        "equal": "true" if v.get("equal") else "false",
                    })
        except (OSError, json.JSONDecodeError) as e:
            sys.stderr.write(f"debug: reading {fpath} failed: {e}\n")

    print("### LK01–LK11 Discovery Comparison\n")
    if not rows:
        print("not evidenced\n")
        return

    print("| Case | Variant | Expected path | Point path | List path | Point outcome | List outcome | Equal |")
    print("|---|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['case']} | {r['variant']} | {r['expected_path']} | {r['point_path']} | {r['list_path']} | {r['point_outcome']} | {r['list_outcome']} | {r['equal']} |")
    print()


def collect_transition_logs(case_dir):
    logs = {}
    stdout_files = glob.glob(os.path.join(case_dir, "daemon", "*", "stdout"))
    daemon_stdout = os.path.join(case_dir, "daemon.stdout")
    if os.path.exists(daemon_stdout) and daemon_stdout not in stdout_files:
        stdout_files.append(daemon_stdout)

    for p in stdout_files:
        if not os.path.isfile(p):
            continue
        try:
            with open(p, encoding="utf-8", errors="replace") as f:
                for line in f:
                    line = line.strip()
                    if not line.startswith("{") or '"event":"transition"' not in line:
                        continue
                    try:
                        record = json.loads(line)
                        if record.get("event") == "transition":
                            job_id = record.get("job_id", "")
                            if job_id:
                                logs[job_id] = record
                    except json.JSONDecodeError:
                        continue
        except OSError as e:
            sys.stderr.write(f"debug: reading {p} failed: {e}\n")
    return logs


def report_lk12_table(evidence_dir):
    lk12_dir = os.path.join(evidence_dir, "LK12")
    resp_dir = os.path.join(lk12_dir, "responses")

    print("### LK12 Transition Pre-check Comparison\n")
    if not os.path.isdir(resp_dir):
        print("not evidenced\n")
        return

    trans_logs = collect_transition_logs(lk12_dir)
    requests = ["t1", "t2", "t3", "t4", "t5"]
    modes = ["point", "list"]
    rows = []

    for step in requests:
        for mode in modes:
            resp_name = f"{mode}-{step}"
            resp_file = os.path.join(resp_dir, f"{resp_name}.json")
            if not os.path.exists(resp_file):
                continue
            try:
                with open(resp_file, encoding="utf-8") as f:
                    resp_data = json.load(f)
                    job_id = resp_data.get("job_id", "")
                    log_rec = trans_logs.get(job_id, {})
                    rows.append({
                        "step": step,
                        "mode": mode,
                        "outcome": resp_data.get("outcome", ""),
                        "decision": log_rec.get("decision", ""),
                        "lookup": log_rec.get("lookup", ""),
                        "lookup_us": log_rec.get("lookup_us", 0),
                        "precheck_us": log_rec.get("precheck_us", 0),
                        "copy_us": log_rec.get("copy_us", 0),
                        "postcheck_us": log_rec.get("postcheck_us", 0),
                    })
            except (OSError, json.JSONDecodeError) as e:
                sys.stderr.write(f"debug: reading {resp_file} failed: {e}\n")

    if not rows:
        print("not evidenced\n")
        return

    print("| Request | Mode | Outcome | Decision | Lookup | Lookup (µs) | Precheck (µs) | Copy (µs) | Postcheck (µs) |")
    print("|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['step']} | {r['mode']} | {r['outcome']} | {r['decision']} | {r['lookup']} | {r['lookup_us']} | {r['precheck_us']} | {r['copy_us']} | {r['postcheck_us']} |")
    print()


def extract_last_metrics(stdout_file):
    if not os.path.isfile(stdout_file):
        return {}
    last_m = {}
    try:
        with open(stdout_file, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if line.startswith("{") and '"event":"metrics"' in line:
                    try:
                        rec = json.loads(line)
                        if rec.get("event") == "metrics":
                            last_m = rec
                    except json.JSONDecodeError:
                        continue
    except OSError as e:
        sys.stderr.write(f"debug: reading {stdout_file} failed: {e}\n")
    return last_m


def report_lk14_table(evidence_dir):
    lk14_dir = os.path.join(evidence_dir, "LK14")
    ramp_dir = os.path.join(lk14_dir, "ramp")

    print("### LK14 Ramp Benchmark Measurements (Descriptive)\n")
    if not os.path.isdir(ramp_dir):
        print("not evidenced\n")
        return

    point_summary_file = os.path.join(ramp_dir, "point.summary.json")
    list_summary_file = os.path.join(ramp_dir, "list.summary.json")

    rows = []
    for mode, sfile in [("point", point_summary_file), ("list", list_summary_file)]:
        if not os.path.exists(sfile):
            continue
        try:
            with open(sfile, encoding="utf-8") as f:
                sdata = json.load(f)
                total = sdata.get("total_items", 0)
                completed = sdata.get("items_by_final", {}).get("COMPLETED", 0)
                elapsed_s = sdata.get("elapsed_s", 0)
                thpt = sdata.get("throughput_items_per_s", 0)

                inv_dirs = sorted(glob.glob(os.path.join(lk14_dir, "daemon", f"*-{mode}")))
                if not inv_dirs:
                    inv_dirs = sorted(glob.glob(os.path.join(lk14_dir, "daemon", "*")))
                metrics_data = {}
                for idir in inv_dirs:
                    m = extract_last_metrics(os.path.join(idir, "stdout"))
                    if m:
                        metrics_data = m

                rows.append({
                    "mode": mode,
                    "total": total,
                    "completed": completed,
                    "elapsed_s": f"{elapsed_s:.2f}" if isinstance(elapsed_s, (int, float)) else str(elapsed_s),
                    "thpt": f"{thpt:.1f}" if isinstance(thpt, (int, float)) else str(thpt),
                    "lookup_point": metrics_data.get("lookup_point", 0),
                    "lookup_list": metrics_data.get("lookup_list", 0),
                    "fb_absent": metrics_data.get("lookup_fallback_absent", 0),
                    "fb_pending": metrics_data.get("lookup_fallback_pending", 0),
                    "fb_mismatch": metrics_data.get("lookup_fallback_mismatch", 0),
                    "fb_error": metrics_data.get("lookup_fallback_error", 0),
                })
        except (OSError, json.JSONDecodeError) as e:
            sys.stderr.write(f"debug: reading {sfile} failed: {e}\n")

    if not rows:
        print("not evidenced\n")
        return

    print("| Mode | Total | Completed | Elapsed (s) | Thpt (items/s) | Lookup Point | Lookup List | FB Absent | FB Pending | FB Mismatch | FB Error |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['mode']} | {r['total']} | {r['completed']} | {r['elapsed_s']} | {r['thpt']} | {r['lookup_point']} | {r['lookup_list']} | {r['fb_absent']} | {r['fb_pending']} | {r['fb_mismatch']} | {r['fb_error']} |")
    print()


def main():
    evidence_dir = sys.argv[1] if len(sys.argv) > 1 else "."
    print("# Storage Class Transition Index Lookup Report\n")
    report_compare_table(evidence_dir)
    report_lk12_table(evidence_dir)
    report_lk14_table(evidence_dir)


if __name__ == "__main__":
    main()
