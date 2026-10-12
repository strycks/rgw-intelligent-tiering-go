#!/usr/bin/env python3
# lookup_report.py — Generate markdown report for lookup integration tests (LK01–LK14).
#
# Responsibility: Formats comparison tables and ramp metrics from test evidence into markdown.
# Inputs/Outputs: <evidence_run_dir> -> Markdown report on stdout, exit 0.
# Ownership: Integration test suite report generator per FIX_v1 §3.5.
# What it does NOT do: Does not evaluate assertions, run benchmarks, or calculate ratios.
# Spec: docs/PLANS/transition-lookup/PLAN_v1.md §8.1, FIX_v1.md §3.5

import glob
import json
import os
import sys


def format_field_val(data, key):
    if not isinstance(data, dict) or key not in data:
        return "not evidenced"
    val = data[key]
    if val is None:
        return "no samples"
    if key in ("completed_objects_per_sec", "finished_items_per_sec") and isinstance(val, (int, float)):
        return f"{float(val):.2f}"
    if isinstance(val, float):
        return f"{val:.2f}"
    return str(val)


def report_lk01_lk11_table(evidence_dir):
    print("### LK01–LK11 Discovery Comparison\n")
    pattern = os.path.join(evidence_dir, "LK*", "lookup_compare.json")
    json_files = sorted(glob.glob(pattern))
    case_dirs = sorted(glob.glob(os.path.join(evidence_dir, "LK*")))
    # Filter to LK01..LK11
    target_case_dirs = []
    for cd in case_dirs:
        bname = os.path.basename(cd)
        if bname.startswith("LK") and len(bname) >= 4:
            try:
                num = int(bname[2:4])
                if 1 <= num <= 11:
                    target_case_dirs.append(cd)
            except ValueError:
                pass

    if not target_case_dirs and not json_files:
        print("not evidenced\n")
        return

    # If we have target case dirs or json files, assemble rows
    active_dirs = target_case_dirs if target_case_dirs else [os.path.dirname(f) for f in json_files]
    active_dirs = sorted(set(active_dirs))

    rows = []
    for cdir in active_dirs:
        case_name = os.path.basename(cdir)
        fpath = os.path.join(cdir, "lookup_compare.json")
        if not os.path.isfile(fpath):
            rows.append({
                "case": case_name,
                "variant": "not evidenced",
                "expected_path": "not evidenced",
                "point_path": "not evidenced",
                "list_path": "not evidenced",
                "point_outcome": "not evidenced",
                "list_outcome": "not evidenced",
                "equal": "not evidenced",
            })
            continue

        try:
            with open(fpath, encoding="utf-8") as f:
                data = json.load(f)
            variants = data.get("variants") if isinstance(data, dict) else None
            if not isinstance(variants, list) or not variants:
                rows.append({
                    "case": case_name,
                    "variant": "not evidenced",
                    "expected_path": "not evidenced",
                    "point_path": "not evidenced",
                    "list_path": "not evidenced",
                    "point_outcome": "not evidenced",
                    "list_outcome": "not evidenced",
                    "equal": "not evidenced",
                })
            else:
                for v in variants:
                    if not isinstance(v, dict):
                        rows.append({
                            "case": case_name,
                            "variant": "not evidenced",
                            "expected_path": "not evidenced",
                            "point_path": "not evidenced",
                            "list_path": "not evidenced",
                            "point_outcome": "not evidenced",
                            "list_outcome": "not evidenced",
                            "equal": "not evidenced",
                        })
                        continue

                    def _str_col(val):
                        return val if isinstance(val, str) and val else "not evidenced"

                    eq_val = v.get("equal")
                    if eq_val is True:
                        equal_str = "true"
                    elif eq_val is False:
                        equal_str = "false"
                    else:
                        equal_str = "not evidenced"

                    rows.append({
                        "case": case_name,
                        "variant": _str_col(v.get("name")),
                        "expected_path": _str_col(v.get("expected_path")),
                        "point_path": _str_col(v.get("point_path")),
                        "list_path": _str_col(v.get("list_path")),
                        "point_outcome": _str_col(v.get("point_outcome")),
                        "list_outcome": _str_col(v.get("list_outcome")),
                        "equal": equal_str,
                    })
        except (OSError, ValueError):
            rows.append({
                "case": case_name,
                "variant": "not evidenced",
                "expected_path": "not evidenced",
                "point_path": "not evidenced",
                "list_path": "not evidenced",
                "point_outcome": "not evidenced",
                "list_outcome": "not evidenced",
                "equal": "not evidenced",
            })

    if not rows:
        print("not evidenced\n")
        return

    print("| Case | Variant | Expected path | Point path | List path | Point outcome | List outcome | Equal |")
    print("|---|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['case']} | {r['variant']} | {r['expected_path']} | {r['point_path']} | {r['list_path']} | {r['point_outcome']} | {r['list_outcome']} | {r['equal']} |")
    print()


def report_lk12_table(evidence_dir):
    print("### LK12 Transition Pre-check Comparison\n")
    lk12_dir = os.path.join(evidence_dir, "LK12")
    if not os.path.isdir(lk12_dir):
        print("not evidenced\n")
        return

    requests = ["t1", "t2", "t3", "t4", "t5"]
    modes = ["point", "list"]
    rows = []

    for step in requests:
        for mode in modes:
            resp_name = f"{mode}-{step}"
            resp_file = os.path.join(lk12_dir, "responses", f"{resp_name}.json")
            meta_file = os.path.join(lk12_dir, "responses", f"{resp_name}.meta.json")

            resp_outcome = "not evidenced"
            job_id = None
            if os.path.isfile(resp_file):
                try:
                    with open(resp_file, encoding="utf-8") as f:
                        resp_data = json.load(f)
                    if isinstance(resp_data, dict):
                        out_val = resp_data.get("outcome")
                        if isinstance(out_val, str) and out_val:
                            resp_outcome = out_val
                        jid = resp_data.get("job_id")
                        if isinstance(jid, str) and jid:
                            job_id = jid
                except (OSError, ValueError):
                    pass

            log_rec = None
            if job_id and os.path.isfile(meta_file):
                try:
                    with open(meta_file, encoding="utf-8") as f:
                        meta_data = json.load(f)
                    if isinstance(meta_data, dict) and meta_data.get("job_id") == job_id:
                        inv_id = meta_data.get("invocation_id")
                        if isinstance(inv_id, str) and inv_id:
                            stdout_file = os.path.join(lk12_dir, "daemon", inv_id, "stdout")
                            if os.path.isfile(stdout_file):
                                matching = []
                                with open(stdout_file, encoding="utf-8", errors="replace") as f:
                                    for line in f:
                                        line = line.strip()
                                        if not line.startswith("{"):
                                            continue
                                        try:
                                            rec = json.loads(line)
                                            if isinstance(rec, dict) and rec.get("event") == "transition" and rec.get("job_id") == job_id:
                                                matching.append(rec)
                                        except json.JSONDecodeError:
                                            continue
                                if len(matching) == 1:
                                    log_rec = matching[0]
                except (OSError, ValueError):
                    pass

            if log_rec is not None:
                dec = log_rec.get("decision")
                decision_val = str(dec) if dec is not None else "not evidenced"
                lk = log_rec.get("lookup")
                lookup_val = str(lk) if lk is not None else "not evidenced"
                lookup_us = format_field_val(log_rec, "lookup_us")
                precheck_us = format_field_val(log_rec, "precheck_us")
                copy_us = format_field_val(log_rec, "copy_us")
                postcheck_us = format_field_val(log_rec, "postcheck_us")
            else:
                decision_val = "not evidenced"
                lookup_val = "not evidenced"
                lookup_us = "not evidenced"
                precheck_us = "not evidenced"
                copy_us = "not evidenced"
                postcheck_us = "not evidenced"

            rows.append({
                "request": step,
                "mode": mode,
                "outcome": resp_outcome,
                "decision": decision_val,
                "lookup": lookup_val,
                "lookup_us": lookup_us,
                "precheck_us": precheck_us,
                "copy_us": copy_us,
                "postcheck_us": postcheck_us,
            })

    print("| Request | Mode | Outcome | Decision | Lookup | Lookup (µs) | Precheck (µs) | Copy (µs) | Postcheck (µs) |")
    print("|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['request']} | {r['mode']} | {r['outcome']} | {r['decision']} | {r['lookup']} | {r['lookup_us']} | {r['precheck_us']} | {r['copy_us']} | {r['postcheck_us']} |")
    print()


def report_lk14_summary_table(evidence_dir):
    print("### LK14 Ramp Summary (descriptive, vstart)\n")
    lk14_dir = os.path.join(evidence_dir, "LK14")
    if not os.path.isdir(lk14_dir):
        print("not evidenced\n")
        return

    ramp_summary_cols = [
        "Mode",
        "num_shards",
        "items_total",
        "COMPLETED",
        "elapsed_us",
        "completed_objects_per_sec",
        "finished_items_per_sec",
        "transition_attempt_latency_p50_us",
        "transition_attempt_latency_p95_us",
        "transition_attempt_latency_p99_us",
        "item_latency_p50_us",
        "item_latency_p95_us",
        "item_latency_p99_us",
    ]

    print("| " + " | ".join(ramp_summary_cols) + " |")
    print("|" + "|".join(["---"] * len(ramp_summary_cols)) + "|")

    for mode in ["point", "list"]:
        stats_file = os.path.join(lk14_dir, "stats-rp.json" if mode == "point" else "stats-rl.json")
        summary_file = os.path.join(lk14_dir, "ramp", f"{mode}.summary.json")

        num_shards = "not evidenced"
        if os.path.isfile(stats_file):
            try:
                with open(stats_file, encoding="utf-8") as f:
                    stats = json.load(f)
                if isinstance(stats, dict) and "num_shards" in stats and isinstance(stats["num_shards"], int):
                    num_shards = str(stats["num_shards"])
            except (OSError, ValueError):
                pass

        if not os.path.isfile(summary_file):
            row_cells = [mode] + ["not evidenced"] * (len(ramp_summary_cols) - 1)
            print("| " + " | ".join(row_cells) + " |")
            continue

        try:
            with open(summary_file, encoding="utf-8") as f:
                sdata = json.load(f)
            if not isinstance(sdata, dict):
                row_cells = [mode] + ["not evidenced"] * (len(ramp_summary_cols) - 1)
                print("| " + " | ".join(row_cells) + " |")
                continue

            by_final = sdata.get("items_by_final")
            completed_str = format_field_val(by_final, "COMPLETED") if isinstance(by_final, dict) else "not evidenced"

            cells = [
                mode,
                num_shards,
                format_field_val(sdata, "items_total"),
                completed_str,
                format_field_val(sdata, "elapsed_us"),
                format_field_val(sdata, "completed_objects_per_sec"),
                format_field_val(sdata, "finished_items_per_sec"),
                format_field_val(sdata, "transition_attempt_latency_p50_us"),
                format_field_val(sdata, "transition_attempt_latency_p95_us"),
                format_field_val(sdata, "transition_attempt_latency_p99_us"),
                format_field_val(sdata, "item_latency_p50_us"),
                format_field_val(sdata, "item_latency_p95_us"),
                format_field_val(sdata, "item_latency_p99_us"),
            ]
            print("| " + " | ".join(cells) + " |")
        except (OSError, ValueError):
            row_cells = [mode] + ["not evidenced"] * (len(ramp_summary_cols) - 1)
            print("| " + " | ".join(row_cells) + " |")

    print()


def report_lk14_metrics_table(evidence_dir):
    print("### LK14 Daemon Metrics (last metrics line)\n")
    lk14_dir = os.path.join(evidence_dir, "LK14")
    if not os.path.isdir(lk14_dir):
        print("not evidenced\n")
        return

    metrics_cols = [
        "Mode",
        "lookup_point",
        "lookup_list",
        "lookup_fallback_absent",
        "lookup_fallback_pending",
        "lookup_fallback_mismatch",
        "lookup_fallback_error",
        "index_lookup_us_sum",
        "index_lookup_us_max",
        "transition_precheck_us_sum",
        "transition_copy_us_sum",
        "transition_postcheck_us_sum",
    ]

    print("| " + " | ".join(metrics_cols) + " |")
    print("|" + "|".join(["---"] * len(metrics_cols)) + "|")

    for mode in ["point", "list"]:
        pattern = os.path.join(lk14_dir, "daemon", f"*-{mode}")
        matching_dirs = sorted([d for d in glob.glob(pattern) if os.path.isdir(d)])
        if len(matching_dirs) != 1:
            row_cells = [mode] + ["not evidenced"] * (len(metrics_cols) - 1)
            print("| " + " | ".join(row_cells) + " |")
            continue

        stdout_file = os.path.join(matching_dirs[0], "stdout")
        if not os.path.isfile(stdout_file):
            row_cells = [mode] + ["not evidenced"] * (len(metrics_cols) - 1)
            print("| " + " | ".join(row_cells) + " |")
            continue

        last_metrics = None
        try:
            with open(stdout_file, encoding="utf-8", errors="replace") as f:
                for line in f:
                    line = line.strip()
                    if not line.startswith("{"):
                        continue
                    try:
                        rec = json.loads(line)
                        if isinstance(rec, dict) and rec.get("event") == "metrics":
                            last_metrics = rec
                    except json.JSONDecodeError:
                        continue
        except OSError:
            pass

        if last_metrics is None:
            row_cells = [mode] + ["not evidenced"] * (len(metrics_cols) - 1)
            print("| " + " | ".join(row_cells) + " |")
            continue

        cells = [mode]
        for field in metrics_cols[1:]:
            cells.append(format_field_val(last_metrics, field))
        print("| " + " | ".join(cells) + " |")

    print()


def main():
    evidence_dir = sys.argv[1] if len(sys.argv) > 1 else "."
    report_lk01_lk11_table(evidence_dir)
    report_lk12_table(evidence_dir)
    report_lk14_summary_table(evidence_dir)
    report_lk14_metrics_table(evidence_dir)
    sys.exit(0)


if __name__ == "__main__":
    main()
