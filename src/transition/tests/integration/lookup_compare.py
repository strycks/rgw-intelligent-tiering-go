#!/usr/bin/env python3
"""lookup_compare.py — Compare discover responses between point and list modes.

Reads $CURRENT_CASE_DIR/variants.tsv, response JSONs, and daemon stdout logs.
Outputs variants TSV to stdout (name <TAB> equal <TAB> point_path <TAB> list_path)
and writes $CURRENT_CASE_DIR/lookup_compare.json.
"""

import glob
import json
import os
import sys

EXP_PATH_MAP = {
    "P": "point",
    "PNF": "point_not_found",
    "FA": "fallback_absent",
    "FP": "fallback_pending",
    "FM": "fallback_mismatch",
    "FE": "fallback_error",
    "L": "list",
}

EXP_OUTCOME_MAP = {
    "D": "DISCOVERED",
    "NF": "NOT_FOUND",
    "-": "-",
}


def read_exit_code(resp_dir, name):
    exit_path = os.path.join(resp_dir, f"{name}.exit")
    if os.path.exists(exit_path):
        try:
            with open(exit_path, encoding="utf-8") as f:
                return int(f.read().strip())
        except (OSError, ValueError):
            pass
    meta_path = os.path.join(resp_dir, f"{name}.meta.json")
    if os.path.exists(meta_path):
        try:
            with open(meta_path, encoding="utf-8") as f:
                meta = json.load(f)
                return meta.get("cli_rc", 0)
        except (OSError, json.JSONDecodeError):
            pass
    return 0


def collect_discover_logs(base_dir):
    logs = {}
    stdout_files = glob.glob(os.path.join(base_dir, "daemon", "*", "stdout"))
    daemon_stdout = os.path.join(base_dir, "daemon.stdout")
    if os.path.exists(daemon_stdout) and daemon_stdout not in stdout_files:
        stdout_files.append(daemon_stdout)

    for p in stdout_files:
        if not os.path.isfile(p):
            continue
        try:
            with open(p, encoding="utf-8", errors="replace") as f:
                for line in f:
                    line = line.strip()
                    if not line.startswith("{") or '"event":"discover"' not in line:
                        continue
                    try:
                        record = json.loads(line)
                        if record.get("event") == "discover":
                            job_id = record.get("job_id", "")
                            if job_id:
                                logs[job_id] = record
                    except json.JSONDecodeError:
                        continue
        except OSError:
            continue
    return logs


def main():
    base_dir = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("CURRENT_CASE_DIR", ".")
    tsv_path = os.path.join(base_dir, "variants.tsv")
    resp_dir = os.path.join(base_dir, "responses")

    if not os.path.exists(tsv_path):
        sys.stderr.write(f"variants.tsv not found in {base_dir}\n")
        sys.exit(1)

    discover_logs = collect_discover_logs(base_dir)

    variants = []
    with open(tsv_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [p.strip() for p in line.split("\t")]
            if len(parts) < 5:
                parts = line.split()
            if len(parts) >= 5:
                name, key, version, raw_exp_path, raw_exp_outcome = parts[:5]
                variants.append({
                    "name": name,
                    "key": key,
                    "version": version if version != '""' else "",
                    "raw_exp_path": raw_exp_path,
                    "exp_path": EXP_PATH_MAP.get(raw_exp_path, raw_exp_path),
                    "raw_exp_outcome": raw_exp_outcome,
                    "exp_outcome": EXP_OUTCOME_MAP.get(raw_exp_outcome, raw_exp_outcome),
                })

    compare_results = []
    fields_to_compare = [
        "outcome",
        "error_code",
        "mtime_ns",
        "olh_epoch",
        "size",
        "storage_class",
        "message",
        "snapshot_flags",
        "snapshot_present",
        "id_tag_real",
        "is_current",
    ]

    for v in variants:
        name = v["name"]
        point_resp_file = os.path.join(resp_dir, f"point-{name}.json")
        list_resp_file = os.path.join(resp_dir, f"list-{name}.json")

        point_data = {}
        list_data = {}
        if os.path.exists(point_resp_file):
            try:
                with open(point_resp_file, encoding="utf-8") as f:
                    point_data = json.load(f)
            except (OSError, json.JSONDecodeError):
                pass
        if os.path.exists(list_resp_file):
            try:
                with open(list_resp_file, encoding="utf-8") as f:
                    list_data = json.load(f)
            except (OSError, json.JSONDecodeError):
                pass

        point_rc = read_exit_code(resp_dir, f"point-{name}")
        list_rc = read_exit_code(resp_dir, f"list-{name}")

        point_job_id = point_data.get("job_id", "")
        list_job_id = list_data.get("job_id", "")

        point_log = discover_logs.get(point_job_id, {})
        list_log = discover_logs.get(list_job_id, {})

        point_path = point_log.get("lookup", "none")
        list_path = list_log.get("lookup", "none")

        mismatches = []
        if point_rc != list_rc:
            mismatches.append(f"exit_code: point={point_rc} list={list_rc}")

        for field in fields_to_compare:
            pval = point_data.get(field)
            lval = list_data.get(field)
            if pval != lval:
                mismatches.append(f"{field}: point={pval} list={lval}")

        equal = (len(mismatches) == 0)

        item = {
            "name": name,
            "equal": equal,
            "expected_path": v["exp_path"],
            "point_path": point_path,
            "list_path": list_path,
            "expected_outcome": v["exp_outcome"],
            "point_outcome": point_data.get("outcome", ""),
            "list_outcome": list_data.get("outcome", ""),
            "mismatches": mismatches,
        }
        compare_results.append(item)

        eq_str = "true" if equal else "false"
        print(f"{name}\t{eq_str}\t{point_path}\t{list_path}")

    out_json_path = os.path.join(base_dir, "lookup_compare.json")
    with open(out_json_path, "w", encoding="utf-8") as f:
        json.dump({"variants": compare_results}, f, indent=2)


if __name__ == "__main__":
    main()
