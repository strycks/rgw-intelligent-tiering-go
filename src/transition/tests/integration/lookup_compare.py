#!/usr/bin/env python3
# lookup_compare.py — Compare discover responses between point and list modes.
#
# Responsibility: Compares response fields, exit codes, and lookup paths between point and list modes.
# Inputs/Outputs: <case_dir> -> TSV on stdout, lookup_compare.json written, exit 0 (success/mismatch) or 2 (invalid TSV/args).
# Ownership: Integration test suite component for transition lookup comparison.
# What it does NOT do: Does not run daemon or CLI commands; does not modify responses or logs.
# Spec: docs/PLANS/transition-lookup/PLAN_v1.md §8.1, FIX_v1.md §3.4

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
}

EXP_OUTCOME_MAP = {
    "D": "DISCOVERED",
    "NF": "NOT_FOUND",
    "-": "-",
}

FIELDS_TO_COMPARE = [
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


def fail_usage(msg):
    sys.stderr.write(f"error: {msg}\n")
    sys.exit(2)


def parse_variants(tsv_path):
    if not os.path.isfile(tsv_path):
        fail_usage(f"variants.tsv not found or not a regular file: {tsv_path}")

    raw_data = b""
    try:
        with open(tsv_path, "rb") as f:
            raw_data = f.read()
    except OSError as e:
        fail_usage(f"failed to read {tsv_path}: {e}")

    text_data = ""
    try:
        text_data = raw_data.decode("utf-8")
    except UnicodeDecodeError as e:
        fail_usage(f"failed to decode {tsv_path} as utf-8: {e}")

    lines = text_data.splitlines(keepends=True)
    variants = []
    seen_names = set()

    # variants.tsv record rule (shared by lookup.sh and lookup_compare.py):
    # - a record is one line without its trailing "\n"; nothing else is stripped;
    # - skip the line when it is empty or starts with "#";
    # - split on every TAB; there must be exactly 5 fields; empty fields are kept;
    # - field 3 (version) equal to "" (two double quotes) or empty means no version.

    for line_num, line in enumerate(lines, 1):
        if line.endswith("\n"):
            line = line[:-1]
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) != 5:
            fail_usage(f"line {line_num} does not have exactly 5 tab-separated fields: {line!r}")

        name, key, version, path_code, outcome_code = parts

        if not name:
            fail_usage(f"line {line_num} has empty name")
        if name in seen_names:
            fail_usage(f"duplicate variant name {name!r} at line {line_num}")
        seen_names.add(name)

        if path_code not in EXP_PATH_MAP:
            fail_usage(f"invalid path code {path_code!r} at line {line_num}")
        if outcome_code not in EXP_OUTCOME_MAP:
            fail_usage(f"invalid outcome code {outcome_code!r} at line {line_num}")

        actual_version = "" if (version == '""' or not version) else version
        variants.append({
            "name": name,
            "key": key,
            "version": actual_version,
            "expected_path": EXP_PATH_MAP[path_code],
            "expected_outcome": EXP_OUTCOME_MAP[outcome_code],
        })

    if not variants:
        fail_usage(f"no valid variants found in {tsv_path}")

    return variants


def inspect_mode(base_dir, mode, name, mismatches):
    resp_path = os.path.join(base_dir, "responses", f"{mode}-{name}.json")
    exit_path = os.path.join(base_dir, "responses", f"{mode}-{name}.exit")
    meta_path = os.path.join(base_dir, "responses", f"{mode}-{name}.meta.json")

    resp_valid = True
    resp_obj = None

    if not os.path.isfile(resp_path):
        mismatches.append(f"{mode}: response missing")
        resp_valid = False
    else:
        try:
            with open(resp_path, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                mismatches.append(f"{mode}: response not an object")
                resp_valid = False
            else:
                resp_obj = data
                for field in FIELDS_TO_COMPARE:
                    if field not in resp_obj:
                        mismatches.append(f"{mode}: field {field} missing")
                        resp_valid = False
                job_id = resp_obj.get("job_id")
                if not isinstance(job_id, str) or not job_id:
                    mismatches.append(f"{mode}: field job_id missing")
                    resp_valid = False
        except (OSError, ValueError):
            mismatches.append(f"{mode}: response invalid json")
            resp_valid = False

    exit_code = None
    if not os.path.isfile(exit_path):
        mismatches.append(f"{mode}: exit code missing")
    else:
        try:
            with open(exit_path, encoding="utf-8") as f:
                content = f.read().strip()
            exit_code = int(content)
        except (OSError, ValueError):
            mismatches.append(f"{mode}: exit code missing")

    meta_valid = True
    meta_inv = None
    if not os.path.isfile(meta_path):
        mismatches.append(f"{mode}: meta invalid")
        meta_valid = False
    else:
        try:
            with open(meta_path, encoding="utf-8") as f:
                meta_data = json.load(f)
            if not isinstance(meta_data, dict):
                mismatches.append(f"{mode}: meta invalid")
                meta_valid = False
            else:
                inv_id = meta_data.get("invocation_id")
                meta_job = meta_data.get("job_id")
                resp_job = resp_obj.get("job_id") if isinstance(resp_obj, dict) else None
                if (
                    not isinstance(inv_id, str)
                    or not inv_id.endswith(f"-{mode}")
                    or resp_job is None
                    or not isinstance(resp_job, str)
                    or not resp_job
                    or meta_job != resp_job
                ):
                    mismatches.append(f"{mode}: meta invalid")
                    meta_valid = False
                else:
                    meta_inv = inv_id
        except (OSError, ValueError):
            mismatches.append(f"{mode}: meta invalid")
            meta_valid = False

    path = "not_evidenced"
    if resp_valid and meta_valid and meta_inv and resp_obj is not None:
        stdout_path = os.path.join(base_dir, "daemon", meta_inv, "stdout")
        job_id = resp_obj.get("job_id")
        matching_records = []
        try:
            with open(stdout_path, encoding="utf-8", errors="replace") as f:
                for line in f:
                    line = line.strip()
                    if not line.startswith("{"):
                        continue
                    try:
                        rec = json.loads(line)
                        if isinstance(rec, dict) and rec.get("event") == "discover" and rec.get("job_id") == job_id:
                            matching_records.append(rec)
                    except json.JSONDecodeError:
                        continue
        except OSError:
            pass

        if len(matching_records) != 1:
            mismatches.append(f"{mode}: discover log count={len(matching_records)}")
            path = "not_evidenced"
        else:
            rec = matching_records[0]
            lookup_val = rec.get("lookup")
            if isinstance(lookup_val, str) and lookup_val:
                path = lookup_val
            else:
                mismatches.append(f"{mode}: discover log without lookup")
                path = "not_evidenced"

    outcome_val = resp_obj.get("outcome") if (resp_valid and resp_obj is not None) else None
    outcome = outcome_val if isinstance(outcome_val, str) else "not_evidenced"
    return {
        "resp_obj": resp_obj,
        "exit_code": exit_code,
        "path": path,
        "outcome": outcome,
        "evidence_ok": resp_valid and (exit_code is not None) and meta_valid and (resp_obj is not None),
    }


def main():
    if len(sys.argv) < 2:
        fail_usage("missing case_dir argument")

    base_dir = sys.argv[1]
    tsv_path = os.path.join(base_dir, "variants.tsv")
    variants = parse_variants(tsv_path)

    compare_results = []
    tsv_output_rows = []

    for v in variants:
        name = v["name"]
        mismatches = []

        point_info = inspect_mode(base_dir, "point", name, mismatches)
        list_info = inspect_mode(base_dir, "list", name, mismatches)

        equal = False
        if point_info["evidence_ok"] and list_info["evidence_ok"]:
            p_obj = point_info["resp_obj"]
            l_obj = list_info["resp_obj"]
            p_exit = point_info["exit_code"]
            l_exit = list_info["exit_code"]

            diff_found = False
            if p_exit != l_exit:
                mismatches.append(f"exit_code: point={p_exit} list={l_exit}")
                diff_found = True

            if p_obj is not None and l_obj is not None:
                for field in FIELDS_TO_COMPARE:
                    pval = p_obj.get(field)
                    lval = l_obj.get(field)
                    if pval != lval:
                        mismatches.append(f"{field}: point={pval} list={lval}")
                        diff_found = True

            if not diff_found:
                equal = True

        item = {
            "name": name,
            "key": v["key"],
            "version": v["version"],
            "expected_path": v["expected_path"],
            "expected_outcome": v["expected_outcome"],
            "point_path": point_info["path"],
            "list_path": list_info["path"],
            "point_outcome": point_info["outcome"],
            "list_outcome": list_info["outcome"],
            "point_exit": point_info["exit_code"],
            "list_exit": list_info["exit_code"],
            "equal": equal,
            "mismatches": mismatches,
        }
        compare_results.append(item)
        tsv_output_rows.append(f"{name}\t{'true' if equal else 'false'}\t{point_info['path']}\t{list_info['path']}")

    out_json_path = os.path.join(base_dir, "lookup_compare.json")
    try:
        with open(out_json_path, "w", encoding="utf-8") as f:
            json.dump({"variants": compare_results}, f, indent=2)
    except OSError as e:
        fail_usage(f"failed to write {out_json_path}: {e}")

    for row in tsv_output_rows:
        print(row)

    sys.exit(0)


if __name__ == "__main__":
    main()
