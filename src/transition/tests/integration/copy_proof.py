#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# copy_proof.py — Verify in-progress transition via daemon metrics and absence of completion.
#
# Responsibility: Reads daemon stdout to prove busy workers during a copy and checks job status.
# Inputs/Outputs: --stdout <file>, --job <id>, --after-ns <ns> -> JSON result on stdout, exit 0/1/2/3.
# Ownership: Integration test harness copy proof verification tool per FIX_v6 §7.2.
# What it does NOT do: Does not modify daemon stdout or send signals to daemon.

import argparse
from datetime import datetime, timezone
import json
import os
import sys


def parse_args():
    parser = argparse.ArgumentParser(description="Prove transition copy in progress")
    parser.add_argument("--stdout", required=True, help="Path to daemon stdout file")
    parser.add_argument("--job", required=True, help="Target job_id")
    parser.add_argument(
        "--after-ns", type=int, required=True, help="t_send_ns timestamp in nanoseconds"
    )
    return parser.parse_args()


def main():
    args = parse_args()
    file_path = args.stdout
    target_job = args.job
    after_sec = args.after_ns // 1_000_000_000

    if not os.path.exists(file_path):
        res = {
            "metrics_line": None,
            "metrics_ts_epoch": None,
            "job_found": False,
            "lines_scanned": 0,
        }
        print(json.dumps(res))
        sys.exit(1)

    try:
        with open(file_path, "r", encoding="utf-8", errors="replace") as f:
            content = f.read()
    except Exception as e:
        sys.stderr.write(f"ERROR: failed to read {file_path}: {e}\n")
        sys.exit(2)

    if not content.endswith("\n"):
        idx = content.rfind("\n")
        if idx == -1:
            complete_content = ""
        else:
            complete_content = content[: idx + 1]
    else:
        complete_content = content

    lines = complete_content.splitlines()

    job_found = False
    latest_metrics_line = None
    latest_metrics_ts = None
    lines_scanned = 0

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        lines_scanned += 1
        try:
            data = json.loads(line)
        except Exception:
            sys.stderr.write(f"ERROR: malformed JSON line: {line}\n")
            sys.exit(2)

        if not isinstance(data, dict):
            sys.stderr.write(f"ERROR: JSON line is not an object: {line}\n")
            sys.exit(2)

        event = data.get("event")
        if event == "transition":
            if data.get("job_id") == target_job:
                job_found = True

        elif event == "metrics":
            ts_str = data.get("ts")
            if not isinstance(ts_str, str):
                sys.stderr.write("ERROR: metrics line missing string 'ts'\n")
                sys.exit(2)
            try:
                dt = datetime.strptime(ts_str, "%Y-%m-%dT%H:%M:%SZ").replace(
                    tzinfo=timezone.utc
                )
                ts_epoch = int(dt.timestamp())
            except Exception:
                sys.stderr.write(f"ERROR: failed to parse metrics timestamp '{ts_str}'\n")
                sys.exit(2)

            bw = data.get("busy_workers")
            if not isinstance(bw, int) or isinstance(bw, bool):
                sys.stderr.write("ERROR: metrics line missing integer 'busy_workers'\n")
                sys.exit(2)

            inf = data.get("inflight")
            if not isinstance(inf, int) or isinstance(inf, bool):
                sys.stderr.write("ERROR: metrics line missing integer 'inflight'\n")
                sys.exit(2)

            if ts_epoch > after_sec and bw >= 1 and inf >= 1:
                latest_metrics_line = line
                latest_metrics_ts = ts_epoch

    res = {
        "metrics_line": latest_metrics_line,
        "metrics_ts_epoch": latest_metrics_ts,
        "job_found": job_found,
        "lines_scanned": lines_scanned,
    }
    print(json.dumps(res))

    if job_found:
        sys.exit(3)

    if latest_metrics_line is not None:
        sys.exit(0)

    sys.exit(1)


if __name__ == "__main__":
    main()
