#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# log_poll.py — Poll daemon stdout log for transition event records or metrics drop.
#
# Responsibility: Inspects daemon stdout for a specific job_id in transition events,
# detects invalid JSON, and evaluates log_records_dropped on shutdown.
# Inputs/Outputs: --file, --job, --deadline-s, --after-stop -> exit code (0/1/2/10) and stdout/stderr.
# Ownership: Integration test harness log polling helper.
# What it does NOT do: Does not alter daemon log files or send signals.

import argparse
import json
import os
import sys
import time


def parse_args():
    parser = argparse.ArgumentParser(description="Poll daemon stdout for job record")
    parser.add_argument("--file", required=False, help="Path to daemon stdout file")
    parser.add_argument("--job", required=False, default=None, help="Target job_id")
    parser.add_argument(
        "--deadline-s", type=float, default=5.0, help="Poll deadline in seconds"
    )
    parser.add_argument(
        "--after-stop",
        action="store_true",
        help="Daemon has exited; inspect final metrics for drops",
    )
    parser.add_argument(
        "--check-file",
        nargs="?",
        const=True,
        default=None,
        help="Check complete file validity and drops (file path or uses --file)",
    )
    return parser.parse_args()


def check_file(file_path, target_job):
    """Reads complete lines from file_path.

    Returns: (status, payload)
    status: 'invalid' | 'found' | 'not_found'
    """
    if not os.path.exists(file_path):
        return "not_found", None

    try:
        with open(file_path, "r", encoding="utf-8", errors="replace") as f:
            content = f.read()
    except Exception:
        return "not_found", None

    # Only consider completed lines ending with \n
    if not content.endswith("\n"):
        last_nl = content.rfind("\n")
        if last_nl == -1:
            return "not_found", None
        content = content[: last_nl + 1]

    lines = content.splitlines()
    matching_line = None
    last_metrics = None

    for idx, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        try:
            data = json.loads(line)
        except Exception:
            return "invalid", (idx, line)

        event = data.get("event")
        if event == "transition":
            if str(data.get("job_id", "")) == target_job:
                matching_line = line
        elif event == "metrics":
            last_metrics = data

    if matching_line is not None:
        return "found", matching_line
    return "not_found", last_metrics


def main():
    args = parse_args()
    if args.check_file is not None:
        target_path = args.check_file if isinstance(args.check_file, str) else args.file
        if not target_path or not os.path.exists(target_path):
            sys.exit(0)
        try:
            with open(target_path, "r", encoding="utf-8", errors="replace") as f:
                content = f.read()
        except Exception:
            sys.exit(0)

        if not content.endswith("\n"):
            last_nl = content.rfind("\n")
            if last_nl == -1:
                sys.exit(0)
            content = content[: last_nl + 1]

        lines = content.splitlines()
        last_metrics = None
        for idx, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                data = json.loads(line)
            except Exception:
                sys.stderr.write(f"Line {idx} invalid JSON: {line}\n")
                sys.exit(2)
            if data.get("event") == "metrics":
                last_metrics = data

        if last_metrics is not None:
            dropped = last_metrics.get("log_records_dropped", 0)
            try:
                dropped_cnt = int(dropped)
            except (ValueError, TypeError):
                dropped_cnt = 0
            if dropped_cnt > 0:
                sys.exit(10)
        sys.exit(0)

    if not args.file or args.job is None:
        sys.stderr.write("ERROR: --file and --job are required when --check-file is not specified\n")
        sys.exit(1)

    start_time = time.time()
    deadline = start_time + max(0.0, args.deadline_s)

    last_metrics = None
    while True:
        status, payload = check_file(args.file, args.job)
        if status == "invalid":
            line_no, line_content = payload
            sys.stderr.write(f"Line {line_no} invalid JSON: {line_content}\n")
            sys.exit(2)
        elif status == "found":
            print(payload)
            sys.exit(0)
        else:
            last_metrics = payload

        if time.time() >= deadline:
            break
        time.sleep(0.05)

    # Re-check once after deadline
    status, payload = check_file(args.file, args.job)
    if status == "invalid":
        line_no, line_content = payload
        sys.stderr.write(f"Line {line_no} invalid JSON: {line_content}\n")
        sys.exit(2)
    elif status == "found":
        print(payload)
        sys.exit(0)
    elif payload is not None:
        last_metrics = payload

    if args.after_stop and last_metrics is not None:
        dropped = last_metrics.get("log_records_dropped", 0)
        try:
            dropped_cnt = int(dropped)
        except (ValueError, TypeError):
            dropped_cnt = 0
        if dropped_cnt > 0:
            sys.exit(10)

    sys.exit(1)


if __name__ == "__main__":
    main()
