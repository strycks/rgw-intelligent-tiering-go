#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Record validation provenance, secret scanning/redaction, and report generation.
# Spec reference: docs/PLANS/gc/FIX_v2.md §6.4.
# Key Invariant: Verbatim transcription; no fabricated claims; exact P1-P8 provenance sections.
# Boundary: Executed during validation finalize phase and harness selftests.

import argparse
import datetime
import glob
import os
import re
import shlex
import sys

# Ensure report.py is importable
script_dir = os.path.dirname(os.path.abspath(__file__))
if script_dir not in sys.path:
    sys.path.insert(0, script_dir)
from report import INTEGRATION_REGISTRY

SECRET_PATTERNS = [
    r"(?:secret|access)[ _-]?key[\"']?\s*[:=]\s*[\"']?(?P<v>[A-Za-z0-9+/=]{16,})",
    r"\bkey\s*=\s*(?P<v>AQ[A-Za-z0-9+/=]{30,})",
    r"aws_secret_access_key\s*[:=]\s*(?P<v>[^\s<\"']+)",
]
COMPILED_SECRET_PATTERNS = [re.compile(p, re.IGNORECASE) for p in SECRET_PATTERNS]

def is_binary_file(filepath):
    with open(filepath, "rb") as f:
        chunk = f.read(8192)
        return b"\0" in chunk

def cmd_scan(paths):
    matches = 0
    read_error = False

    def walk_error_handler(err):
        nonlocal read_error
        sys.stderr.write(f"{err.filename}:read-error:{type(err).__name__}\n")
        read_error = True

    for root_path in paths:
        if not os.path.exists(root_path):
            sys.stderr.write(f"{root_path}:missing-root\n")
            read_error = True
            continue
        if os.path.isfile(root_path):
            file_list = [root_path]
        else:
            file_list = []
            for root, _, files in os.walk(root_path, onerror=walk_error_handler):
                for f in sorted(files):
                    file_list.append(os.path.join(root, f))

        for filepath in file_list:
            if not os.path.isfile(filepath) or os.path.islink(filepath):
                continue
            try:
                if is_binary_file(filepath):
                    continue
                with open(filepath, "r", encoding="utf-8", errors="replace") as f:
                    lines = f.readlines()
            except Exception as e:
                sys.stderr.write(f"{filepath}:read-error:{type(e).__name__}\n")
                read_error = True
                continue

            for line_no, line in enumerate(lines, 1):
                for idx, pattern in enumerate(COMPILED_SECRET_PATTERNS):
                    for _ in pattern.finditer(line):
                        matches += 1
                        print(f"{filepath}:{line_no}:{idx}")

    print(f"matches={matches}")
    if read_error:
        sys.exit(2)
    sys.exit(1 if matches > 0 else 0)

def cmd_redact(paths):
    total_redacted = 0
    rw_error = False

    def walk_error_handler(err):
        nonlocal rw_error
        sys.stderr.write(f"{err.filename}:read-error:{type(err).__name__}\n")
        rw_error = True

    def make_replacer():
        def repl(match):
            full = match.group(0)
            v_start = match.start("v") - match.start(0)
            v_end = match.end("v") - match.start(0)
            return full[:v_start] + "<redacted>" + full[v_end:]
        return repl

    repl_fn = make_replacer()

    for root_path in paths:
        if not os.path.exists(root_path):
            sys.stderr.write(f"{root_path}:missing-root\n")
            rw_error = True
            continue
        if os.path.isfile(root_path):
            file_list = [root_path]
        else:
            file_list = []
            for root, _, files in os.walk(root_path, onerror=walk_error_handler):
                for f in sorted(files):
                    file_list.append(os.path.join(root, f))

        for filepath in file_list:
            if not os.path.isfile(filepath) or os.path.islink(filepath):
                continue
            try:
                if is_binary_file(filepath):
                    continue
                with open(filepath, "r", encoding="utf-8", errors="replace") as f:
                    content = f.read()
            except Exception as e:
                sys.stderr.write(f"{filepath}:read-error:{type(e).__name__}\n")
                rw_error = True
                continue

            file_redactions = 0
            new_content = content
            for pattern in COMPILED_SECRET_PATTERNS:
                new_content, count = pattern.subn(repl_fn, new_content)
                file_redactions += count

            if file_redactions > 0:
                try:
                    with open(filepath, "w", encoding="utf-8") as f:
                        f.write(new_content)
                    print(f"{filepath}: {file_redactions}")
                    total_redacted += file_redactions
                except Exception as e:
                    sys.stderr.write(f"{filepath}:write-error:{type(e).__name__}\n")
                    rw_error = True

    print(f"redacted={total_redacted}")
    if rw_error:
        sys.exit(2)
    sys.exit(0)

def cmd_progress(ws, run_id):
    utc_now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    results_dir = os.path.join(ws, "it", run_id, "results")

    pass_cnt = 0
    obs_cnt = 0
    fail_cnt = 0
    err_cnt = 0
    notrun_cnt = 0
    total_results = 0

    if os.path.isdir(results_dir):
        import json
        for fname in sorted(os.listdir(results_dir)):
            if fname.endswith(".json"):
                fpath = os.path.join(results_dir, fname)
                try:
                    with open(fpath, "r", encoding="utf-8") as f:
                        data = json.load(f)
                    status = data.get("status", "")
                    if status == "PASS":
                        pass_cnt += 1
                    elif status == "OBSERVED":
                        obs_cnt += 1
                    elif status == "FAIL":
                        fail_cnt += 1
                    elif status == "ERROR":
                        err_cnt += 1
                    elif status == "NOT_RUN":
                        notrun_cnt += 1
                    else:
                        err_cnt += 1
                    total_results += 1
                except Exception:
                    err_cnt += 1
                    total_results += 1

    run_out_path = os.path.join(ws, "evidence/steps", f"integration-{run_id}", "run.out")
    running = "none"
    last_log = "not evidenced"

    if os.path.exists(run_out_path):
        try:
            with open(run_out_path, "r", encoding="utf-8", errors="replace") as f:
                lines = [l.rstrip("\r\n") for l in f if l.strip()]
            if lines:
                last_2 = lines[-2:]
                last_log = " | ".join(last_2)

            last_run_id = None
            last_run_completed = False
            for line in lines:
                if line.startswith("=== RUN "):
                    last_run_id = line[len("=== RUN "):].strip()
                    last_run_completed = False
                elif line.startswith("--- "):
                    parts = line.split()
                    if len(parts) >= 3 and parts[2] == last_run_id:
                        last_run_completed = True

            if last_run_id and not last_run_completed:
                running = last_run_id
        except Exception:
            pass

    out_line = (
        f"[{utc_now}] integration RUN_ID={run_id}: {total_results}/{len(INTEGRATION_REGISTRY)} "
        f"cases with a result (PASS {pass_cnt}, OBSERVED {obs_cnt}, FAIL {fail_cnt}, ERROR {err_cnt}, NOT_RUN {notrun_cnt}); "
        f"running: {running}; last log: {last_log}"
    )
    print(out_line)

def read_file_or_default(path, default="not evidenced"):
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                return f.read().strip()
        except Exception:
            return default
    return default

def cmd_render(ws, run_id):
    checks = {
        "Go binaries have required build tags": False,
        "Integration run is tests/integration/run.sh without arguments": False,
        "Final RUN_ID has one result per registry ID": False,
        "Final RUN_ID has no FAIL, ERROR or NOT_RUN": False,
        "Phases prepare, build, unit, selftest and integration completed with rc 0": False,
        "boot_id unchanged": False,
        "CEPH_SOURCE HEAD and status unchanged": False,
        "/work top-level listing unchanged": False,
        "No listed test process after shutdown": False,
        "Final secret scan clean and no forbidden files": False,
        "Every recorded step has cmd, cwd, rc, start and end": True,
    }
    all_recorded_steps_count = 0

    print(f"# Generated provenance ({run_id})\n")

    # P1. Environment snapshots
    print("## P1. Environment snapshots\n")
    env_files = sorted(glob.glob(os.path.join(ws, "evidence/steps/*/00-env.env")))
    if not env_files:
        print("not evidenced\n")
    else:
        for ef in env_files:
            step_dir_name = os.path.basename(os.path.dirname(ef))
            content = read_file_or_default(ef)
            print(f"### {step_dir_name}\n")
            print("```env")
            print(content)
            print("```\n")

    # P2. Steps
    print("## P2. Steps\n")

    REQUIRED_STEP_EXTS = [".cmd", ".cwd", ".rc", ".start", ".end"]

    def collect_steps_from_dir(dir_path):
        steps = {}
        if not os.path.exists(dir_path) or not os.path.isdir(dir_path):
            return steps
        step_names = set()
        for f in os.listdir(dir_path):
            for ext in REQUIRED_STEP_EXTS:
                if f.endswith(ext):
                    step_names.add(f[:-len(ext)])
                    break
        for name in step_names:
            cmd = read_file_or_default(os.path.join(dir_path, f"{name}.cmd"))
            cwd = read_file_or_default(os.path.join(dir_path, f"{name}.cwd"))
            rc = read_file_or_default(os.path.join(dir_path, f"{name}.rc"))
            start = read_file_or_default(os.path.join(dir_path, f"{name}.start"))
            end = read_file_or_default(os.path.join(dir_path, f"{name}.end"))
            steps[name] = {"cwd": cwd, "rc": rc, "start": start, "end": end, "cmd": cmd}
        return steps

    step_groups = []

    # 1. host
    step_groups.append(("host", collect_steps_from_dir(os.path.join(ws, "evidence/steps/host"))))
    # 2. prepare
    step_groups.append(("prepare", collect_steps_from_dir(os.path.join(ws, "evidence/steps/prepare"))))
    # 3. build (combine evidence/build and steps/build)
    build_steps = {}
    build_steps.update(collect_steps_from_dir(os.path.join(ws, "evidence/build")))
    build_steps.update(collect_steps_from_dir(os.path.join(ws, "evidence/steps/build")))
    step_groups.append(("build", build_steps))
    # 4. unit
    step_groups.append(("unit", collect_steps_from_dir(os.path.join(ws, "evidence/unit"))))
    # 5. selftest (in evidence/)
    selftest_steps = {}
    ev_dir = os.path.join(ws, "evidence")
    if os.path.exists(ev_dir) and os.path.isdir(ev_dir):
        st_names = set()
        for f in os.listdir(ev_dir):
            for ext in REQUIRED_STEP_EXTS:
                if f.endswith(ext):
                    st_names.add(f[:-len(ext)])
                    break
        for name in st_names:
            cmd = read_file_or_default(os.path.join(ev_dir, f"{name}.cmd"))
            cwd = read_file_or_default(os.path.join(ev_dir, f"{name}.cwd"))
            rc = read_file_or_default(os.path.join(ev_dir, f"{name}.rc"))
            start = read_file_or_default(os.path.join(ev_dir, f"{name}.start"))
            end = read_file_or_default(os.path.join(ev_dir, f"{name}.end"))
            selftest_steps[name] = {"cwd": cwd, "rc": rc, "start": start, "end": end, "cmd": cmd}
    step_groups.append(("selftest", selftest_steps))
    # 6. integration-<RUN_ID>
    integration_dirs = [d for d in sorted(glob.glob(os.path.join(ws, "evidence/steps/integration-*"))) if os.path.isdir(d)]
    for idir in integration_dirs:
        gname = os.path.basename(idir)
        step_groups.append((gname, collect_steps_from_dir(idir)))
    # 7. finalize
    step_groups.append(("finalize", collect_steps_from_dir(os.path.join(ws, "evidence/steps/finalize"))))
    # 8. finalize-scan
    step_groups.append(("finalize-scan", collect_steps_from_dir(os.path.join(ws, "evidence/steps/finalize-scan"))))

    for gname, steps in step_groups:
        print(f"### {gname}\n")
        if not steps:
            print("not evidenced\n")
            continue
        print("| Step | cwd | rc | start | end |")
        print("|---|---|---|---|---|")
        # Sort steps by start time, fallback to step name
        sorted_steps = sorted(steps.items(), key=lambda x: (x[1]["start"], x[0]))
        for sname, sdata in sorted_steps:
            all_recorded_steps_count += 1
            for k in ["cmd", "cwd", "rc", "start", "end"]:
                if sdata[k] == "not evidenced" or sdata[k] == "":
                    checks["Every recorded step has cmd, cwd, rc, start and end"] = False
            print(f"| {sname} | `{sdata['cwd']}` | {sdata['rc']} | {sdata['start']} | {sdata['end']} |")
        print("")
        for sname, sdata in sorted_steps:
            print(f"#### {sname}\n```sh\n{sdata['cmd']}\n```\n")

    if all_recorded_steps_count == 0:
        checks["Every recorded step has cmd, cwd, rc, start and end"] = False

    # P3. Go binary build tags
    print("## P3. Go binary build tags\n")
    binaries = [
        ("rgw-tiering-agent", {"librados"}, {"testhooks"}),
        ("rgw-tiering-agent-testhooks", {"librados", "testhooks"}, set()),
        ("rgw-tiering-ingress", {"librados"}, set()),
        ("it-omap", {"librados"}, set()),
    ]
    print("| Binary | Required Tags | Found build\\t-tags | OK |")
    print("|---|---|---|---|")
    p3_all_ok = True
    for bname, req_tags, forbidden_tags in binaries:
        bininfo_path = os.path.join(ws, "evidence/steps/build", f"bininfo-{bname}.out")
        content = read_file_or_default(bininfo_path, "")
        found_tags_line = "not evidenced"
        found_tags = set()
        if content:
            for line in content.splitlines():
                if "build\t-tags=" in line:
                    found_tags_line = line.strip()
                    tags_part = line.split("-tags=")[1].strip()
                    if tags_part:
                        found_tags = set(tags_part.split(","))
                    break

        ok = False
        if found_tags_line != "not evidenced":
            if req_tags.issubset(found_tags) and found_tags.issubset(req_tags):
                if not (forbidden_tags and found_tags.intersection(forbidden_tags)):
                    ok = True

        if not ok:
            p3_all_ok = False
        ok_str = "yes" if ok else "no"
        req_str = "{" + ", ".join(sorted(req_tags)) + "}"
        print(f"| `{bname}` | `{req_str}` | `{found_tags_line}` | {ok_str} |")
    print("")
    checks["Go binaries have required build tags"] = p3_all_ok

    # P4. Integration invocation (<R>)
    print(f"## P4. Integration invocation ({run_id})\n")
    int_step_dir = os.path.join(ws, "evidence/steps", f"integration-{run_id}")
    setup_cmd = read_file_or_default(os.path.join(int_step_dir, "setup.cmd"))
    setup_rc = read_file_or_default(os.path.join(int_step_dir, "setup.rc"))
    run_cmd = read_file_or_default(os.path.join(int_step_dir, "run.cmd"))
    run_rc = read_file_or_default(os.path.join(int_step_dir, "run.rc"))
    runner_exit = read_file_or_default(os.path.join(ws, "it", run_id, "runner_exit.txt"))

    print(f"- `setup`: rc={setup_rc}")
    print(f"```sh\n{setup_cmd}\n```")
    print(f"- `run`: rc={run_rc}")
    print(f"```sh\n{run_cmd}\n```")
    print(f"- `runner_exit.txt`:")
    print(f"```text\n{runner_exit}\n```\n")

    int_run_ok = False
    if run_cmd != "not evidenced":
        try:
            tokens = shlex.split(run_cmd)
            if tokens and tokens[-1].endswith("tests/integration/run.sh"):
                int_run_ok = True
        except Exception:
            pass

    run_out_file = os.path.join(int_step_dir, "run.out")
    if os.path.exists(run_out_file):
        try:
            with open(run_out_file, "r", encoding="utf-8", errors="replace") as f:
                first_line = f.readline().strip()
                if first_line != "runner_config require_daemons=1 case_timeout=1800":
                    int_run_ok = False
        except Exception:
            int_run_ok = False
    else:
        int_run_ok = False
    checks["Integration run is tests/integration/run.sh without arguments"] = int_run_ok

    # P5. Integration result counts
    print("## P5. Integration result counts\n")
    it_base = os.path.join(ws, "it")
    it_runs = []
    if os.path.exists(it_base):
        for d in sorted(os.listdir(it_base)):
            if os.path.isdir(os.path.join(it_base, d)):
                it_runs.append(d)

    print("| RUN_ID | results | registry | PASS | OBSERVED | FAIL | ERROR | NOT_RUN | runner_exit |")
    print("|---|---|---|---|---|---|---|---|---|")
    import json
    for rid in it_runs:
        rdir = os.path.join(it_base, rid, "results")
        rexit = read_file_or_default(os.path.join(it_base, rid, "runner_exit.txt"))
        pass_c = 0
        obs_c = 0
        fail_c = 0
        err_c = 0
        notrun_c = 0
        total_c = 0
        found_ids = set()

        if os.path.isdir(rdir):
            for jf in sorted(os.listdir(rdir)):
                if jf.endswith(".json"):
                    total_c += 1
                    cid = jf[:-5]
                    found_ids.add(cid)
                    try:
                        with open(os.path.join(rdir, jf), "r", encoding="utf-8") as f:
                            cdata = json.load(f)
                        st = cdata.get("status", "")
                        if st == "PASS":
                            pass_c += 1
                        elif st == "OBSERVED":
                            obs_c += 1
                        elif st == "FAIL":
                            fail_c += 1
                        elif st == "ERROR":
                            err_c += 1
                        elif st == "NOT_RUN":
                            notrun_c += 1
                        else:
                            err_c += 1
                    except Exception:
                        err_c += 1

        reg_len = len(INTEGRATION_REGISTRY)
        print(f"| {rid} | {total_c} | {reg_len} | {pass_c} | {obs_c} | {fail_c} | {err_c} | {notrun_c} | `{rexit}` |")

        if rid == run_id:
            if total_c == reg_len and set(INTEGRATION_REGISTRY).issubset(found_ids):
                checks["Final RUN_ID has one result per registry ID"] = True
            if total_c > 0 and fail_c == 0 and err_c == 0 and notrun_c == 0:
                checks["Final RUN_ID has no FAIL, ERROR or NOT_RUN"] = True
    print("")

    # P6. Progress log
    print("## P6. Progress log\n")
    prog_log_path = os.path.join(ws, "evidence/progress.log")
    if os.path.exists(prog_log_path):
        with open(prog_log_path, "r", encoding="utf-8", errors="replace") as f:
            plines = [l.rstrip("\r\n") for l in f if l.strip()]
        total_prog_lines = len(plines)
        print(f"Total progress log lines: {total_prog_lines}\n")

        # Extract per-RUN_ID stats
        # Pattern in line: RUN_ID=<id>
        r_pattern = re.compile(r"RUN_ID=([A-Za-z0-9_-]+)")
        # Pattern for timestamp in [...]
        ts_pattern = re.compile(r"^\[([^\]]+)\]")
        rid_map = {}
        for line in plines:
            rm = r_pattern.search(line)
            if rm:
                rid_val = rm.group(1)
                ts_m = ts_pattern.search(line)
                ts = ts_m.group(1) if ts_m else None
                if rid_val not in rid_map:
                    rid_map[rid_val] = []
                if ts:
                    rid_map[rid_val].append(ts)

        for rid_val, tss in rid_map.items():
            line_count = len(tss)
            first_ts = tss[0] if tss else "not evidenced"
            last_ts = tss[-1] if tss else "not evidenced"
            span_str = "not evidenced"
            if len(tss) >= 2:
                try:
                    t1 = datetime.datetime.fromisoformat(first_ts.replace("Z", "+00:00"))
                    t2 = datetime.datetime.fromisoformat(last_ts.replace("Z", "+00:00"))
                    span_sec = int((t2 - t1).total_seconds())
                    span_str = f"{span_sec}s"
                except Exception:
                    pass

            run_start = read_file_or_default(os.path.join(ws, f"evidence/steps/integration-{rid_val}/run.start"))
            run_end = read_file_or_default(os.path.join(ws, f"evidence/steps/integration-{rid_val}/run.end"))
            run_dur_str = "not evidenced"
            if run_start != "not evidenced" and run_end != "not evidenced":
                try:
                    rt1 = datetime.datetime.fromisoformat(run_start.replace("Z", "+00:00"))
                    rt2 = datetime.datetime.fromisoformat(run_end.replace("Z", "+00:00"))
                    dur_sec = int((rt2 - rt1).total_seconds())
                    run_dur_str = f"{dur_sec}s"
                except Exception:
                    pass

            print(f"### RUN_ID={rid_val}")
            print(f"- Lines: {line_count}")
            print(f"- First timestamp: `{first_ts}`")
            print(f"- Last timestamp: `{last_ts}`")
            print(f"- Span: `{span_str}` (span between first and last progress entry (not run duration))")
            print(f"- run.sh duration: `{run_dur_str}` (run step start/end: `{run_start}` / `{run_end}`)\n")
    else:
        print("not evidenced\n")

    # P7. Hygiene
    print("## P7. Hygiene\n")
    boot_before = read_file_or_default(os.path.join(ws, "evidence/steps/prepare/boot-id.out"))
    boot_after = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/boot-id-after.out"))
    boot_eq = "yes" if (boot_before != "not evidenced" and boot_before == boot_after) else "no"
    if boot_eq == "yes":
        checks["boot_id unchanged"] = True

    head_before = read_file_or_default(os.path.join(ws, "evidence/steps/prepare/ceph-source-head.out"))
    head_after = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/ceph-source-head-after.out"))
    head_eq = "yes" if (head_before != "not evidenced" and head_before == head_after) else "no"

    status_before = read_file_or_default(os.path.join(ws, "evidence/steps/prepare/ceph-source-status.out"))
    status_after = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/ceph-source-status-after.out"))
    status_eq = "yes" if (status_before != "not evidenced" and status_before == status_after) else "no"
    if head_eq == "yes" and status_eq == "yes":
        checks["CEPH_SOURCE HEAD and status unchanged"] = True

    home_before = read_file_or_default(os.path.join(ws, "evidence/steps/prepare/home-listing.out"))
    home_after = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/home-listing-after.out"))
    home_eq = "yes" if (home_before != "not evidenced" and home_before == home_after) else "no"
    if home_eq == "yes":
        checks["/work top-level listing unchanged"] = True

    reboot_log = os.path.exists(os.path.join(ws, "evidence/env/reboot.log"))
    reboot_str = "yes" if reboot_log else "no"

    leftover_procs_out = read_file_or_default(os.path.join(ws, "evidence/steps/prepare/leftover-procs.out"))
    leftover_procs_rc = read_file_or_default(os.path.join(ws, "evidence/steps/prepare/leftover-procs.rc"))

    stop_cluster_rc = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/stop-cluster.rc"))
    stop_procs_out = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/stop-procs.out"))
    stop_procs_rc = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/stop-procs.rc"))

    postcheck_out_file = os.path.join(ws, "evidence/steps/finalize/postcheck-procs.out")
    postcheck_procs_out = read_file_or_default(postcheck_out_file)
    postcheck_procs_rc = read_file_or_default(os.path.join(ws, "evidence/steps/finalize/postcheck-procs.rc"))

    test_procs_list = [
        "ceph-mon",
        "ceph-mgr",
        "ceph-osd",
        "ceph-mds",
        "radosgw",
        "rgw-tier-transitiond",
        "rgw-tiering-ingress",
        "rgw-tiering-agent",
        "rgw-tiering-agent-testhooks",
    ]
    postcheck_clean = False
    if postcheck_procs_rc == "0" and os.path.exists(postcheck_out_file):
        lines = [l.strip() for l in postcheck_procs_out.splitlines() if l.strip()]
        expected_lines = [f"{p}: none" for p in test_procs_list]
        if sorted(lines) == sorted(expected_lines) and len(lines) == len(test_procs_list):
            postcheck_clean = True
    checks["No listed test process after shutdown"] = postcheck_clean

    # Scan steps: scan-1, forbidden-files, redact, scan-2
    scan_dir = os.path.join(ws, "evidence/steps/finalize-scan")
    if not os.path.exists(scan_dir):
        scan_dir = os.path.join(ws, "scan")

    scan1_out = read_file_or_default(os.path.join(scan_dir, "scan-1.out"))
    scan1_rc = read_file_or_default(os.path.join(scan_dir, "scan-1.rc"))

    forbidden_out_file = os.path.join(scan_dir, "forbidden-files.out")
    forbidden_out = read_file_or_default(forbidden_out_file)
    forbidden_rc = read_file_or_default(os.path.join(scan_dir, "forbidden-files.rc"))

    redact_ran = os.path.exists(os.path.join(scan_dir, "redact.rc"))
    if redact_ran:
        redact_out = read_file_or_default(os.path.join(scan_dir, "redact.out"))
        redact_rc = read_file_or_default(os.path.join(scan_dir, "redact.rc"))
    else:
        redact_out = "not run"
        redact_rc = "not run"

    scan2_out_file = os.path.join(scan_dir, "scan-2.out")
    scan2_out = read_file_or_default(scan2_out_file)
    scan2_rc = read_file_or_default(os.path.join(scan_dir, "scan-2.rc"))

    def has_full_step_transcript(d, sname):
        for ext in REQUIRED_STEP_EXTS:
            p = os.path.join(d, f"{sname}{ext}")
            if not os.path.exists(p) or read_file_or_default(p, "") == "":
                return False
        return True

    scan_clean = False
    if (has_full_step_transcript(scan_dir, "forbidden-files") and
        has_full_step_transcript(scan_dir, "scan-2") and
        forbidden_rc == "0" and
        os.path.exists(forbidden_out_file) and
        os.path.getsize(forbidden_out_file) == 0 and
        scan2_rc == "0" and
        os.path.exists(scan2_out_file)):
        scan2_lines = [l.strip() for l in scan2_out.splitlines() if l.strip()]
        if scan2_lines and scan2_lines[-1] == "matches=0":
            scan_clean = True
    checks["Final secret scan clean and no forbidden files"] = scan_clean

    # Check phases completed with rc 0
    phase_files = [
        os.path.join(ws, "evidence/steps/prepare.done"),
        os.path.join(ws, "evidence/steps/build.done"),
        os.path.join(ws, "evidence/steps/unit.done"),
        os.path.join(ws, "evidence/steps/selftest.done"),
        os.path.join(ws, f"evidence/steps/integration-{run_id}.done"),
    ]
    phases_ok = True
    for pf in phase_files:
        if not os.path.exists(pf):
            phases_ok = False
            break
        try:
            with open(pf, "r", encoding="utf-8") as f:
                if f.read().strip() != "0":
                    phases_ok = False
                    break
        except Exception:
            phases_ok = False
            break
    checks["Phases prepare, build, unit, selftest and integration completed with rc 0"] = phases_ok

    print(f"- `boot-id`:")
    print(f"  - before: `{boot_before}`")
    print(f"  - after:  `{boot_after}`")
    print(f"  - equal: {boot_eq}")
    print(f"- `ceph-source-head`:")
    print(f"  - before: `{head_before}`")
    print(f"  - after:  `{head_after}`")
    print(f"  - equal: {head_eq}")
    print(f"- `ceph-source-status`:")
    print(f"  - before: `{status_before}`")
    print(f"  - after:  `{status_after}`")
    print(f"  - equal: {status_eq}")
    print(f"- `home-listing`:")
    print(f"  - before:\n```text\n{home_before}\n```")
    print(f"  - after:\n```text\n{home_after}\n```")
    print(f"  - equal: {home_eq}")
    print(f"- `reboot.log` exists: {reboot_str}")
    print(f"- `leftover-procs` rc: {leftover_procs_rc}")
    print(f"```text\n{leftover_procs_out}\n```")
    print(f"- `stop-cluster` rc: {stop_cluster_rc}")
    print(f"- `stop-procs` rc: {stop_procs_rc}")
    print(f"```text\n{stop_procs_out}\n```")
    print(f"- `postcheck-procs` rc: {postcheck_procs_rc}")
    print(f"```text\n{postcheck_procs_out}\n```")
    print(f"- `scan-1` rc: {scan1_rc}")
    print(f"```text\n{scan1_out}\n```")
    print(f"- `forbidden-files` rc: {forbidden_rc}")
    print(f"```text\n{forbidden_out}\n```")
    print(f"- `redact` rc: {redact_rc}")
    print(f"```text\n{redact_out}\n```")
    print(f"- `scan-2` rc: {scan2_rc}")
    print(f"```text\n{scan2_out}\n```")
    print("CEPH_BUILD is not compared: incremental rgw-tier-transitiond build and vstart dev/ and out/ are permitted by gc/FIX_v1 §3.1.\n")

    # P8. Checks
    print("## P8. Checks\n")
    check_order = [
        "Go binaries have required build tags",
        "Integration run is tests/integration/run.sh without arguments",
        "Final RUN_ID has one result per registry ID",
        "Final RUN_ID has no FAIL, ERROR or NOT_RUN",
        "Phases prepare, build, unit, selftest and integration completed with rc 0",
        "boot_id unchanged",
        "CEPH_SOURCE HEAD and status unchanged",
        "/work top-level listing unchanged",
        "No listed test process after shutdown",
        "Final secret scan clean and no forbidden files",
        "Every recorded step has cmd, cwd, rc, start and end",
    ]
    for cname in check_order:
        val = "**yes**" if checks[cname] else "**no**"
        print(f"- {cname}: {val}")

def main():
    parser = argparse.ArgumentParser(description="Provenance helper")
    subparsers = parser.add_subparsers(dest="command")

    scan_p = subparsers.add_parser("scan")
    scan_p.add_argument("paths", nargs="+", help="Paths to scan")

    redact_p = subparsers.add_parser("redact")
    redact_p.add_argument("paths", nargs="+", help="Paths to redact")

    prog_p = subparsers.add_parser("progress")
    prog_p.add_argument("--ws", required=True, help="Workspace directory")
    prog_p.add_argument("--run-id", required=True, help="RUN_ID")

    render_p = subparsers.add_parser("render")
    render_p.add_argument("--ws", required=True, help="Workspace directory")
    render_p.add_argument("--run-id", required=True, help="RUN_ID")

    args = parser.parse_args()
    if args.command == "scan":
        cmd_scan(args.paths)
    elif args.command == "redact":
        cmd_redact(args.paths)
    elif args.command == "progress":
        cmd_progress(args.ws, args.run_id)
    elif args.command == "render":
        cmd_render(args.ws, args.run_id)
    else:
        parser.print_help()
        sys.exit(2)

if __name__ == "__main__":
    main()
