#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Generate Markdown validation report from JSON artifacts (FIX_v1 section 9.2).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 9.2; docs/PLANS/ingress/PLAN_v4.md §5.5; docs/PLANS/sched-recon/PLAN_v1.md §9.1; docs/PLANS/agent-backoff/PLAN_v1.md §9.2; docs/PLANS/sched-scale/PLAN_v1.md §9.2
# Key Invariant: All outputs derived strictly from files; zero canned conclusions or hardcoded PASS.
# Boundary: Reads manifest.json, build rc files, unit test JSON logs, and integration results.

import argparse
import glob
import json
import os

EXPECTED_CEPH_COMMIT = "a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1"

INTEGRATION_REGISTRY = [
    "I-CAS-01",
    "I-CAS-02",
    "I-CAS-03",
    "I-CAS-04",
    "I-ING-01",
    "I-ING-02",
    "I-ING-04",
    "O-01",
    "I-ING-05",
    "I-ING-06",
    "I-ING-07",
    "I-ING-08",
    "I-ING-09",
    "I-MODE-01",
    "I-E2E-01",
    "I-E2E-02",
    "I-E2E-03",
    "I-E2E-04",
    "I-E2E-05",
    "I-WK-03",
    "I-WK-04",
    "I-WK-05",
    "I-WK-07",
    "I-WK-08",
    "I-SCH-01",
    "I-SCH-02",
    "I-SCH-03",
    "I-SCH-04",
    "I-REC-01",
    "I-MODE-02",
    "I-GC-01",
    "I-GC-02",
    "I-GC-03",
    "I-GC-04",
    "I-GC-05",
    "I-GC-06",
    "I-WO-01",
    "I-WO-02",
    "I-WO-03",
    "I-SR-01",
    "I-SR-02",
    "I-AB-01",
    "I-AB-02",
    "I-SS-01",
    "I-SS-02",
    "I-SS-03",
]

def read_file_safe(path):
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read()
    except Exception:
        return None

def tail_lines(text, n=20):
    if not text:
        return ""
    lines = text.strip().splitlines()
    return "\n".join(lines[-n:])

MODULE_PATH = {
    "agent": "github.com/strycks/rgw-tiering-agent",
    "agent-librados": "github.com/strycks/rgw-tiering-agent",
    "ingress": "github.com/strycks/rgw-tiering-ingress",
    "transition": "github.com/strycks/rgw-tiering-transition",
}

def load_unit_events_file(path):
    filename = os.path.basename(path)
    if not os.path.exists(path):
        return {
            "status": "missing",
            "filename": filename,
            "events": {},
            "non_json_count": 0,
        }
    try:
        events = {}
        non_json_count = 0
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except Exception:
                    non_json_count += 1
                    continue
                test_name = ev.get("Test")
                action = ev.get("Action")
                pkg = ev.get("Package", "")
                if not test_name or not action:
                    continue
                if "/" in test_name:
                    continue
                if action in ("pass", "fail", "skip"):
                    key = (pkg, test_name)
                    events.setdefault(key, []).append(action.upper())
        return {
            "status": "ok",
            "filename": filename,
            "events": events,
            "non_json_count": non_json_count,
        }
    except Exception:
        return {
            "status": "unreadable",
            "filename": filename,
            "events": {},
            "non_json_count": 0,
        }

def resolve_unit_status(file_info, module, package, test_name):
    if module not in MODULE_PATH:
        return "ERROR (unknown module)"
    if file_info["status"] == "missing":
        return f"NOT_RUN (missing {file_info['filename']})"
    if file_info["status"] == "unreadable":
        return f"ERROR (unreadable {file_info['filename']})"

    expected_pkg = f"{MODULE_PATH[module]}/{package}"
    actions = file_info["events"].get((expected_pkg, test_name), [])
    if len(actions) == 0:
        return "NOT_RUN (no test event)"
    if len(actions) > 1:
        return "ERROR"
    return actions[0]

def main():
    parser = argparse.ArgumentParser(description="Generate Markdown validation report from test artifacts.")
    parser.add_argument("--ws", required=True, help="Workspace directory")
    parser.add_argument("--run-id", required=True, help="Integration RUN_ID")
    parser.add_argument("--title", default="Validation Report — Tiering Agent FIX_v1", help="Report title")
    parser.add_argument("--spec", default=None, help="Spec path to print in report")
    args = parser.parse_args()

    ws = os.path.abspath(args.ws)
    run_id = args.run_id

    # 1. Environment & Manifest
    manifest_path = os.path.join(ws, "evidence/manifest.json")
    manifest = {}
    if os.path.exists(manifest_path):
        try:
            with open(manifest_path, encoding="utf-8") as f:
                manifest = json.load(f)
        except (json.JSONDecodeError, OSError):
            manifest = {}

    ceph_commit = manifest.get("ceph_commit")
    if not ceph_commit:
        ceph_status = "unknown"
        ceph_commit_str = "unknown"
    else:
        ceph_commit_str = str(ceph_commit)
        if ceph_commit_str == EXPECTED_CEPH_COMMIT:
            ceph_status = "MATCH"
        else:
            ceph_status = "MISMATCH"

    # 2. Build Targets
    build_targets = []
    build_rc_files = sorted(glob.glob(os.path.join(ws, "evidence/build/*.rc")))
    for rc_file in build_rc_files:
        name = os.path.basename(rc_file)[:-3]
        rc_str = read_file_safe(rc_file)
        rc_val = int(rc_str.strip()) if (rc_str and rc_str.strip().isdigit()) else -1
        build_targets.append((name, rc_val))

    # 3. Unit Tests
    # Find unit_registry.tsv
    real_script_dir = os.path.dirname(os.path.realpath(__file__))
    registry_candidates = [
        os.path.join(ws, "src/agent/tests/unit_registry.tsv"),
        os.path.join(ws, "tests/unit_registry.tsv"),
        os.path.abspath(os.path.join(real_script_dir, "../unit_registry.tsv")),
        os.path.abspath(os.path.join(os.path.dirname(__file__), "../unit_registry.tsv")),
    ]
    reg_file = None
    for cand in registry_candidates:
        if os.path.exists(cand):
            reg_file = cand
            break

    unit_entries = []
    if reg_file and os.path.exists(reg_file):
        with open(reg_file, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                parts = line.split("\t")
                if len(parts) >= 4:
                    unit_entries.append({
                        "id": parts[0],
                        "module": parts[1],
                        "package": parts[2],
                        "test_name": parts[3],
                        "desc": parts[4] if len(parts) > 4 else parts[3],
                    })

    # Unit event files
    unit_dir = os.path.join(ws, "evidence/unit")
    loaded_unit_files = {
        "agent.json": load_unit_events_file(os.path.join(unit_dir, "agent.json")),
        "agent-race.json": load_unit_events_file(os.path.join(unit_dir, "agent-race.json")),
        "agent-testhooks.json": load_unit_events_file(os.path.join(unit_dir, "agent-testhooks.json")),
        "agent-testhooks-race.json": load_unit_events_file(os.path.join(unit_dir, "agent-testhooks-race.json")),
        "agent-librados.json": load_unit_events_file(os.path.join(unit_dir, "agent-librados.json")),
        "agent-librados-race.json": load_unit_events_file(os.path.join(unit_dir, "agent-librados-race.json")),
        "ingress.json": load_unit_events_file(os.path.join(unit_dir, "ingress.json")),
        "ingress-race.json": load_unit_events_file(os.path.join(unit_dir, "ingress-race.json")),
        "sender-capture.json": load_unit_events_file(os.path.join(unit_dir, "sender-capture.json")),
        "sender-capture-race.json": load_unit_events_file(os.path.join(unit_dir, "sender-capture-race.json")),
        "transition-client.json": load_unit_events_file(os.path.join(unit_dir, "transition-client.json")),
        "transition-client-race.json": load_unit_events_file(os.path.join(unit_dir, "transition-client-race.json")),
    }

    def get_unit_filenames(u):
        uid = u["id"]
        mod = u.get("module")
        if uid.startswith("U-HOOK-"):
            return "agent-testhooks.json", "agent-testhooks-race.json"
        elif uid.startswith("U-LUA-"):
            return "sender-capture.json", "sender-capture-race.json"
        elif mod == "agent-librados":
            return "agent-librados.json", "agent-librados-race.json"
        elif mod == "ingress":
            return "ingress.json", "ingress-race.json"
        elif mod == "transition":
            return "transition-client.json", "transition-client-race.json"
        elif mod == "agent":
            return "agent.json", "agent-race.json"
        else:
            return "agent.json", "agent-race.json"

    unit_table = []
    unit_all_pass = True

    for u in unit_entries:
        uid = u["id"]
        pkg = u["package"]
        tname = u["test_name"]
        mod = u.get("module")

        fn_norm, fn_race = get_unit_filenames(u)
        st_norm = resolve_unit_status(loaded_unit_files.get(fn_norm, {"status": "missing", "filename": fn_norm, "events": {}}), mod, pkg, tname)
        st_race = resolve_unit_status(loaded_unit_files.get(fn_race, {"status": "missing", "filename": fn_race, "events": {}}), mod, pkg, tname)

        if st_norm != "PASS" or st_race != "PASS":
            unit_all_pass = False

        unit_table.append({
            "id": uid,
            "package": pkg,
            "test_name": tname,
            "status_norm": st_norm,
            "status_race": st_race,
            "desc": u["desc"]
        })

    if not unit_entries:
        unit_all_pass = False

    c_norm = {"PASS": 0, "FAIL": 0, "SKIP": 0, "NOT_RUN": 0, "ERROR": 0}
    c_race = {"PASS": 0, "FAIL": 0, "SKIP": 0, "NOT_RUN": 0, "ERROR": 0}

    def tally(counts, st):
        if st.startswith("NOT_RUN"):
            counts["NOT_RUN"] += 1
        elif st.startswith("ERROR"):
            counts["ERROR"] += 1
        elif st in counts:
            counts[st] += 1
        else:
            counts["ERROR"] += 1

    for u in unit_table:
        tally(c_norm, u["status_norm"])
        tally(c_race, u["status_race"])

    check_race_has_result = "yes" if (len(unit_entries) > 0 and all(not u["status_race"].startswith("NOT_RUN") for u in unit_table)) else "no"

    # Lua and Native C outputs
    lua_rc = read_file_safe(os.path.join(ws, "evidence/unit/lua.rc"))
    lua_out = read_file_safe(os.path.join(ws, "evidence/unit/lua.txt"))
    native_rc = read_file_safe(os.path.join(ws, "evidence/unit/native-c.rc"))
    native_out = read_file_safe(os.path.join(ws, "evidence/unit/native-c.txt"))

    # 4. Integration Tests
    int_table = []
    int_counts = {"PASS": 0, "FAIL": 0, "NOT_RUN": 0, "OBSERVED": 0, "ERROR": 0}
    int_all_pass = True

    results_dir = os.path.join(ws, "it", run_id, "results")

    for cid in INTEGRATION_REGISTRY:
        res_file = os.path.join(results_dir, f"{cid}.json")
        entry = {
            "id": cid,
            "status": "NOT_RUN (no result)",
            "reason": "",
            "assertions": [],
            "evidence": []
        }
        if os.path.exists(res_file):
            try:
                with open(res_file, encoding="utf-8") as f:
                    d = json.load(f)
                    entry["status"] = d.get("status", "ERROR")
                    entry["reason"] = d.get("reason") or d.get("error_reason") or ""
                    entry["assertions"] = d.get("assertions", [])
                    entry["evidence"] = d.get("evidence", [])
            except Exception as e:
                entry["status"] = "ERROR"
                entry["reason"] = f"corrupt json: {e}"

        st = entry["status"]
        if st == "PASS":
            int_counts["PASS"] += 1
        elif st == "FAIL":
            int_counts["FAIL"] += 1
            int_all_pass = False
        elif st == "OBSERVED":
            int_counts["OBSERVED"] += 1
        elif "NOT_RUN" in st:
            int_counts["NOT_RUN"] += 1
            int_all_pass = False
        else:
            int_counts["ERROR"] += 1
            int_all_pass = False

        int_table.append(entry)

    runner_exit_str = read_file_safe(os.path.join(ws, "it", run_id, "runner_exit.txt"))
    runner_exit_val = int(runner_exit_str.strip()) if (runner_exit_str and runner_exit_str.strip().isdigit()) else -1

    # 5. U1..U4 observations
    # U1 = I-CAS-03
    u1_entry = next((e for e in int_table if e["id"] == "I-CAS-03"), None)
    # U2 = I-ING-04
    u2_entry = next((e for e in int_table if e["id"] == "I-ING-04"), None)
    # U3 = setup step 12
    u3_rc = read_file_safe(os.path.join(ws, "evidence/setup/12-smoke-test.rc"))
    u3_out = read_file_safe(os.path.join(ws, "evidence/setup/12-smoke-test.out"))
    # U4 = O-01
    u4_entry = next((e for e in int_table if e["id"] == "O-01"), None)

    # 6. Selftest & Report Selftest
    selftest_rc = read_file_safe(os.path.join(ws, "evidence/selftest.rc"))
    selftest_out = read_file_safe(os.path.join(ws, "evidence/selftest.txt"))
    rep_selftest_rc = read_file_safe(os.path.join(ws, "evidence/report_selftest.rc"))
    rep_selftest_out = read_file_safe(os.path.join(ws, "evidence/report_selftest.txt"))

    # 7. Automated Checks
    check_unit_pass = "yes" if (unit_all_pass and len(unit_entries) > 0) else "no"
    check_int_pass = "yes" if (int_all_pass and int_counts["PASS"] + int_counts["OBSERVED"] == len(INTEGRATION_REGISTRY)) else "no"
    check_runner_exit = "yes" if runner_exit_val == 0 else "no"
    check_ceph_match = "yes" if ceph_status == "MATCH" else "no"

    # Print Markdown report to stdout
    print(f"# {args.title} (`{run_id}`)")
    print()
    print("## 1. Environment & Manifest")
    if args.spec:
        print(f"- **Spec:** `{args.spec}`")
    print(f"- **Host Git Head:** `{manifest.get('host_git_head', 'unknown')}` (dirty: `{manifest.get('host_git_dirty', 'unknown')}`)")
    print(f"- **Git Diff SHA-256:** `{manifest.get('host_git_diff_sha256', 'unknown')}`")
    print(f"- **Ceph Commit:** `{ceph_commit_str}` ({ceph_status})")
    print(f"- **OS Version:** `{manifest.get('os_version', 'unknown')}`")
    print(f"- **Go Version:** `{manifest.get('go_version', 'unknown')}`")
    print(f"- **CMake Version:** `{manifest.get('cmake_version', 'unknown')}`")
    print(f"- **Workspace:** `{ws}`")
    print()
    bin_checksums = manifest.get("binary_checksums", {})
    if bin_checksums:
        print("### Binary Checksums")
        print("| Binary | SHA-256 |")
        print("|---|---|")
        for bname, bsha in sorted(bin_checksums.items()):
            print(f"| `{bname}` | `{bsha}` |")
        print()

    print("## 2. Build Targets")
    print("| Target | Exit Code | Status |")
    print("|---|:---:|:---:|")
    for bname, brc in build_targets:
        b_status = "SUCCESS" if brc == 0 else f"FAIL ({brc})"
        print(f"| `{bname}` | {brc} | {b_status} |")
    if not build_targets:
        print("| (no build rc files) | - | NOT_RUN |")
    print()

    print("## 3. Unit Test Results")
    print(f"**Total Summary:** PASS: {c_norm['PASS']}, FAIL: {c_norm['FAIL']}, SKIP: {c_norm['SKIP']}, NOT_RUN: {c_norm['NOT_RUN']}, ERROR: {c_norm['ERROR']}")
    print()
    print("| Status | Normal | -race |")
    print("|---|:---:|:---:|")
    for s in ["pass", "fail", "skip", "not_run", "error"]:
        print(f"| {s} | {c_norm[s.upper()]} | {c_race[s.upper()]} |")
    print(f"| total | {len(unit_entries)} | {len(unit_entries)} |")
    print()
    print("| Unit Test ID | Package | Function | Normal | -race | Description |")
    print("|---|---|---|:---:|:---:|---|")
    for u in unit_table:
        print(f"| {u['id']} | `{u['package']}` | `{u['test_name']}` | {u['status_norm']} | {u['status_race']} | {u['desc']} |")
    if not unit_table:
        print("| (no unit test entries parsed) | - | - | NOT_RUN | NOT_RUN | - |")
    print()
    if lua_rc is not None:
        print(f"### Ingress Lua Unit Test (rc: {lua_rc.strip()})")
        print("```")
        print(tail_lines(lua_out, 20))
        print("```")
        print()
    if native_rc is not None:
        print(f"### Ingress Native C Test (rc: {native_rc.strip()})")
        print("```")
        print(tail_lines(native_out, 20))
        print("```")
        print()

    print("## 4. Integration Test Results")
    print(f"**Total Summary:** PASS: {int_counts['PASS']}, OBSERVED: {int_counts['OBSERVED']}, FAIL: {int_counts['FAIL']}, NOT_RUN: {int_counts['NOT_RUN']}, ERROR: {int_counts['ERROR']}")
    print(f"- **Runner Exit Code:** `{runner_exit_val}`")
    print()
    print("| Integration ID | Status | Assertions (Pass/Total) | Details / Reason | Evidence Files |")
    print("|---|:---:|:---:|---|---|")
    for it in int_table:
        assertions = it["assertions"]
        pass_count = sum(1 for a in assertions if a.get("ok") is True)
        total_asserts = len(assertions)
        assert_summary = f"{pass_count}/{total_asserts}" if total_asserts > 0 else "-"
        detail = it["reason"]
        if not detail and total_asserts > 0:
            failed_asserts = [a.get("name") for a in assertions if a.get("ok") is not True]
            if failed_asserts:
                detail = "failed: " + ", ".join(failed_asserts)
            else:
                detail = "all assertions ok"
        ev_str = "<br>".join([f"`{e}`" for e in it["evidence"][:4]])
        if len(it["evidence"]) > 4:
            ev_str += f"<br>(+{len(it['evidence']) - 4} more)"
        print(f"| {it['id']} | {it['status']} | {assert_summary} | {detail} | {ev_str or '-'} |")
    print()

    print("### Integration assertions")
    for it in int_table:
        print(f"#### {it['id']} — {it['status']}")
        if it["reason"]:
            print(f"- **Reason:** {it['reason']}")
        assertions = it["assertions"]
        if assertions:
            print("| name | expected | actual | ok |")
            print("|---|---|---|:---:|")
            for a in assertions:
                aname = str(a.get("name", "")).replace("|", "\\|").replace("\n", " ")
                exp = str(a.get("expected", "")).replace("|", "\\|").replace("\n", " ")
                act = str(a.get("actual", "")).replace("|", "\\|").replace("\n", " ")
                ok_val = "true" if a.get("ok") is True else "false"
                print(f"| {aname} | {exp} | {act} | {ok_val} |")
        else:
            print("(no assertions)")
        print()
        print("**Evidence:**")
        if it["evidence"]:
            for ev in it["evidence"]:
                print(f"- `{ev}`")
        else:
            print("(no evidence files)")
        print()

    print("## 5. Specific Verification Observations (U1..U4)")
    print("### U1 (I-CAS-03: OID creation under atomic CAS)")
    if u1_entry:
        print(f"- Status: `{u1_entry['status']}`")
        print(f"- Assertions: `{json.dumps(u1_entry['assertions'])}`")
    else:
        print("- Data missing")
    print()

    print("### U2 (I-ING-04: Versioned counter increment with FF separator)")
    if u2_entry:
        print(f"- Status: `{u2_entry['status']}`")
        print(f"- Assertions: `{json.dumps(u2_entry['assertions'])}`")
    else:
        print("- Data missing")
    print()

    print("### U3 (Step 12 Setup: Smoke OID presence in tiering-cnt)")
    print(f"- Exit code: `{u3_rc.strip() if u3_rc else 'missing'}`")
    print(f"- Output:\n```\n{u3_out.strip() if u3_out else 'missing'}\n```")
    print()

    print("### U4 (O-01: Versioned vs unversioned GET access behavior)")
    if u4_entry:
        print(f"- Status: `{u4_entry['status']}`")
        print(f"- Assertions: `{json.dumps(u4_entry['assertions'])}`")
    else:
        print("- Data missing")
    print()

    print("## 6. Self-Test Artifacts")
    print(f"### Harness Selftest (exit code: `{selftest_rc.strip() if selftest_rc else 'missing'}`)")
    print("```")
    print(tail_lines(selftest_out, 20))
    print("```")
    print()
    print(f"### Report Selftest (exit code: `{rep_selftest_rc.strip() if rep_selftest_rc else 'missing'}`)")
    print("```")
    print(tail_lines(rep_selftest_out, 20))
    print("```")
    print()

    print("## 7. Automated Consistency Checks")
    print(f"- All unit tests PASS (normal and race): **{check_unit_pass}**")
    print(f"- Every unit ID has a race result: **{check_race_has_result}**")
    print(f"- All integration tests PASS or OBSERVED: **{check_int_pass}**")
    print(f"- Runner exit code is 0: **{check_runner_exit}**")
    print(f"- Ceph commit MATCH: **{check_ceph_match}**")

if __name__ == "__main__":
    main()
