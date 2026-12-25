#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Generate evidence/manifest.json per FIX_v1 §9.1 and FIX_v2 §6.2.
# Spec reference: docs/PLANS/agent/FIX_v1.md §9.1; docs/PLANS/gc/FIX_v2.md §6.2.
# Key Invariant: Exact sha256 of binaries and harness files; real Ceph commit read from CEPH_SOURCE.
# Boundary: Executed on test environment prior to report generation.

import glob
import hashlib
import json
import os
import subprocess
import sys

def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()

def main():
    ws = os.environ.get("WS", "")
    if not ws:
        sys.stderr.write("WS environment variable must be set\n")
        sys.exit(1)

    host_git_head = os.environ.get("HOST_GIT_HEAD")
    host_git_dirty_str = os.environ.get("HOST_GIT_DIRTY")
    host_git_diff_sha256 = os.environ.get("HOST_GIT_DIFF_SHA256")

    if not host_git_head or not host_git_dirty_str or not host_git_diff_sha256:
        sys.stderr.write("HOST_GIT_HEAD, HOST_GIT_DIRTY, and HOST_GIT_DIFF_SHA256 must be set\n")
        sys.exit(1)

    if host_git_dirty_str.lower() == "true":
        host_git_dirty = True
    elif host_git_dirty_str.lower() == "false":
        host_git_dirty = False
    else:
        sys.stderr.write(f"HOST_GIT_DIRTY must be 'true' or 'false', got {host_git_dirty_str!r}\n")
        sys.exit(1)

    ceph_src = os.environ.get("CEPH_SOURCE", "/work/rgw-tier-helper/source/ceph-v18.2.5")
    ceph_build = os.environ.get("CEPH_BUILD", "/work/rgw-tier-helper/ceph-build")

    try:
        ceph_commit = subprocess.check_output(["git", "-C", ceph_src, "rev-parse", "HEAD"], text=True).strip()
    except Exception as e:
        ceph_commit = "unknown"

    os_version = subprocess.check_output(["uname", "-srm"], text=True).strip()
    if os.path.exists("/etc/os-release"):
        with open("/etc/os-release") as f:
            for line in f:
                if line.startswith("PRETTY_NAME="):
                    name = line.split("=", 1)[1].strip().strip('"')
                    os_version = f"{name} {os_version}"
                    break

    try:
        go_ver = subprocess.check_output(["go", "version"], text=True).strip()
    except Exception:
        go_ver = "unknown"

    try:
        cmake_ver = subprocess.check_output(["cmake", "--version"], text=True).splitlines()[0].strip()
    except Exception:
        cmake_ver = "unknown"

    bins = {
        "rgw-tiering-agent": os.path.join(ws, "bin/rgw-tiering-agent"),
        "rgw-tiering-agent-testhooks": os.path.join(ws, "bin/rgw-tiering-agent-testhooks"),
        "rgw-tiering-ingress": os.path.join(ws, "bin/rgw-tiering-ingress"),
        "it-omap": os.path.join(ws, "bin/it-omap"),
        "rgw_tiering_sender.so": os.path.join(ws, "lua/rgw_tiering_sender.so"),
        "rgw-tier-transitiond": os.path.join(ceph_build, "bin/rgw-tier-transitiond"),
    }
    bin_checksums = {}
    for name, p in bins.items():
        if not os.path.exists(p) and name == "rgw_tiering_sender.so":
            alt = os.path.join(ws, "build/sender/rgw_tiering_sender.so")
            if os.path.exists(alt):
                p = alt
        if os.path.exists(p):
            bin_checksums[name] = sha256_file(p)
        else:
            bin_checksums[name] = "missing"

    harness_checksums = {}
    pattern = os.path.join(ws, "src/agent/tests/integration/**")
    agent_base = os.path.join(ws, "src/agent")
    for p in sorted(glob.glob(pattern, recursive=True)):
        if os.path.isfile(p):
            parts = p.split(os.sep)
            if "__pycache__" in parts or p.endswith(".pyc"):
                continue
            rel = os.path.relpath(p, agent_base)
            harness_checksums[rel] = sha256_file(p)

    manifest = {
        "host_git_head": host_git_head,
        "host_git_dirty": host_git_dirty,
        "host_git_diff_sha256": host_git_diff_sha256,
        "ceph_commit": ceph_commit,
        "os_version": os_version,
        "go_version": go_ver,
        "cmake_version": cmake_ver,
        "sender_so_build": sha256_file(os.path.join(ws, "build/sender/rgw_tiering_sender.so")) if os.path.exists(os.path.join(ws, "build/sender/rgw_tiering_sender.so")) else "missing",
        "sender_so_deployed": sha256_file(os.path.join(ws, "lua/rgw_tiering_sender.so")) if os.path.exists(os.path.join(ws, "lua/rgw_tiering_sender.so")) else "missing",
        "binary_checksums": bin_checksums,
        "harness_checksums": harness_checksums,
    }

    evidence_dir = os.path.join(ws, "evidence")
    os.makedirs(evidence_dir, exist_ok=True)
    manifest_path = os.path.join(evidence_dir, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    print(f"manifest.json written to {manifest_path}")

if __name__ == "__main__":
    main()
