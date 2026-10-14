#!/usr/bin/env python3
"""transition-cancel PLAN_v1 §5: build vanilla and patched transitiond without touching the original build tree.

Usage (on build-host, after applying the patch to the Ceph source copy): build_cancel.py <log> [--link-only]

Reads compile/link commands from `ninja -t commands` of the original tree (read-only), rewrites source roots to the
separate copies under /scratch/tc/src and every output to /scratch/tc/manual, then runs them.
"""
import os
import shlex
import subprocess
import sys

ORIG_BUILD = "/work/rgw-tier-helper/ceph-build"
ORIG_CEPH_SRC = "/work/rgw-tier-helper/source/ceph-v18.2.5"
COPY_CEPH_SRC = "/scratch/tc/src/ceph-v18.2.5"
COPY_TRANSITION_SRC = "/scratch/tc/src/transition"
OUT = "/scratch/tc/manual"
LOG = sys.argv[1]
LINK_ONLY = len(sys.argv) > 2 and sys.argv[2] == "--link-only"
RADOS_OBJ_REL = "src/rgw/CMakeFiles/rgw_common.dir/driver/rados/rgw_rados.cc.o"
PATCHED_OBJ = f"{OUT}/patched/rgw_rados.cc.o"


def ninja_commands(target):
    out = subprocess.run(["ninja", "-C", ORIG_BUILD, "-t", "commands", target], check=True,
                         capture_output=True, text=True).stdout
    return out.splitlines()


def transition_src_root(lines):
    for line in lines:
        for tok in shlex.split(line):
            if tok.startswith("-I") and tok.endswith("/src/transition"):
                return tok[2:]
    raise SystemExit("transition source root not found in commands")


def rewrite(cmd, trans_root):
    cmd = cmd.replace(trans_root, COPY_TRANSITION_SRC)
    return cmd.replace(ORIG_CEPH_SRC, COPY_CEPH_SRC)


def run(cmd, label, log):
    log.write(f"### {label}\n{cmd}\n")
    log.flush()
    rc = subprocess.run(cmd, shell=True, cwd=OUT, stdout=log, stderr=subprocess.STDOUT).returncode
    log.write(f"### rc={rc}\n")
    log.flush()
    if rc != 0:
        raise SystemExit(f"{label} failed rc={rc}")


def main():
    os.makedirs(f"{OUT}/patched", exist_ok=True)
    # Link inputs such as lib/librgw_a.a are relative to the build dir: point them at the original tree read-only.
    for name in ("lib", "boost", "src"):
        link = f"{OUT}/{name}"
        if not os.path.lexists(link):
            os.symlink(f"{ORIG_BUILD}/{name}", link)
    with open(LOG, "w") as log:
        rados_cmd = [l for l in ninja_commands(RADOS_OBJ_REL) if f"-o {RADOS_OBJ_REL}" in l][-1]
        orig_rados = rados_cmd
        rados_cmd = rados_cmd.replace(ORIG_CEPH_SRC, COPY_CEPH_SRC)
        rados_cmd = rados_cmd.replace(f"{RADOS_OBJ_REL}.d", f"{PATCHED_OBJ}.d").replace(RADOS_OBJ_REL, PATCHED_OBJ)
        with open(f"{OUT}/compile_rgw_rados.orig.txt", "w") as f:
            f.write(orig_rados + "\n")
        with open(f"{OUT}/compile_rgw_rados.patched.txt", "w") as f:
            f.write(rados_cmd + "\n")
        if not LINK_ONLY:
            run(rados_cmd, "compile patched rgw_rados.cc", log)

        for target in ("rgw-tier-transitiond", "rgw-tier-transitiond-testhooks"):
            lines = ninja_commands(target)
            trans_root = transition_src_root(lines)
            obj_dir = f"rgw-tier-transitiond/CMakeFiles/{target}.dir/"
            compiles = [l for l in lines if f"-o {obj_dir}" in l and " -c " in l]
            link = lines[-1]
            if f"-o rgw-tier-transitiond/{target} " not in link:
                raise SystemExit(f"unexpected link line for {target}")
            for c in compiles if not LINK_ONLY else []:
                os.makedirs(f"{OUT}/{obj_dir}daemon", exist_ok=True)
                run(rewrite(c, trans_root), f"compile {target}", log)
            link = rewrite(link, trans_root)
            out_opt = f"-o rgw-tier-transitiond/{target} "
            # ninja link lines are ": && c++ ... && :"; put the map option next to -o, not at the end.
            vanilla = link.replace(out_opt, f"{out_opt}-Wl,-Map={OUT}/rgw-tier-transitiond/{target}.map ", 1)
            run(vanilla, f"link {target} (vanilla)", log)
            first_lib = " lib/librgw_a.a"
            if link.count(first_lib) != 1:
                raise SystemExit("cannot place patched object before lib/librgw_a.a")
            cancel = link.replace(first_lib, f" {PATCHED_OBJ}{first_lib}", 1)
            cancel = cancel.replace(out_opt, f"-o rgw-tier-transitiond/{target}-cancel "
                                    f"-Wl,-Map={OUT}/rgw-tier-transitiond/{target}-cancel.map ", 1)
            run(cancel, f"link {target}-cancel", log)


if __name__ == "__main__":
    main()
