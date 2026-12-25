#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# Purpose: Shared Python library and CLI tool for integration tests (FIX_v1 section 8.3).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.3, FIX_v2 section 8.2.
# Key Invariant: Exact key/OID calculations, strict decimal parsing, and checked arithmetic.
# Boundary: Used by lib.sh, test cases, and self-tests.

import contextlib
import json
import os
import re
import shlex
import subprocess
import sys

MAX_INT64 = 9223372036854775807
MAX_UINT64 = 18446744073709551615
MAX_SHARD_COUNT = 1 << 32
CONTROL_POOL = "tiering-control"

class ControlError(Exception):
    pass

def djb32(data: bytes) -> int:
    h = 5381
    for b in data:
        h = ((h * 33) + b) & 0xFFFFFFFF
    return h

def object_shard_id(hash_val: int, num_shards: int) -> int:
    if num_shards <= 0:
        raise ValueError("num_shards must be > 0")
    return (hash_val % num_shards) & 0xFFFFFFFF

def parse_canonical_int64(s: str) -> int:
    if not isinstance(s, str) or not re.fullmatch(r"0|[1-9][0-9]*", s):
        raise ValueError(f"non-canonical int64: {s!r}")
    val = int(s)
    if val > MAX_INT64:
        raise OverflowError(f"int64 overflow: {val}")
    return val

def parse_canonical_uint64(s: str, min_val: int = 0, max_val: int = MAX_UINT64) -> int:
    if not isinstance(s, str) or not re.fullmatch(r"0|[1-9][0-9]*", s):
        raise ValueError(f"non-canonical uint64: {s!r}")
    val = int(s)
    if val < min_val or val > max_val:
        raise ValueError(f"uint64 out of bounds [{min_val}, {max_val}]: {val}")
    return val

def parse_schedule_oid(oid: str) -> dict | None:
    parts = oid.split(".")
    n = len(parts)
    if n < 5:
        return None
    try:
        day = parse_canonical_int64(parts[0])
        tenant = parts[1]
        shard_ver = parse_canonical_uint64(parts[n - 2], 0, MAX_UINT64)
        shard = parse_canonical_uint64(parts[n - 1], 0, MAX_UINT64)
        bucket_parts = parts[2:n - 2]
        if any(p == "" for p in bucket_parts):
            return None
        bucket_instance = ".".join(bucket_parts)
        if not bucket_instance:
            return None
        return {
            "day": day,
            "tenant": tenant,
            "bucket_instance": bucket_instance,
            "shard_version": shard_ver,
            "shard": shard,
        }
    except Exception:
        return None

class ItOmapSchemaError(Exception):
    pass

HEX_RE = re.compile(r"(?:[0-9a-f]{2})*")

def validate_get_output(data):
    """Exact it-omap get schema: {object_exists: bool, key_present: bool, value_hex: str}."""
    if not isinstance(data, dict) or set(data.keys()) != {"object_exists", "key_present", "value_hex"}:
        raise ItOmapSchemaError(f"get output keys invalid: {data!r}")
    oe, kp, vh = data["object_exists"], data["key_present"], data["value_hex"]
    if not isinstance(oe, bool) or not isinstance(kp, bool) or not isinstance(vh, str):
        raise ItOmapSchemaError(f"get output types invalid: {data!r}")
    if not oe and (kp or vh != ""):
        raise ItOmapSchemaError(f"absent object with key or value: {data!r}")
    if oe and not kp and vh != "":
        raise ItOmapSchemaError(f"absent key with value: {data!r}")
    if kp and HEX_RE.fullmatch(vh) is None:
        raise ItOmapSchemaError(f"value_hex not lowercase even-length hex: {data!r}")
    return data

def validate_ls_output(data):
    """Exact it-omap ls schema: {oids: [str, ...]} without duplicates."""
    if not isinstance(data, dict) or set(data.keys()) != {"oids"}:
        raise ItOmapSchemaError(f"ls output keys invalid: {data!r}")
    oids = data["oids"]
    if not isinstance(oids, list) or not all(isinstance(o, str) for o in oids) or len(set(oids)) != len(oids):
        raise ItOmapSchemaError(f"ls oids invalid: {data!r}")
    return oids

RAW_SEQ = 0

def run_recorded(label, argv):
    """Run argv, record NN-<label>.{cmd,out,err,rc} into $ITLIB_RAW_DIR, return (rc, stdout, stderr)."""
    global RAW_SEQ
    raw_dir = os.environ.get("ITLIB_RAW_DIR")
    if not raw_dir or not os.path.isdir(raw_dir):
        sys.stderr.write("ITLIB_RAW_DIR must name an existing directory\n")
        sys.exit(2)

    RAW_SEQ += 1
    prefix = f"{RAW_SEQ:02d}-{label}"
    base_path = os.path.join(raw_dir, prefix)

    for ext in (".cmd", ".out", ".err", ".rc"):
        target = f"{base_path}{ext}"
        if os.path.exists(target):
            sys.stderr.write(f"file already exists: {target}\n")
            sys.exit(2)

    with open(f"{base_path}.cmd", "w") as f:
        f.write(shlex.join(argv) + "\n")

    res = subprocess.run(argv, capture_output=True, text=True)

    with open(f"{base_path}.out", "w") as f:
        f.write(res.stdout)
    with open(f"{base_path}.err", "w") as f:
        f.write(res.stderr)
    with open(f"{base_path}.rc", "w") as f:
        f.write(f"{res.returncode}\n")

    return res.returncode, res.stdout, res.stderr

def run_it_omap_cmd(args):
    ws = os.environ.get("WS", "")
    it_omap_bin = os.environ.get("IT_OMAP_BIN")
    if not it_omap_bin:
        it_omap_bin = os.path.join(ws, "bin/it-omap") if ws else "it-omap"

    cmd = [it_omap_bin] + args
    label = f"it-omap-{args[0]}"
    return run_recorded(label, cmd)

def it_omap_get(pool, ns, oid, key_hex, extra_flags=None):
    flags = extra_flags or []
    args = ["get", "--pool", pool, "--ns", ns, "--oid", oid, "--key-hex", key_hex] + flags
    rc, stdout, stderr = run_it_omap_cmd(args)
    if rc != 0:
        return None, f"it-omap get failed (rc={rc}): {stderr.strip()}"
    try:
        data = json.loads(stdout)
    except Exception as e:
        return None, f"failed to parse it-omap JSON output: {e}"
    try:
        validated = validate_get_output(data)
        return validated, None
    except ItOmapSchemaError as e:
        return None, f"schema error: {e}"

def it_omap_ls(pool, ns, extra_flags=None):
    flags = extra_flags or []
    args = ["ls", "--pool", pool, "--ns", ns] + flags
    rc, stdout, stderr = run_it_omap_cmd(args)
    if rc != 0:
        return None, f"it-omap ls failed (rc={rc}): {stderr.strip()}"
    try:
        data = json.loads(stdout)
    except Exception as e:
        return None, f"failed to parse it-omap ls output: {e}"
    try:
        oids = validate_ls_output(data)
        return oids, None
    except ItOmapSchemaError as e:
        return None, f"schema error: {e}"

def get_ceph_flags():
    flags = []
    ceph_conf = os.environ.get("CEPH_CONF")
    if ceph_conf:
        flags.extend(["--conf", ceph_conf])
    ceph_id = os.environ.get("CEPH_ID")
    if ceph_id:
        flags.extend(["--id", ceph_id])
    ceph_keyring = os.environ.get("CEPH_KEYRING")
    if ceph_keyring:
        flags.extend(["--keyring", ceph_keyring])
    return flags

def read_control(ns, bucket_instance, tenant=""):
    control_oid = f"{tenant}.{bucket_instance}" if tenant else f".{bucket_instance}"
    flags = get_ceph_flags()
    fields = [
        "bucket_name",
        "shard_version",
        "num_shards",
        "reshard_status",
        "target_num_shards",
        "deleted_day",
    ]
    raw_vals = {}
    obj_exists_states = []

    for f in fields:
        f_hex = f.encode("utf-8").hex()
        data, err = it_omap_get(CONTROL_POOL, ns, control_oid, f_hex, flags)
        if err:
            raise ControlError(f"backend error reading control field {f} on {control_oid}: {err}")
        assert data is not None
        exists = data["object_exists"]
        obj_exists_states.append(exists)
        if exists and data["key_present"]:
            try:
                val_bytes = bytes.fromhex(data["value_hex"])
                raw_vals[f] = val_bytes.decode("utf-8")
            except Exception as e:
                raise ControlError(f"corrupt value for control field {f} on {control_oid}: {e}") from e

    all_absent = all(not x for x in obj_exists_states)
    all_present = all(x for x in obj_exists_states)

    if all_absent:
        return ("absent", None)
    if not all_present:
        raise ControlError(f"inconsistent object_exists across fields on {control_oid}")

    for f in fields[:5]:
        if f not in raw_vals:
            raise ControlError(f"missing required control field {f} on {control_oid}")

    try:
        bucket_name = raw_vals["bucket_name"]
        shard_version = parse_canonical_uint64(raw_vals["shard_version"], 0, MAX_UINT64)
        num_shards = parse_canonical_uint64(raw_vals["num_shards"], 1, MAX_SHARD_COUNT)
        reshard_status = raw_vals["reshard_status"]
        target_num_shards = parse_canonical_uint64(raw_vals["target_num_shards"], 1, MAX_SHARD_COUNT)
    except Exception as e:
        raise ControlError(f"validating control object {control_oid}: {e}") from e

    deleted_day = -1
    if reshard_status in ("DELETED", "PURGED"):
        if "deleted_day" not in raw_vals:
            raise ControlError(f"missing deleted_day for status {reshard_status} on {control_oid}")
        try:
            deleted_day = parse_canonical_int64(raw_vals["deleted_day"])
            if deleted_day < 0 or deleted_day > MAX_INT64:
                raise ControlError(f"deleted_day out of range on {control_oid}: {deleted_day}")
        except Exception as e:
            raise ControlError(f"parsing deleted_day on {control_oid}: {e}") from e
    else:
        if "deleted_day" in raw_vals:
            raise ControlError(f"unexpected deleted_day present for status {reshard_status} on {control_oid}")

    return ("ok", {
        "tenant": tenant,
        "bucket_instance": bucket_instance,
        "bucket_name": bucket_name,
        "shard_version": shard_version,
        "num_shards": num_shards,
        "target_num_shards": target_num_shards,
        "reshard_status": reshard_status,
        "deleted_day": deleted_day,
    })

def get_control_or_exit(ns, bucket_instance, tenant="") -> dict:
    control_oid = f"{tenant}.{bucket_instance}" if tenant else f".{bucket_instance}"
    try:
        status, ctrl = read_control(ns, bucket_instance, tenant)
    except ControlError as e:
        sys.stderr.write(f"ControlError: {e}\n")
        sys.exit(1)
    if status == "absent" or ctrl is None:
        sys.stderr.write(f"control object {control_oid} absent\n")
        sys.exit(1)
    return ctrl

def cmd_identity(ns, bucket_instance, key_hex, tenant=""):
    ctrl = get_control_or_exit(ns, bucket_instance, tenant)

    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex {key_hex}: {e}\n")
        sys.exit(1)

    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])

    res = {
        "tenant": tenant,
        "bucket_instance": bucket_instance,
        "shard_version": ctrl["shard_version"],
        "num_shards": ctrl["num_shards"],
        "shard": shard,
    }
    print(json.dumps(res))
    return 0

def cmd_cnt_total(ns, bucket_instance, key_hex, tenant="", allow_absent_control=False):
    control_oid = f"{tenant}.{bucket_instance}" if tenant else f".{bucket_instance}"
    try:
        status, ctrl = read_control(ns, bucket_instance, tenant)
    except ControlError as e:
        sys.stderr.write(f"ControlError: {e}\n")
        sys.exit(1)

    if status == "absent":
        if allow_absent_control:
            res = {
                "total": 0,
                "per_ingress": {},
                "present_any": False,
                "control": "absent",
                "oids": [],
            }
            print(json.dumps(res))
            return 0
        sys.stderr.write(f"control object {control_oid} absent\n")
        sys.exit(1)

    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex {key_hex}: {e}\n")
        sys.exit(1)

    assert ctrl is not None
    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    ws = os.environ.get("WS", "")
    ingress_ids_file = os.path.join(ws, "ingress-ids")
    if not os.path.exists(ingress_ids_file):
        sys.stderr.write(f"Error: ingress-ids file not found: {ingress_ids_file}\n")
        sys.exit(1)

    ingress_ids = []
    with open(ingress_ids_file) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            try:
                iid = parse_canonical_uint64(line, 0, MAX_UINT64)
                ingress_ids.append(iid)
            except Exception as e:
                sys.stderr.write(f"Invalid ingress ID in {ingress_ids_file}: {e}\n")
                sys.exit(1)

    flags = get_ceph_flags()
    total = 0
    per_ingress = {}
    present_any = False
    counter_oids = []

    for iid in ingress_ids:
        oid = f"{tenant}.{bucket_instance}.{shard_version}.{iid}.{shard}"
        counter_oids.append(oid)
        data, err = it_omap_get("tiering-cnt", ns, oid, key_hex, flags)
        if err:
            sys.stderr.write(f"Error reading counter {oid}: {err}\n")
            sys.exit(1)
        assert data is not None

        val = 0
        if data["object_exists"] and data["key_present"]:
            raw_str = bytes.fromhex(data["value_hex"]).decode("utf-8", errors="replace")
            try:
                val = parse_canonical_int64(raw_str)
                present_any = True
            except Exception as e:
                sys.stderr.write(f"Error parsing counter value {raw_str!r} for {oid}: {e}\n")
                sys.exit(1)

        if total + val > MAX_INT64:
            sys.stderr.write(f"Overflow adding counter for {oid}: total={total} val={val}\n")
            sys.exit(1)

        total += val
        per_ingress[str(iid)] = val

    res = {
        "total": total,
        "per_ingress": per_ingress,
        "present_any": present_any,
        "control": "present",
        "oids": counter_oids,
    }
    print(json.dumps(res))
    return 0

def cmd_schedule_get(ns, day_str, bucket_instance, key_hex, tenant=""):
    try:
        day = parse_canonical_int64(day_str)
        if day < 0 or day > MAX_INT64:
            raise ValueError("day out of bounds")
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid day or key_hex: {e}\n")
        sys.exit(1)

    ctrl = get_control_or_exit(ns, bucket_instance, tenant)

    shard = object_shard_id(djb32(k_bytes), ctrl["num_shards"])
    shard_version = ctrl["shard_version"]
    oid = f"{day}.{tenant}.{bucket_instance}.{shard_version}.{shard}"
    flags = get_ceph_flags()
    data, err = it_omap_get("tiering-schedule", ns, oid, key_hex, flags)
    if err:
        sys.stderr.write(f"Error getting schedule key {oid}: {err}\n")
        sys.exit(1)
    assert data is not None

    out = {
        "oid": oid,
        "object_exists": data["object_exists"],
        "key_present": data["key_present"],
    }
    print(json.dumps(out))
    return 0

cmd_schedule_has = cmd_schedule_get

def cmd_schedule_days(ns, bucket_instance, key_hex, tenant=""):
    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex: {e}\n")
        sys.exit(1)

    ctrl = get_control_or_exit(ns, bucket_instance, tenant)

    shard = object_shard_id(djb32(k_bytes), ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    flags = get_ceph_flags()
    oids, err = it_omap_ls("tiering-schedule", ns, flags)
    if err:
        sys.stderr.write(f"Error listing schedule pool: {err}\n")
        sys.exit(1)
    assert oids is not None

    days = []
    for oid in oids:
        info = parse_schedule_oid(oid)
        if not info:
            continue
        if (info["tenant"] == tenant and
            info["bucket_instance"] == bucket_instance and
            info["shard_version"] == shard_version and
            info["shard"] == shard):
            data, err = it_omap_get("tiering-schedule", ns, oid, key_hex, flags)
            if err:
                sys.stderr.write(f"Error getting schedule key {oid}: {err}\n")
                sys.exit(1)
            assert data is not None
            if data["object_exists"] and data["key_present"]:
                days.append(info["day"])

    days.sort()
    print(json.dumps(days))
    return 0

cmd_schedule_days_strict = cmd_schedule_days

def cmd_bucket_oids(pool, ns, bucket_instance, tenant=""):
    flags = get_ceph_flags()
    oids, err = it_omap_ls(pool, ns, flags)
    if err:
        sys.stderr.write(f"Error listing pool {pool}: {err}\n")
        sys.exit(1)
    assert oids is not None

    matched = []
    prefix = f"{tenant}.{bucket_instance}."
    exact = f"{tenant}.{bucket_instance}"

    if pool == "tiering-control":
        for oid in oids:
            if oid == exact:
                matched.append(oid)
    elif pool == "tiering-state":
        for oid in oids:
            if oid.startswith(prefix):
                rem = oid[len(prefix):]
                tokens = rem.split(".")
                if len(tokens) == 2:
                    try:
                        parse_canonical_uint64(tokens[0], 0, MAX_UINT64)
                        parse_canonical_uint64(tokens[1], 0, MAX_UINT64)
                        matched.append(oid)
                    except ValueError:
                        pass
    elif pool == "tiering-cnt":
        for oid in oids:
            if oid.startswith(prefix):
                rem = oid[len(prefix):]
                tokens = rem.split(".")
                if len(tokens) == 3:
                    try:
                        parse_canonical_uint64(tokens[0], 0, MAX_UINT64)
                        parse_canonical_uint64(tokens[1], 0, MAX_UINT64)
                        parse_canonical_uint64(tokens[2], 0, MAX_UINT64)
                        matched.append(oid)
                    except ValueError:
                        pass
    elif pool == "tiering-schedule":
        for oid in oids:
            info = parse_schedule_oid(oid)
            if info and info["tenant"] == tenant and info["bucket_instance"] == bucket_instance:
                matched.append(oid)
    else:
        sys.stderr.write(f"Unknown or unsupported pool for bucket_oids: {pool}\n")
        sys.exit(1)

    matched.sort()
    print(json.dumps(matched))
    return 0

def cmd_state_raw(ns, bucket_instance, key_hex, tenant=""):
    ctrl = get_control_or_exit(ns, bucket_instance, tenant)

    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex {key_hex}: {e}\n")
        sys.exit(1)

    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    oid = f"{tenant}.{bucket_instance}.{shard_version}.{shard}"
    flags = get_ceph_flags()
    data, err = it_omap_get("tiering-state", ns, oid, key_hex, flags)
    if err:
        sys.stderr.write(f"Error reading state {oid}: {err}\n")
        sys.exit(1)
    assert data is not None

    res = {
        "object_exists": data["object_exists"],
        "key_present": data["key_present"],
        "value_hex": data["value_hex"],
    }
    print(json.dumps(res))
    return 0

def cmd_cnt_raw(ns, bucket_instance, key_hex, ingress_id_str, tenant=""):
    try:
        ingress_id = parse_canonical_uint64(ingress_id_str, 0, MAX_UINT64)
    except Exception as e:
        sys.stderr.write(f"Invalid ingress_id {ingress_id_str}: {e}\n")
        sys.exit(1)

    ctrl = get_control_or_exit(ns, bucket_instance, tenant)

    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex {key_hex}: {e}\n")
        sys.exit(1)

    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    oid = f"{tenant}.{bucket_instance}.{shard_version}.{ingress_id}.{shard}"
    flags = get_ceph_flags()
    data, err = it_omap_get("tiering-cnt", ns, oid, key_hex, flags)
    if err:
        sys.stderr.write(f"Error reading counter {oid}: {err}\n")
        sys.exit(1)
    assert data is not None

    res = {
        "object_exists": data["object_exists"],
        "key_present": data["key_present"],
        "value_hex": data["value_hex"],
    }
    print(json.dumps(res))
    return 0

def cmd_control_fields(ns, bucket_instance, tenant=""):
    control_oid = f"{tenant}.{bucket_instance}" if tenant else f".{bucket_instance}"
    flags = get_ceph_flags()
    possible_fields = [
        "bucket_name",
        "shard_version",
        "num_shards",
        "reshard_status",
        "target_num_shards",
        "deleted_day",
    ]
    res = {}
    obj_exists = False

    for field in possible_fields:
        field_hex = field.encode("utf-8").hex()
        data, err = it_omap_get(CONTROL_POOL, ns, control_oid, field_hex, flags)
        if err:
            sys.stderr.write(f"Error reading control field {field} on {control_oid}: {err}\n")
            sys.exit(1)
        assert data is not None
        if data["object_exists"]:
            obj_exists = True
            if data["key_present"]:
                try:
                    raw_bytes = bytes.fromhex(data["value_hex"])
                    val_str = raw_bytes.decode("utf-8")
                except Exception as e:
                    sys.stderr.write(f"Error decoding control field {field} on {control_oid}: {e}\n")
                    sys.exit(1)

                if field in ("shard_version", "num_shards", "target_num_shards"):
                    try:
                        res[field] = parse_canonical_uint64(val_str, 0 if field == "shard_version" else 1, MAX_UINT64 if field == "shard_version" else MAX_SHARD_COUNT)
                    except Exception as e:
                        sys.stderr.write(f"Invalid {field} value {val_str!r} on {control_oid}: {e}\n")
                        sys.exit(1)
                elif field == "deleted_day":
                    try:
                        res[field] = parse_canonical_int64(val_str)
                    except Exception as e:
                        sys.stderr.write(f"Invalid deleted_day value {val_str!r} on {control_oid}: {e}\n")
                        sys.exit(1)
                else:
                    res[field] = val_str

    if not obj_exists:
        print(json.dumps({}))
        return 0

    print(json.dumps(res))
    return 0

def cmd_bucket_id(bucket: str):
    rgw_admin = os.environ.get("RGW_ADMIN")
    if not rgw_admin:
        ceph_build = os.environ.get("CEPH_BUILD", "")
        if ceph_build:
            rgw_admin = os.path.join(ceph_build, "bin", "radosgw-admin")
        else:
            rgw_admin = "radosgw-admin"

    ceph_conf = os.environ.get("CEPH_CONF")
    cmd = [rgw_admin, "bucket", "stats", "--bucket", bucket]
    if ceph_conf:
        cmd.extend(["-c", ceph_conf])

    rc, stdout, stderr = run_recorded("radosgw-admin-bucket-stats", cmd)
    if rc != 0:
        sys.stderr.write(stderr)
        sys.exit(1)

    try:
        data = json.loads(stdout.strip())
    except Exception as e:
        sys.stderr.write(f"failed to parse radosgw-admin output as JSON: {e}\n")
        sys.exit(1)

    bid = data.get("id")
    if not isinstance(bid, str) or not bid:
        sys.stderr.write("bucket id missing or empty in stats output\n")
        sys.exit(1)

    print(bid)
    return 0

def cmd_agent_json(template_path, output_path, *overrides):
    with open(template_path) as f:
        cfg = json.load(f)

    for item in overrides:
        if "=" not in item:
            sys.stderr.write(f"override argument missing '=': {item!r}\n")
            sys.exit(1)
        k, v = item.split("=", 1)
        try:
            val = json.loads(v)
        except Exception:
            val = v

        keys = k.split(".")
        curr = cfg
        for part in keys[:-1]:
            curr = curr.setdefault(part, {})
        curr[keys[-1]] = val

    with open(output_path, "w") as f:
        json.dump(cfg, f, indent=2)
    return 0

def get_rgw_endpoint():
    ep = os.environ.get("RGW_ENDPOINT")
    if not ep:
        sys.stderr.write("RGW_ENDPOINT must be set\n")
        sys.exit(2)
    return ep

def run_aws_s3api(subcmd, args):
    ep = get_rgw_endpoint()
    cmd = ["aws", "--endpoint-url", ep, "--output", "json", "s3api", subcmd] + args
    label = f"aws-{subcmd.replace('_', '-')}"
    return run_recorded(label, cmd)

def cmd_rados_rmomapkey_absent_ok(rados_bin: str, conf: str, pool: str, ns: str, oid: str, key: str) -> int:
    """Remove an omap key with absent-ok semantics for cleanup.

    GC may have deleted the key or object prior to cleanup; only confirmed absence is treated as success.
    """
    rc_rm, out_rm, err_rm = run_recorded("rados-rmomapkey", [rados_bin, "-c", conf, "-p", pool, "-N", ns, "rmomapkey", oid, key])
    if rc_rm == 0:
        print("removed")
        return 0

    rc_stat, out_stat, err_stat = run_recorded("rados-stat", [rados_bin, "-c", conf, "-p", pool, "-N", ns, "stat", oid])
    if rc_stat != 0 and "(2) No such file or directory" in err_stat:
        print("absent object")
        return 0

    if rc_stat == 0:
        rc_list, out_list, err_list = run_recorded("rados-listomapkeys", [rados_bin, "-c", conf, "-p", pool, "-N", ns, "listomapkeys", oid])
        if rc_list == 0:
            lines = [line.strip() for line in out_list.splitlines()]
            if key not in lines:
                print("absent key")
                return 0
        else:
            err_stat += err_list

    accumulated_stderr = err_rm + err_stat
    if accumulated_stderr:
        sys.stderr.write(accumulated_stderr)
    return rc_rm if rc_rm != 0 else 1

def s3_purge_key(bucket: str, key: str):
    rc, stdout, stderr = run_aws_s3api("list-buckets", [])
    if rc == 0:
        b_data = json.loads(stdout) if stdout.strip() else {}
        buckets = [b["Name"] for b in b_data.get("Buckets", []) if "Name" in b]
        if bucket not in buckets:
            print(json.dumps({"bucket": bucket, "key": key, "present": False}))
            return 0

    rc, stdout, stderr = run_aws_s3api("get-bucket-versioning", ["--bucket", bucket])
    if rc != 0:
        sys.stderr.write(f"get-bucket-versioning failed: {stderr}\n")
        sys.exit(1)

    versioned = False
    if stdout.strip():
        try:
            v_data = json.loads(stdout)
            if v_data.get("Status") in ("Enabled", "Suspended"):
                versioned = True
        except Exception as e:
            sys.stderr.write(f"failed to parse get-bucket-versioning output: {e}\n")
            sys.exit(1)

    deleted_count = 0
    if versioned:
        rc, stdout, stderr = run_aws_s3api("list-object-versions", ["--bucket", bucket, "--prefix", key])
        if rc != 0:
            sys.stderr.write(f"list-object-versions failed: {stderr}\n")
            sys.exit(1)
        v_data = json.loads(stdout) if stdout.strip() else {}
        for v in (v_data.get("Versions") or []):
            if v.get("Key") == key:
                vid = v.get("VersionId")
                del_args = ["--bucket", bucket, "--key", key]
                if vid is not None:
                    del_args.extend(["--version-id", vid])
                rc_d, _, err_d = run_aws_s3api("delete-object", del_args)
                if rc_d != 0:
                    sys.stderr.write(f"delete-object failed: {err_d}\n")
                    sys.exit(1)
                deleted_count += 1
        for m in (v_data.get("DeleteMarkers") or []):
            if m.get("Key") == key:
                vid = m.get("VersionId")
                del_args = ["--bucket", bucket, "--key", key]
                if vid is not None:
                    del_args.extend(["--version-id", vid])
                rc_d, _, err_d = run_aws_s3api("delete-object", del_args)
                if rc_d != 0:
                    sys.stderr.write(f"delete-object marker failed: {err_d}\n")
                    sys.exit(1)
                deleted_count += 1
    else:
        rc_d, _, err_d = run_aws_s3api("delete-object", ["--bucket", bucket, "--key", key])
        if rc_d != 0:
            sys.stderr.write(f"delete-object failed: {err_d}\n")
            sys.exit(1)
        deleted_count += 1

    rc, stdout, stderr = run_aws_s3api("list-multipart-uploads", ["--bucket", bucket, "--prefix", key])
    if rc != 0:
        sys.stderr.write(f"list-multipart-uploads failed: {stderr}\n")
        sys.exit(1)
    mp_data = json.loads(stdout) if stdout.strip() else {}
    aborted_count = 0
    for u in (mp_data.get("Uploads") or []):
        if u.get("Key") == key:
            uid = u.get("UploadId")
            rc_a, _, err_a = run_aws_s3api("abort-multipart-upload", ["--bucket", bucket, "--key", key, "--upload-id", uid])
            if rc_a != 0:
                sys.stderr.write(f"abort-multipart-upload failed: {err_a}\n")
                sys.exit(1)
            aborted_count += 1

    # Verify key is gone
    if versioned:
        rc, stdout, stderr = run_aws_s3api("list-object-versions", ["--bucket", bucket, "--prefix", key])
        if rc != 0:
            sys.exit(1)
        v_data = json.loads(stdout) if stdout.strip() else {}
        for v in (v_data.get("Versions") or []):
            if v.get("Key") == key:
                sys.stderr.write(f"key still present in versions: {key}\n")
                sys.exit(1)
        for m in (v_data.get("DeleteMarkers") or []):
            if m.get("Key") == key:
                sys.stderr.write(f"key still present in delete markers: {key}\n")
                sys.exit(1)
    else:
        rc, stdout, stderr = run_aws_s3api("list-objects-v2", ["--bucket", bucket, "--prefix", key])
        if rc != 0:
            sys.exit(1)
        o_data = json.loads(stdout) if stdout.strip() else {}
        for o in (o_data.get("Contents") or []):
            if o.get("Key") == key:
                sys.stderr.write(f"key still present in contents: {key}\n")
                sys.exit(1)

    rc, stdout, stderr = run_aws_s3api("list-multipart-uploads", ["--bucket", bucket, "--prefix", key])
    if rc != 0:
        sys.exit(1)
    mp_data = json.loads(stdout) if stdout.strip() else {}
    for u in (mp_data.get("Uploads") or []):
        if u.get("Key") == key:
            sys.stderr.write(f"upload still present for key: {key}\n")
            sys.exit(1)

    out = {
        "bucket": bucket,
        "key": key,
        "versioned": versioned,
        "deleted": deleted_count,
        "aborted": aborted_count,
    }
    print(json.dumps(out))
    return 0

def s3_purge_bucket(bucket: str):
    rc, stdout, stderr = run_aws_s3api("list-buckets", [])
    if rc != 0:
        sys.stderr.write(f"list-buckets failed: {stderr}\n")
        sys.exit(1)
    b_data = json.loads(stdout) if stdout.strip() else {}
    buckets = [b["Name"] for b in b_data.get("Buckets", []) if "Name" in b]
    if bucket not in buckets:
        print(json.dumps({"bucket": bucket, "present": False}))
        return 0

    rc, stdout, stderr = run_aws_s3api("get-bucket-versioning", ["--bucket", bucket])
    if rc != 0:
        sys.exit(1)
    versioned = False
    if stdout.strip():
        with contextlib.suppress(Exception):
            v_data = json.loads(stdout)
            if v_data.get("Status") in ("Enabled", "Suspended"):
                versioned = True

    if versioned:
        rc, stdout, stderr = run_aws_s3api("list-object-versions", ["--bucket", bucket])
        if rc != 0:
            sys.exit(1)
        ov_data = json.loads(stdout) if stdout.strip() else {}
        for v in (ov_data.get("Versions") or []):
            del_args = ["--bucket", bucket, "--key", v["Key"]]
            if "VersionId" in v:
                del_args.extend(["--version-id", v["VersionId"]])
            rc_d, _, _ = run_aws_s3api("delete-object", del_args)
            if rc_d != 0:
                sys.exit(1)
        for m in (ov_data.get("DeleteMarkers") or []):
            del_args = ["--bucket", bucket, "--key", m["Key"]]
            if "VersionId" in m:
                del_args.extend(["--version-id", m["VersionId"]])
            rc_d, _, _ = run_aws_s3api("delete-object", del_args)
            if rc_d != 0:
                sys.exit(1)
    else:
        rc, stdout, stderr = run_aws_s3api("list-objects-v2", ["--bucket", bucket])
        if rc != 0:
            sys.exit(1)
        o_data = json.loads(stdout) if stdout.strip() else {}
        for o in (o_data.get("Contents") or []):
            rc_d, _, _ = run_aws_s3api("delete-object", ["--bucket", bucket, "--key", o["Key"]])
            if rc_d != 0:
                sys.exit(1)

    rc, stdout, stderr = run_aws_s3api("list-multipart-uploads", ["--bucket", bucket])
    if rc != 0:
        sys.exit(1)
    mp_data = json.loads(stdout) if stdout.strip() else {}
    for u in (mp_data.get("Uploads") or []):
        rc_a, _, _ = run_aws_s3api("abort-multipart-upload", ["--bucket", bucket, "--key", u["Key"], "--upload-id", u["UploadId"]])
        if rc_a != 0:
            sys.exit(1)

    rc, stdout, stderr = run_aws_s3api("delete-bucket", ["--bucket", bucket])
    if rc != 0:
        sys.stderr.write(f"delete-bucket failed: {stderr}\n")
        sys.exit(1)

    rc, stdout, stderr = run_aws_s3api("list-buckets", [])
    if rc != 0:
        sys.exit(1)
    b_data = json.loads(stdout) if stdout.strip() else {}
    buckets = [b["Name"] for b in b_data.get("Buckets", []) if "Name" in b]
    if bucket in buckets:
        sys.stderr.write(f"bucket still exists after delete: {bucket}\n")
        sys.exit(1)

    print(json.dumps({"bucket": bucket, "present": False, "deleted": True}))
    return 0

def s3_find_prefix(bucket: str, prefix: str):
    rc, stdout, stderr = run_aws_s3api("get-bucket-versioning", ["--bucket", bucket])
    if rc != 0:
        sys.stderr.write(f"get-bucket-versioning failed: {stderr}\n")
        sys.exit(1)
    versioned = False
    if stdout.strip():
        with contextlib.suppress(Exception):
            v_data = json.loads(stdout)
            if v_data.get("Status") in ("Enabled", "Suspended"):
                versioned = True

    objects = []
    if versioned:
        rc, stdout, stderr = run_aws_s3api("list-object-versions", ["--bucket", bucket, "--prefix", prefix])
        if rc != 0:
            sys.stderr.write(f"list-object-versions failed: {stderr}\n")
            sys.exit(1)
        ov_data = json.loads(stdout) if stdout.strip() else {}
        for v in (ov_data.get("Versions") or []):
            if v.get("Key", "").startswith(prefix):
                objects.append({"key": v["Key"], "version_id": v.get("VersionId", ""), "delete_marker": False})
        for m in (ov_data.get("DeleteMarkers") or []):
            if m.get("Key", "").startswith(prefix):
                objects.append({"key": m["Key"], "version_id": m.get("VersionId", ""), "delete_marker": True})
    else:
        rc, stdout, stderr = run_aws_s3api("list-objects-v2", ["--bucket", bucket, "--prefix", prefix])
        if rc != 0:
            sys.stderr.write(f"list-objects-v2 failed: {stderr}\n")
            sys.exit(1)
        o_data = json.loads(stdout) if stdout.strip() else {}
        for o in (o_data.get("Contents") or []):
            if o.get("Key", "").startswith(prefix):
                objects.append({"key": o["Key"], "version_id": "", "delete_marker": False})

    uploads = []
    rc, stdout, stderr = run_aws_s3api("list-multipart-uploads", ["--bucket", bucket, "--prefix", prefix])
    if rc != 0:
        sys.stderr.write(f"list-multipart-uploads failed: {stderr}\n")
        sys.exit(1)
    mp_data = json.loads(stdout) if stdout.strip() else {}
    for u in (mp_data.get("Uploads") or []):
        if u.get("Key", "").startswith(prefix):
            uploads.append({"key": u["Key"], "upload_id": u["UploadId"]})

    out = {
        "bucket": bucket,
        "prefix": prefix,
        "objects": objects,
        "uploads": uploads,
    }
    print(json.dumps(out))
    return 0

def s3_find_buckets(prefix: str):
    rc, stdout, stderr = run_aws_s3api("list-buckets", [])
    if rc != 0:
        sys.stderr.write(f"list-buckets failed: {stderr}\n")
        sys.exit(1)
    b_data = json.loads(stdout) if stdout.strip() else {}
    buckets = [b["Name"] for b in b_data.get("Buckets", []) if "Name" in b and b["Name"].startswith(prefix)]
    print(json.dumps(buckets))
    return 0

def cmd_hold_unix_conns(sock_path: str, n_str: str, seconds_str: str):
    import signal
    import socket
    import time

    n = int(n_str)
    seconds = float(seconds_str)
    conns = []

    stop_flag = False
    def handle_sig(sig, frame):
        nonlocal stop_flag
        stop_flag = True

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    try:
        for i in range(n):
            if stop_flag:
                break
            if i > 0:
                time.sleep(0.5)
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            s.connect(sock_path)
            conns.append(s)

        print(f"held {len(conns)}", flush=True)

        start_time = time.time()
        while not stop_flag and (time.time() - start_time < seconds):
            time.sleep(0.05)
    finally:
        for s in conns:
            with contextlib.suppress(Exception):
                s.close()
    return 0


def main():
    if len(sys.argv) < 2:
        sys.stderr.write("Usage: itlib.py <identity|cnt_total|schedule_has|schedule_get|schedule_days|schedule_days_strict|bucket_oids|state_raw|cnt_raw|control_fields|bucket_id|agent_json|s3_purge_key|s3_purge_bucket|s3_find_prefix|s3_find_buckets|hold_unix_conns|rados_rmomapkey_absent_ok> ...\n")
        sys.exit(1)

    cmd = sys.argv[1]
    args = sys.argv[2:]

    if cmd == "identity":
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py identity <ns> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[3] if len(args) > 3 else ""
        sys.exit(cmd_identity(args[0], args[1], args[2], tenant))

    elif cmd == "cnt_total":
        allow_absent = False
        pos_args = []
        for a in args:
            if a == "--allow-absent-control":
                allow_absent = True
            else:
                pos_args.append(a)
        if len(pos_args) < 3:
            sys.stderr.write("Usage: itlib.py cnt_total <ns> <bucket_instance> <key_hex> [tenant] [--allow-absent-control]\n")
            sys.exit(1)
        tenant = pos_args[3] if len(pos_args) > 3 else ""
        sys.exit(cmd_cnt_total(pos_args[0], pos_args[1], pos_args[2], tenant, allow_absent_control=allow_absent))

    elif cmd in ("schedule_has", "schedule_get"):
        if len(args) < 4:
            sys.stderr.write(f"Usage: itlib.py {cmd} <ns> <day> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[4] if len(args) > 4 else ""
        sys.exit(cmd_schedule_get(args[0], args[1], args[2], args[3], tenant))

    elif cmd in ("schedule_days", "schedule_days_strict"):
        if len(args) < 3:
            sys.stderr.write(f"Usage: itlib.py {cmd} <ns> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[3] if len(args) > 3 else ""
        sys.exit(cmd_schedule_days(args[0], args[1], args[2], tenant))

    elif cmd == "bucket_oids":
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py bucket_oids <pool> <ns> <bucket_instance> [tenant]\n")
            sys.exit(1)
        tenant = args[3] if len(args) > 3 else ""
        sys.exit(cmd_bucket_oids(args[0], args[1], args[2], tenant))

    elif cmd == "state_raw":
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py state_raw <ns> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[3] if len(args) > 3 else ""
        sys.exit(cmd_state_raw(args[0], args[1], args[2], tenant))

    elif cmd == "cnt_raw":
        if len(args) < 4:
            sys.stderr.write("Usage: itlib.py cnt_raw <ns> <bucket_instance> <key_hex> <ingress_id> [tenant]\n")
            sys.exit(1)
        tenant = args[4] if len(args) > 4 else ""
        sys.exit(cmd_cnt_raw(args[0], args[1], args[2], args[3], tenant))

    elif cmd == "control_fields":
        if len(args) < 2:
            sys.stderr.write("Usage: itlib.py control_fields <ns> <bucket_instance> [tenant]\n")
            sys.exit(1)
        tenant = args[2] if len(args) > 2 else ""
        sys.exit(cmd_control_fields(args[0], args[1], tenant))

    elif cmd == "bucket_id":
        if len(args) < 1:
            sys.stderr.write("Usage: itlib.py bucket_id <bucket>\n")
            sys.exit(1)
        sys.exit(cmd_bucket_id(args[0]))

    elif cmd == "agent_json":
        if len(args) < 2:
            sys.stderr.write("Usage: itlib.py agent_json <template> <output> [k1=v1 ...]\n")
            sys.exit(1)
        sys.exit(cmd_agent_json(args[0], args[1], *args[2:]))

    elif cmd == "s3_purge_key":
        if len(args) < 2:
            sys.stderr.write("Usage: itlib.py s3_purge_key <bucket> <key>\n")
            sys.exit(1)
        sys.exit(s3_purge_key(args[0], args[1]))

    elif cmd == "s3_purge_bucket":
        if len(args) < 1:
            sys.stderr.write("Usage: itlib.py s3_purge_bucket <bucket>\n")
            sys.exit(1)
        sys.exit(s3_purge_bucket(args[0]))

    elif cmd == "s3_find_prefix":
        if len(args) < 2:
            sys.stderr.write("Usage: itlib.py s3_find_prefix <bucket> <prefix>\n")
            sys.exit(1)
        sys.exit(s3_find_prefix(args[0], args[1]))

    elif cmd == "s3_find_buckets":
        if len(args) < 1:
            sys.stderr.write("Usage: itlib.py s3_find_buckets <prefix>\n")
            sys.exit(1)
        sys.exit(s3_find_buckets(args[0]))

    elif cmd == "hold_unix_conns":
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py hold_unix_conns <socket> <n> <seconds>\n")
            sys.exit(1)
        sys.exit(cmd_hold_unix_conns(args[0], args[1], args[2]))

    elif cmd == "rados_rmomapkey_absent_ok":
        if len(args) < 6:
            sys.stderr.write("Usage: itlib.py rados_rmomapkey_absent_ok <rados_bin> <conf> <pool> <ns> <oid> <key>\n")
            sys.exit(1)
        sys.exit(cmd_rados_rmomapkey_absent_ok(args[0], args[1], args[2], args[3], args[4], args[5]))

    else:
        sys.stderr.write(f"Unknown command: {cmd}\n")
        sys.exit(1)

if __name__ == "__main__":
    main()
