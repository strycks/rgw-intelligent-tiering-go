#!/usr/bin/env python3
# Purpose: Shared Python library and CLI tool for integration tests (FIX_v1 section 8.3).
# Spec reference: docs/PLANS/agent/FIX_v1.md section 8.3.
# Key Invariant: Exact key/OID calculations, strict decimal parsing, and checked arithmetic.
# Boundary: Used by lib.sh, test cases, and self-tests.

import json
import os
import re
import subprocess
import sys

MAX_INT64 = 9223372036854775807
MAX_UINT64 = 18446744073709551615
MAX_SHARD_COUNT = 1 << 32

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
    if not re.match(r"^(0|[1-9][0-9]*)$", s):
        raise ValueError(f"non-canonical int64: {s!r}")
    val = int(s)
    if val > MAX_INT64:
        raise OverflowError(f"int64 overflow: {val}")
    return val

def parse_canonical_uint64(s: str, min_val: int = 0, max_val: int = MAX_UINT64) -> int:
    if not re.match(r"^(0|[1-9][0-9]*)$", s):
        raise ValueError(f"non-canonical uint64: {s!r}")
    val = int(s)
    if val < min_val or val > max_val:
        raise ValueError(f"uint64 out of bounds [{min_val}, {max_val}]: {val}")
    return val

def parse_schedule_oid(oid: str) -> dict:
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

def run_it_omap_cmd(args):
    # Support overriding IT_OMAP_BIN or fallback to finding binary in $WS/bin/it-omap
    ws = os.environ.get("WS", "")
    it_omap_bin = os.environ.get("IT_OMAP_BIN")
    if not it_omap_bin:
        it_omap_bin = os.path.join(ws, "bin/it-omap") if ws else "it-omap"

    cmd = [it_omap_bin] + args
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    return res.returncode, res.stdout.strip(), res.stderr.strip()

def it_omap_get(pool, ns, oid, key_hex, extra_flags=None):
    flags = extra_flags or []
    args = ["get", "--pool", pool, "--ns", ns, "--oid", oid, "--key-hex", key_hex] + flags
    rc, stdout, stderr = run_it_omap_cmd(args)
    if rc != 0:
        return None, f"it-omap get failed (rc={rc}): {stderr}"
    try:
        data = json.loads(stdout)
        return data, None
    except Exception as e:
        return None, f"failed to parse it-omap JSON output: {e}"

def it_omap_ls(pool, ns, extra_flags=None):
    flags = extra_flags or []
    args = ["ls", "--pool", pool, "--ns", ns] + flags
    rc, stdout, stderr = run_it_omap_cmd(args)
    if rc != 0:
        return None, f"it-omap ls failed (rc={rc}): {stderr}"
    try:
        data = json.loads(stdout)
        return data.get("oids", []), None
    except Exception as e:
        return None, f"failed to parse it-omap ls output: {e}"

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

def read_control(ns, bucket_instance, tenant="", allow_missing=False):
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

    for f in fields:
        f_hex = f.encode("utf-8").hex()
        data, err = it_omap_get("tiering-state", ns, control_oid, f_hex, flags)
        if err:
            sys.stderr.write(f"Error: backend error reading control field {f} on {control_oid}: {err}\n")
            return None
        if not data.get("object_exists"):
            if not allow_missing:
                sys.stderr.write(f"Error: control object {control_oid} not found\n")
            return None
        if data.get("key_present"):
            val_bytes = bytes.fromhex(data["value_hex"])
            raw_vals[f] = val_bytes.decode("utf-8", errors="replace")

    for f in fields[:5]:
        if f not in raw_vals:
            sys.stderr.write(f"Error: missing control field {f} on {control_oid}\n")
            return None

    try:
        bucket_name = raw_vals["bucket_name"]
        shard_version = parse_canonical_uint64(raw_vals["shard_version"], 0, MAX_UINT64)
        num_shards = parse_canonical_uint64(raw_vals["num_shards"], 1, MAX_SHARD_COUNT)
        reshard_status = raw_vals["reshard_status"]
        target_num_shards = parse_canonical_uint64(raw_vals["target_num_shards"], 1, MAX_SHARD_COUNT)
    except Exception as e:
        sys.stderr.write(f"Error validating control object {control_oid}: {e}\n")
        return None

    deleted_day = -1
    if reshard_status in ("DELETED", "PURGED"):
        if "deleted_day" not in raw_vals:
            sys.stderr.write(f"Error: missing deleted_day for status {reshard_status} on {control_oid}\n")
            return None
        try:
            deleted_day = parse_canonical_int64(raw_vals["deleted_day"])
            if deleted_day < 0 or deleted_day > MAX_INT64:
                sys.stderr.write(f"Error: deleted_day out of range on {control_oid}: {deleted_day}\n")
                return None
        except Exception as e:
            sys.stderr.write(f"Error parsing deleted_day on {control_oid}: {e}\n")
            return None
    else:
        if "deleted_day" in raw_vals:
            sys.stderr.write(f"Error: unexpected deleted_day present for status {reshard_status} on {control_oid}\n")
            return None

    return {
        "tenant": tenant,
        "bucket_instance": bucket_instance,
        "bucket_name": bucket_name,
        "shard_version": shard_version,
        "num_shards": num_shards,
        "target_num_shards": target_num_shards,
        "reshard_status": reshard_status,
        "deleted_day": deleted_day,
    }

def cmd_identity(ns, bucket_instance, key_hex, tenant=""):
    ctrl = read_control(ns, bucket_instance, tenant)
    if not ctrl:
        sys.exit(1)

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

def cmd_cnt_total(ns, bucket_instance, key_hex, tenant=""):
    ctrl = read_control(ns, bucket_instance, tenant, allow_missing=True)
    if not ctrl:
        # Control object absent in this namespace -> total is 0, present_any is false
        res = {
            "total": 0,
            "per_ingress": {},
            "present_any": False,
        }
        print(json.dumps(res))
        return 0

    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex {key_hex}: {e}\n")
        sys.exit(1)

    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    ws = os.environ.get("WS", "")
    ingress_ids_file = os.path.join(ws, "ingress-ids")
    if not os.path.exists(ingress_ids_file):
        sys.stderr.write(f"Error: ingress-ids file not found: {ingress_ids_file}\n")
        sys.exit(1)

    ingress_ids = []
    with open(ingress_ids_file, "r") as f:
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

    for iid in ingress_ids:
        oid = f"{tenant}.{bucket_instance}.{shard_version}.{iid}.{shard}"
        data, err = it_omap_get("tiering-cnt", ns, oid, key_hex, flags)
        if err:
            sys.stderr.write(f"Error reading counter {oid}: {err}\n")
            sys.exit(1)

        val = 0
        if data.get("object_exists") and data.get("key_present"):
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
    }
    print(json.dumps(res))
    return 0

def cmd_schedule_has(ns, day_str, bucket_instance, key_hex, tenant=""):
    try:
        day = parse_canonical_int64(day_str)
    except Exception as e:
        sys.stderr.write(f"Invalid day {day_str}: {e}\n")
        sys.exit(1)

    ctrl = read_control(ns, bucket_instance, tenant)
    if not ctrl:
        sys.exit(1)

    k_bytes = bytes.fromhex(key_hex)
    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    oid = f"{day}.{tenant}.{bucket_instance}.{shard_version}.{shard}"
    flags = get_ceph_flags()
    data, err = it_omap_get("tiering-schedule", ns, oid, key_hex, flags)
    if err:
        sys.stderr.write(f"Error checking schedule {oid}: {err}\n")
        sys.exit(1)

    has = bool(data.get("object_exists") and data.get("key_present"))
    if has:
        sys.exit(0)
    else:
        sys.exit(1)

def cmd_schedule_get(ns, day_str, bucket_instance, key_hex, tenant=""):
    try:
        day = parse_canonical_int64(day_str)
        if day < 0 or day > MAX_INT64:
            raise ValueError("day out of bounds")
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid day or key_hex: {e}\n")
        sys.exit(2)

    ctrl = read_control(ns, bucket_instance, tenant)
    if not ctrl:
        sys.exit(1)

    shard = object_shard_id(djb32(k_bytes), ctrl["num_shards"])
    shard_version = ctrl["shard_version"]
    oid = f"{day}.{tenant}.{bucket_instance}.{shard_version}.{shard}"
    flags = get_ceph_flags()
    data, err = it_omap_get("tiering-schedule", ns, oid, key_hex, flags)
    if err:
        sys.stderr.write(f"Error getting schedule key {oid}: {err}\n")
        sys.exit(1)

    out = {
        "oid": oid,
        "object_exists": bool(data.get("object_exists")),
        "key_present": bool(data.get("key_present")),
    }
    print(json.dumps(out))
    sys.exit(0)

def cmd_schedule_days_strict(ns, bucket_instance, key_hex, tenant=""):
    try:
        k_bytes = bytes.fromhex(key_hex)
    except Exception as e:
        sys.stderr.write(f"Invalid key_hex: {e}\n")
        sys.exit(2)

    ctrl = read_control(ns, bucket_instance, tenant)
    if not ctrl:
        sys.exit(1)

    shard = object_shard_id(djb32(k_bytes), ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    flags = get_ceph_flags()
    oids, err = it_omap_ls("tiering-schedule", ns, flags)
    if err:
        sys.stderr.write(f"Error listing schedule pool: {err}\n")
        sys.exit(1)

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
            if data.get("object_exists") and data.get("key_present"):
                days.append(info["day"])

    days.sort()
    print(json.dumps(days))
    sys.exit(0)

def cmd_schedule_days(ns, bucket_instance, key_hex, tenant=""):
    ctrl = read_control(ns, bucket_instance, tenant)
    if not ctrl:
        sys.exit(1)

    k_bytes = bytes.fromhex(key_hex)
    h = djb32(k_bytes)
    shard = object_shard_id(h, ctrl["num_shards"])
    shard_version = ctrl["shard_version"]

    flags = get_ceph_flags()
    oids, err = it_omap_ls("tiering-schedule", ns, flags)
    if err:
        sys.stderr.write(f"Error listing schedule pool: {err}\n")
        sys.exit(1)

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
            if not err and data.get("object_exists") and data.get("key_present"):
                days.append(info["day"])

    days.sort()
    print(json.dumps(days))
    return 0

def cmd_bucket_oids(pool, ns, bucket_instance, tenant=""):
    flags = get_ceph_flags()
    oids, err = it_omap_ls(pool, ns, flags)
    if err:
        sys.stderr.write(f"Error listing pool {pool}: {err}\n")
        sys.exit(1)

    matched = []
    if pool == "tiering-schedule":
        for oid in oids:
            info = parse_schedule_oid(oid)
            if info and info["tenant"] == tenant and info["bucket_instance"] == bucket_instance:
                matched.append(oid)
    else:
        prefix = f"{tenant}.{bucket_instance}."
        exact = f"{tenant}.{bucket_instance}"
        for oid in oids:
            if oid == exact or oid.startswith(prefix):
                matched.append(oid)

    matched.sort()
    print(json.dumps(matched))
    return 0

def cmd_state_raw(ns, bucket_instance, key_hex, tenant=""):
    ctrl = read_control(ns, bucket_instance, tenant, allow_missing=True)
    if not ctrl:
        sys.stderr.write(f"Error: control object not found for {bucket_instance}\n")
        sys.exit(1)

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

    res = {
        "object_exists": bool(data.get("object_exists")),
        "key_present": bool(data.get("key_present")),
        "value_hex": data.get("value_hex", ""),
    }
    print(json.dumps(res))
    return 0

def cmd_cnt_raw(ns, bucket_instance, key_hex, ingress_id_str, tenant=""):
    try:
        ingress_id = parse_canonical_uint64(ingress_id_str, 0, MAX_UINT64)
    except Exception as e:
        sys.stderr.write(f"Invalid ingress_id {ingress_id_str}: {e}\n")
        sys.exit(1)

    ctrl = read_control(ns, bucket_instance, tenant, allow_missing=True)
    if not ctrl:
        sys.stderr.write(f"Error: control object not found for {bucket_instance}\n")
        sys.exit(1)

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

    res = {
        "object_exists": bool(data.get("object_exists")),
        "key_present": bool(data.get("key_present")),
        "value_hex": data.get("value_hex", ""),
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
        data, err = it_omap_get("tiering-state", ns, control_oid, field_hex, flags)
        if err:
            sys.stderr.write(f"Error reading control field {field} on {control_oid}: {err}\n")
            sys.exit(1)
        if data.get("object_exists"):
            obj_exists = True
            if data.get("key_present"):
                raw_bytes = bytes.fromhex(data["value_hex"])
                val_str = raw_bytes.decode("utf-8", errors="replace")
                if field in ("shard_version", "num_shards", "target_num_shards", "deleted_day"):
                    try:
                        res[field] = int(val_str)
                    except Exception:
                        res[field] = val_str
                else:
                    res[field] = val_str

    if not obj_exists:
        print(json.dumps({}))
        return 0

    print(json.dumps(res))
    return 0

def cmd_agent_json(template_path, output_path, *overrides):
    with open(template_path, "r") as f:
        cfg = json.load(f)

    for item in overrides:
        if "=" not in item:
            continue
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

def main():
    if len(sys.argv) < 2:
        sys.stderr.write("Usage: itlib.py <identity|cnt_total|schedule_has|schedule_get|schedule_days|schedule_days_strict|bucket_oids|state_raw|cnt_raw|control_fields|agent_json> ...\n")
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
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py cnt_total <ns> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[3] if len(args) > 3 else ""
        sys.exit(cmd_cnt_total(args[0], args[1], args[2], tenant))

    elif cmd == "schedule_has":
        if len(args) < 4:
            sys.stderr.write("Usage: itlib.py schedule_has <ns> <day> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[4] if len(args) > 4 else ""
        sys.exit(cmd_schedule_has(args[0], args[1], args[2], args[3], tenant))

    elif cmd == "schedule_get":
        if len(args) < 4:
            sys.stderr.write("Usage: itlib.py schedule_get <ns> <day> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[4] if len(args) > 4 else ""
        sys.exit(cmd_schedule_get(args[0], args[1], args[2], args[3], tenant))

    elif cmd == "schedule_days_strict":
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py schedule_days_strict <ns> <bucket_instance> <key_hex> [tenant]\n")
            sys.exit(1)
        tenant = args[3] if len(args) > 3 else ""
        sys.exit(cmd_schedule_days_strict(args[0], args[1], args[2], tenant))

    elif cmd == "schedule_days":
        if len(args) < 3:
            sys.stderr.write("Usage: itlib.py schedule_days <ns> <bucket_instance> <key_hex> [tenant]\n")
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

    elif cmd == "agent_json":
        if len(args) < 2:
            sys.stderr.write("Usage: itlib.py agent_json <template> <output> [k1=v1 ...]\n")
            sys.exit(1)
        sys.exit(cmd_agent_json(args[0], args[1], *args[2:]))

    else:
        sys.stderr.write(f"Unknown command: {cmd}\n")
        sys.exit(1)

if __name__ == "__main__":
    main()
