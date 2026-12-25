#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-2.1-or-later
# wire_decode.py — Wire framing and payload decoder for rgw-tier-transition protocol.
# Responsibility: Decodes and validates request and response frames per protocol.md.
# Ownership: Integration test suite decoder helper.

import json
import struct
import sys

MAGIC = b"RGWT"
VERSION = 1
MSG_TYPE_DISCOVER = 0x01
MSG_TYPE_TRANSITION = 0x02
MSG_TYPE_RESPONSE = 0x81

HEADER_LEN = 12
MAX_REQUEST_PAYLOAD = 8192
MAX_RESPONSE_PAYLOAD = 4096

OUTCOMES = {
    1: "DISCOVERED",
    2: "COMPLETED",
    3: "ALREADY_IN_TARGET",
    4: "STALE",
    5: "NOT_FOUND",
    6: "BUSY",
    7: "OVERLOADED",
    8: "RETRYABLE",
    9: "UNKNOWN",
    10: "INVALID_REQUEST",
    11: "UNSUPPORTED",
    12: "INTERNAL_ERROR",
    13: "SHUTTING_DOWN",
}


def _read_lp(data: bytes, offset: int, max_len: int = None, name: str = "field") -> tuple[bytes, int]:
    if offset + 4 > len(data):
        raise ValueError(f"payload too short for length prefix of {name} at offset {offset}")
    lp_len = struct.unpack(">I", data[offset : offset + 4])[0]
    if max_len is not None and lp_len > max_len:
        raise ValueError(f"length prefix for {name} ({lp_len}) exceeds max allowed ({max_len})")
    end = offset + 4 + lp_len
    if end > len(data):
        raise ValueError(f"length prefix for {name} ({lp_len}) exceeds remaining payload bounds ({len(data) - (offset + 4)})")
    return data[offset + 4 : end], end


def decode_response(frame: bytes) -> dict:
    if len(frame) < HEADER_LEN:
        raise ValueError(f"response frame too short: {len(frame)} < {HEADER_LEN}")

    magic = frame[0:4]
    if magic != MAGIC:
        raise ValueError(f"invalid magic: {magic!r}")

    ver = frame[4]
    if ver != VERSION:
        raise ValueError(f"invalid version: {ver}")

    msg_type = frame[5]
    if msg_type != MSG_TYPE_RESPONSE:
        raise ValueError(f"invalid msg_type: {msg_type:#02x} (expected {MSG_TYPE_RESPONSE:#02x})")

    hdr_reserved = struct.unpack(">H", frame[6:8])[0]
    if hdr_reserved != 0:
        raise ValueError(f"non-zero header reserved: {hdr_reserved}")

    payload_len = struct.unpack(">I", frame[8:12])[0]
    actual_payload_len = len(frame) - HEADER_LEN
    if payload_len != actual_payload_len:
        raise ValueError(f"payload_len mismatch: header says {payload_len}, actual frame payload is {actual_payload_len}")

    if payload_len > MAX_RESPONSE_PAYLOAD:
        raise ValueError(f"payload_len {payload_len} exceeds max response payload {MAX_RESPONSE_PAYLOAD}")

    payload = frame[HEADER_LEN:]
    if len(payload) < 40:
        raise ValueError(f"response payload too short: {len(payload)} < 40 bytes")

    outcome = payload[0]
    if not (1 <= outcome <= 13):
        raise ValueError(f"invalid outcome code: {outcome}")

    snapshot_flags = payload[1]
    if (snapshot_flags & 0xF8) != 0:
        raise ValueError(f"reserved bits 3..7 set in snapshot_flags: {snapshot_flags:#02x}")

    payload_reserved = struct.unpack(">H", payload[2:4])[0]
    if payload_reserved != 0:
        raise ValueError(f"non-zero payload reserved: {payload_reserved}")

    error_code = struct.unpack(">i", payload[4:8])[0]
    mtime_ns = struct.unpack(">Q", payload[8:16])[0]
    olh_epoch = struct.unpack(">Q", payload[16:24])[0]
    size = struct.unpack(">Q", payload[24:32])[0]
    duration_us = struct.unpack(">Q", payload[32:40])[0]

    has_snapshot = bool(snapshot_flags & 0x01)
    if not has_snapshot:
        if mtime_ns != 0 or olh_epoch != 0 or size != 0:
            raise ValueError(f"mtime_ns ({mtime_ns}), olh_epoch ({olh_epoch}), and size ({size}) must be 0 when SNAPSHOT_PRESENT is 0")

    storage_class_bytes, off = _read_lp(payload, 40, max_len=128, name="storage_class")
    if not has_snapshot and len(storage_class_bytes) != 0:
        raise ValueError("storage_class must be empty when SNAPSHOT_PRESENT is 0")

    job_id_bytes, off = _read_lp(payload, off, max_len=128, name="job_id")
    message_bytes, off = _read_lp(payload, off, max_len=512, name="message")

    for idx, b in enumerate(message_bytes):
        if b < 0x20 or b > 0x7E:
            raise ValueError(f"invalid character in message at index {idx}: {b:#02x} not in ASCII 0x20..0x7E")

    if off != len(payload):
        raise ValueError(f"trailing bytes in response payload: {len(payload) - off} unparsed bytes")

    return {
        "outcome": outcome,
        "outcome_name": OUTCOMES.get(outcome, "UNKNOWN"),
        "snapshot_flags": snapshot_flags,
        "snapshot_present": has_snapshot,
        "id_tag_real": bool(snapshot_flags & 0x02),
        "is_current": bool(snapshot_flags & 0x04),
        "error_code": error_code,
        "mtime_ns": str(mtime_ns),
        "olh_epoch": str(olh_epoch),
        "size": size,
        "duration_us": duration_us,
        "storage_class": storage_class_bytes.decode("utf-8", errors="replace"),
        "job_id": job_id_bytes.decode("utf-8", errors="replace"),
        "message": message_bytes.decode("utf-8", errors="replace"),
    }


def decode_request(frame: bytes) -> dict:
    if len(frame) < HEADER_LEN:
        raise ValueError(f"request frame too short: {len(frame)} < {HEADER_LEN}")

    magic = frame[0:4]
    if magic != MAGIC:
        raise ValueError(f"invalid magic: {magic!r}")

    ver = frame[4]
    if ver != VERSION:
        raise ValueError(f"invalid version: {ver}")

    msg_type = frame[5]
    if msg_type not in (MSG_TYPE_DISCOVER, MSG_TYPE_TRANSITION):
        raise ValueError(f"invalid request msg_type: {msg_type:#02x}")

    hdr_reserved = struct.unpack(">H", frame[6:8])[0]
    if hdr_reserved != 0:
        raise ValueError(f"non-zero header reserved: {hdr_reserved}")

    payload_len = struct.unpack(">I", frame[8:12])[0]
    actual_payload_len = len(frame) - HEADER_LEN
    if payload_len != actual_payload_len:
        raise ValueError(f"payload_len mismatch: header says {payload_len}, actual frame payload is {actual_payload_len}")

    if payload_len > MAX_REQUEST_PAYLOAD:
        raise ValueError(f"payload_len {payload_len} exceeds max request payload {MAX_REQUEST_PAYLOAD}")

    payload = frame[HEADER_LEN:]

    job_id_bytes, off = _read_lp(payload, 0, max_len=128, name="job_id")
    if len(job_id_bytes) == 0:
        raise ValueError("request job_id cannot be empty")
    for b in job_id_bytes:
        if b < 0x21 or b > 0x7E:
            raise ValueError(f"invalid character in job_id: {b:#02x}")

    tenant_bytes, off = _read_lp(payload, off, max_len=256, name="tenant")
    if b"\x00" in tenant_bytes or b"\xff" in tenant_bytes:
        raise ValueError("tenant contains NUL or 0xFF byte")

    bucket_inst_bytes, off = _read_lp(payload, off, max_len=256, name="bucket_instance_id")
    if len(bucket_inst_bytes) == 0:
        raise ValueError("bucket_instance_id cannot be empty")
    if b"\x00" in bucket_inst_bytes or b"\xff" in bucket_inst_bytes:
        raise ValueError("bucket_instance_id contains NUL or 0xFF byte")

    bucket_name_bytes, off = _read_lp(payload, off, max_len=255, name="bucket_name")
    if len(bucket_name_bytes) == 0:
        raise ValueError("bucket_name cannot be empty")
    if b"\x00" in bucket_name_bytes or b"\xff" in bucket_name_bytes:
        raise ValueError("bucket_name contains NUL or 0xFF byte")

    storage_key_bytes, off = _read_lp(payload, off, max_len=4096, name="storage_key_K")
    if len(storage_key_bytes) == 0:
        raise ValueError("storage_key_K cannot be empty")
    if b"\x00" in storage_key_bytes:
        raise ValueError("storage_key_K contains NUL byte")

    # Contract check: unversioned vs versioned with 0xFF delimiter
    if b"\xff" in storage_key_bytes:
        parts = storage_key_bytes.split(b"\xff", 1)
        if len(parts) == 2 and parts[1] == b"null":
            raise ValueError("storage_key_K with null version must be unversioned without 0xFF")

    target_sc_bytes, off = _read_lp(payload, off, max_len=128, name="target_storage_class")
    if msg_type == MSG_TYPE_DISCOVER:
        if len(target_sc_bytes) != 0:
            raise ValueError("target_storage_class must be empty for DISCOVER")
    else:
        if len(target_sc_bytes) == 0:
            raise ValueError("target_storage_class cannot be empty for TRANSITION")
        for b in target_sc_bytes:
            if b < 0x21 or b > 0x7E:
                raise ValueError(f"invalid character in target_storage_class: {b:#02x}")

    if off + 9 > len(payload):
        raise ValueError(f"payload too short for request flags and expected_mtime_ns: {len(payload) - off} < 9")

    request_flags = payload[off]
    if (request_flags & 0xFE) != 0:
        raise ValueError(f"reserved bits 1..7 set in request_flags: {request_flags:#02x}")

    has_expected_mtime = bool(request_flags & 0x01)
    expected_mtime_ns = struct.unpack(">Q", payload[off + 1 : off + 9])[0]

    if msg_type == MSG_TYPE_DISCOVER:
        if has_expected_mtime or expected_mtime_ns != 0:
            raise ValueError("DISCOVER request must have request_flags 0 and expected_mtime_ns 0")
    else:
        if not has_expected_mtime and expected_mtime_ns != 0:
            raise ValueError("expected_mtime_ns must be 0 when HAS_EXPECTED_MTIME is not set")

    if off + 9 != len(payload):
        raise ValueError(f"trailing bytes in request payload: {len(payload) - (off + 9)} unparsed bytes")

    op_name = "DISCOVER" if msg_type == MSG_TYPE_DISCOVER else "TRANSITION"

    return {
        "op": op_name,
        "msg_type": msg_type,
        "job_id": job_id_bytes.decode("utf-8", errors="replace"),
        "tenant": tenant_bytes.decode("utf-8", errors="replace"),
        "bucket_instance_id": bucket_inst_bytes.decode("utf-8", errors="replace"),
        "bucket_name": bucket_name_bytes.decode("utf-8", errors="replace"),
        "storage_key_K": storage_key_bytes.decode("utf-8", errors="replace"),
        "storage_key_raw_hex": storage_key_bytes.hex(),
        "target_storage_class": target_sc_bytes.decode("utf-8", errors="replace"),
        "request_flags": request_flags,
        "has_expected_mtime": has_expected_mtime,
        "expected_mtime_ns": str(expected_mtime_ns),
    }


def encode_request(
    op: str,
    job_id: str,
    tenant: str,
    bucket_instance_id: str,
    bucket_name: str,
    storage_key_K: str,
    target_storage_class: str = "",
    request_flags: int = 0,
    expected_mtime_ns: int = 0,
) -> bytes:
    msg_type = MSG_TYPE_DISCOVER if op.upper() == "DISCOVER" else MSG_TYPE_TRANSITION
    payload = bytearray()
    for s in (job_id, tenant, bucket_instance_id, bucket_name, storage_key_K, target_storage_class):
        s_bytes = s.encode("utf-8") if isinstance(s, str) else s
        payload.extend(struct.pack(">I", len(s_bytes)) + s_bytes)
    payload.append(request_flags)
    payload.extend(struct.pack(">Q", expected_mtime_ns))

    header = bytearray(MAGIC)
    header.append(VERSION)
    header.append(msg_type)
    header.extend(struct.pack(">H", 0))  # reserved
    header.extend(struct.pack(">I", len(payload)))
    return bytes(header + payload)


def main():
    if len(sys.argv) < 2:
        sys.stderr.write("Usage: wire_decode.py --response-hex <hex> | --request-hex <hex>\n")
        sys.exit(1)

    flag = sys.argv[1]
    if len(sys.argv) < 3:
        sys.stderr.write("Error: missing hex argument\n")
        sys.exit(1)
    hex_str = sys.argv[2]

    try:
        raw_bytes = bytes.fromhex(hex_str)
    except Exception as e:
        sys.stderr.write(f"Invalid hex string: {e}\n")
        sys.exit(1)

    try:
        if flag == "--response-hex":
            decoded = decode_response(raw_bytes)
        elif flag == "--request-hex":
            decoded = decode_request(raw_bytes)
        else:
            sys.stderr.write(f"Unknown flag: {flag}\n")
            sys.exit(1)
        print(json.dumps(decoded, indent=2))
        sys.exit(0)
    except Exception as e:
        sys.stderr.write(f"Decode error: {e}\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
