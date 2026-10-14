# RGW Tier Transition Protocol Specification (v1)

This document defines the wire protocol v1, framing, storage key contract, snapshot semantics,
and golden test vectors for the Ceph Reef v18.2.5 native transition daemon (`rgw-tier-transitiond`).

---

## 1. Overview and Wire Framing

Communication between clients (such as the Worker Service or transition CLI) and `rgw-tier-transitiond`
takes place over a local Unix domain stream socket (`AF_UNIX`, `SOCK_STREAM`).
Each connection handles exactly one request and one response, after which the connection is closed.

All multi-byte integers are serialized in **big-endian** (network byte order).
There is no JSON serialization on the wire, as object storage keys and binary fields can contain arbitrary bytes (such as delimiter `0xFF`).

### 1.1. Common Header (12 Bytes)

Every frame begins with a fixed 12-byte header:

| Offset | Length | Type | Field | Description |
|---:|---:|---|---|---|
| 0 | 4 | ASCII | `magic` | Exactly `"RGWT"` (`0x52, 0x47, 0x57, 0x54`) |
| 4 | 1 | u8 | `version` | Protocol wire version: `0x01` |
| 5 | 1 | u8 | `msg_type` | `0x01` (DISCOVER req), `0x02` (TRANSITION req), `0x81` (Response) |
| 6 | 2 | u16be | `reserved` | Must be `0x0000` |
| 8 | 4 | u32be | `payload_len` | Payload length `N` in unsigned big-endian bytes |

### 1.2. Framing Limits and Deadlines

- Request payload: `N <= 8192` (`kMaxRequestPayload`).
- Response payload: `N <= 4096` (`kMaxResponsePayload`).
- If `magic`, `version`, or `reserved` is invalid, or if `payload_len` exceeds `kMaxRequestPayload`, the daemon responds with `INVALID_REQUEST` (empty `job_id`) and terminates the connection.
- **Deadline Semantics**:
  - `request_read_timeout_ms`: Bounded by an absolute deadline covering reception of the *entire* request frame (12-byte header plus payload) starting from when a worker thread begins processing the connection after dequeue. It does not include queue wait time.
  - `response_write_timeout_ms`: Bounded by an absolute deadline covering transmission of the *entire* response frame, starting when response transmission begins.
  - Object payload size does not influence either socket deadline. The native Ceph transition execution phase does *not* enforce a socket deadline. Clients must configure their own RPC timeouts with sufficient headroom for large object copying (e.g. CLI defaults to 30 minutes, ramp `--timeout`).

---

## 2. Request Payload Specification

The request payload structure is identical for both `DISCOVER` (`msg_type = 0x01`) and `TRANSITION` (`msg_type = 0x02`):

```text
payload = LP(job_id)
       || LP(tenant)
       || LP(bucket_instance_id)
       || LP(bucket_name)
       || LP(storage_key_K)
       || LP(target_storage_class)
       || u8  request_flags
       || u64be expected_mtime_ns

LP(x) = u32be(byte_length(x)) || x
```

### 2.1. Field Constraints

| Field | Constraints |
|---|---|
| `job_id` | 1..128 bytes, printable ASCII `0x21..0x7E`. Opaque string echoed in response and logged. |
| `tenant` | 0..256 bytes, no NUL (`0x00`), no `0xFF`. Empty for un-tenanted buckets. |
| `bucket_instance_id` | 1..256 bytes, no NUL (`0x00`), no `0xFF`. |
| `bucket_name` | 1..255 bytes, no NUL (`0x00`), no `0xFF`. |
| `storage_key_K` | 1..4096 bytes, formatted according to the storage key contract (Section 4). |
| `target_storage_class` | DISCOVER: must be empty (length 0). TRANSITION: 1..128 bytes, ASCII `0x21..0x7E`. |
| `request_flags` | Bit 0: `HAS_EXPECTED_MTIME` (`0x01`). Bits 1..7: must be `0`. |
| `expected_mtime_ns` | If Bit 0 is `0`, must be `0`. For DISCOVER, Bit 0 must be `0` and `expected_mtime_ns` must be `0`. |

The decoder strictly verifies that:
- Every length prefix fits within the remaining payload slice.
- No trailing bytes exist after `expected_mtime_ns` (`ErrTrailingBytes`).
- All string and character constraints are satisfied.

---

## 3. Response Payload Specification

The response payload has a 40-byte fixed header followed by three length-prefixed strings:

```text
payload = u8   outcome
       || u8   snapshot_flags
       || u16be reserved (0)
       || i32be error_code          # 0 or negative errno (e.g., -125 for -ECANCELED)
       || u64be mtime_ns
       || u64be olh_epoch
       || u64be size
       || u64be duration_us
       || LP(storage_class)         # Canonical storage class ("STANDARD" if empty in index)
       || LP(job_id)                # Echoed job_id (empty if request decode failed)
       || LP(message)               # 0..512 bytes ASCII 0x20..0x7E, user-readable diagnostics
```

### 3.1. Snapshot Flags

| Bit | Name | Value | Meaning |
|---|---|---|---|
| 0 | `SNAPSHOT_PRESENT` | `0x01` | `mtime_ns`, `olh_epoch`, `size`, and `storage_class` are valid data read from RGW. |
| 1 | `ID_TAG_REAL` | `0x02` | Object head has a valid `RGW_ATTR_ID_TAG` (not empty and not `fake_tag`). |
| 2 | `IS_CURRENT` | `0x04` | Bucket index entry is the current version (`rgw_bucket_dir_entry::is_current()`). |
| 3..7 | Reserved | — | Must be `0`. |

If bit 0 (`SNAPSHOT_PRESENT`) is 0, then `mtime_ns`, `olh_epoch`, and `size` must be 0, and `storage_class` must be empty.

### 3.2. Outcomes

| Code | Name | Description |
|---:|---|---|
| 1 | `DISCOVERED` | DISCOVER completed successfully. Snapshot populated. |
| 2 | `COMPLETED` | TRANSITION completed and post-check verified the object is in target class. |
| 3 | `ALREADY_IN_TARGET` | Object (verified on both index and head) is already in target class. No copy performed. |
| 4 | `STALE` | Object generation changed or publication fenced (mtime or ID tag mismatch). |
| 5 | `NOT_FOUND` | Confirmed by bucket index that the bucket instance, object, or version does not exist, or is a delete marker. |
| 6 | `BUSY` | Object identity is currently undergoing TRANSITION in this daemon. |
| 7 | `OVERLOADED` | Daemon accept queue is full. |
| 8 | `RETRYABLE` | Transient error (e.g. timeout, resharding lock). Target not yet reached. |
| 9 | `UNKNOWN` | Result indeterminate (head missing with index entry present, or post-check consistency cannot be confirmed). Caller must revalidate. |
| 10 | `INVALID_REQUEST` | Protocol/field violation, unknown placement rule, or disallowed storage class. |
| 11 | `UNSUPPORTED` | Non-current null version (temporarily suspended transition capability), missing/fake ID tag, or cloud tier. |
| 12 | `INTERNAL_ERROR` | Unclassified internal failure. |
| 13 | `SHUTTING_DOWN` | Daemon is shutting down; request not processed. |

Outcomes `0` and `> 13` are invalid.
Only `COMPLETED` and `ALREADY_IN_TARGET` guarantee that the object of the expected generation resides in the target storage class.

| Case | outcome | error_code |
|---|---|---|
| Bucket instance does not exist (`get_bucket` ENOENT) | `NOT_FOUND` | `-2002` |
| Object/version does not exist (index entry absent or delete marker) | `NOT_FOUND` | `-2` |

Callers distinguish a deleted bucket from a deleted object only by `error_code`; the message text is diagnostic and not a contract.

### 3.3. TRANSITION classification

Pre-check decisions (`pre_*`) are returned before the native call; see §3.2 and the daemon
README. With the elimination of post-check, the return code `ret` of the patched Ceph
`transition_obj` (incorporating patch 0002 which reports `-ECANCELED` on canceled publication)
is classified purely according to the following matrix (`daemon/classify.cc`):

| Condition (first match wins) | Outcome | Decision | `error_code` |
|---|---|---|---|
| `ret == 0` | `COMPLETED` | `rc_ok` | `0` |
| `ret == -ECANCELED` (`-125`) | `STALE` | `rc_canceled` | `-125` |
| `ret == -ENOENT` (`-2`) | `UNKNOWN` | `rc_enoent` | `-2` |
| `is_retryable_errno(ret)` | `RETRYABLE` | `rc_retryable` | `ret` |
| otherwise (`ret < 0`) | `INTERNAL_ERROR` | `rc_internal` | `ret` |

- `COMPLETED` is produced directly when `ret == 0`. With Ceph patch 0002 (`0002-transition-obj-cancel-marker.patch`), any late compare failure or raced cancellation during native `transition_obj` returns `-ECANCELED` rather than success (`0`).
- `STALE` (`rc_canceled`) corresponds strictly to return code `-ECANCELED` (`-125`), indicating that object generation changed or publication was fenced/canceled by a concurrent operation.
- `UNKNOWN` (`rc_enoent`) corresponds to return code `-ENOENT` (`-2`), indicating that a data read failed (such as missing tail chunks due to concurrent GC or corruption) while the pre-check found a valid head.
- `RETRYABLE` (`rc_retryable`) maps transient RADOS errors (`-EBUSY`, `-ETIMEDOUT`, `-EAGAIN`).
- `INTERNAL_ERROR` (`rc_internal`) covers any remaining unexpected negative error codes.

#### Semantic of `UNKNOWN`:
When `UNKNOWN` is returned (notably `rc_enoent` from a failed tail read), the result is indeterminate. The caller (Worker service or client) **MUST revalidate** the object state (via `DISCOVER` or S3 `HEAD`) before deciding whether to retry or fail. The scheduler must NOT mark the transition as failed or completed without revalidation.

---

## 4. Storage Key K and In-Flight Identity

### 4.1. Storage Key K Contract

The storage key `K` identifies the object and optional version within bucket instance `B`:

```text
Unversioned or null version:  K = object_name
Specific version ID:          K = object_name || 0xFF || version_id
```

- In UTF-8 (RFC 3629), the byte `0xFF` never appears in any valid character encoding sequence. This makes the `0xFF` delimiter strictly injective.
- `object_name` must be valid UTF-8 and contain no NUL (`0x00`) bytes.
- `version_id` must not contain NUL (`0x00`).
- If `version_id` is literal `"null"`, it must be represented in unversioned format without `0xFF`. A key containing `0xFF` followed by `"null"` is strictly rejected as invalid.

### 4.2. In-Flight Lock Identity

In-flight concurrency deduplication uses canonical length-prefixed bytes of `(tenant, bucket_instance_id, K)`:

```text
inflight_key = u32be(len(T)) || T || u32be(len(B)) || B || u32be(len(K)) || K
```

This prevents collisions even if bucket instance IDs contain special characters like dots.

---

## 5. Golden Test Vectors

### 5.1. Vector V1 — TRANSITION Request

```text
job_id: "job-1"
tenant: ""
bucket_instance_id: "b.1"
bucket_name: "bk"
storage_key_K: "report" || 0xFF || "V1" (hex: 7265706f7274ff5631)
target_storage_class: "COLD"
request_flags: 0x01 (HAS_EXPECTED_MTIME)
expected_mtime_ns: 1789203252479380042 (0x18d486e0e701ca4a)
payload_len: 56 (0x00000038)
```

**Raw Frame (68 bytes hex):**
```hex
524757540102000000000038000000056a6f622d310000000000000003622e3100000002626b000000097265706f7274ff563100000004434f4c440118d486e0e701ca4a
```

### 5.2. Vector V2 — DISCOVER Request

```text
job_id: "job-2"
tenant: "tenant1"
bucket_instance_id: "zone.123.4"
bucket_name: "docs"
storage_key_K: "tài-liệu" (hex: 74c3a0692d6c69e1bb8775)
target_storage_class: ""
request_flags: 0x00
expected_mtime_ns: 0
payload_len: 70 (0x00000046)
```

**Raw Frame (82 bytes hex):**
```hex
524757540101000000000046000000056a6f622d320000000774656e616e74310000000a7a6f6e652e3132332e3400000004646f63730000000b74c3a0692d6c69e1bb877500000000000000000000000000
```

### 5.3. Vector V3 — Response COMPLETED

```text
outcome: 2 (COMPLETED)
snapshot_flags: 0x07 (SNAPSHOT_PRESENT | ID_TAG_REAL | IS_CURRENT)
error_code: 0
mtime_ns: 1789203252479380042 (0x18d486e0e701ca4a)
olh_epoch: 0
size: 1048576 (0x0000000000100000)
duration_us: 2500000 (0x00000000002625a0)
storage_class: "COLD"
job_id: "job-1"
message: ""
payload_len: 61 (0x0000003d)
```

**Raw Frame (73 bytes hex):**
```hex
52475754018100000000003d020700000000000018d486e0e701ca4a0000000000000000000000000010000000000000002625a000000004434f4c44000000056a6f622d3100000000
```

### 5.4. Vector V4 — Response STALE

```text
outcome: 4 (STALE)
snapshot_flags: 0x03 (SNAPSHOT_PRESENT | ID_TAG_REAL)
error_code: -125 (0xffffff83)
mtime_ns: 1789203265966341986 (0x18d486e40ae47f62)
olh_epoch: 0
size: 4096 (0x0000000000001000)
duration_us: 1200 (0x00000000000004b0)
storage_class: "STANDARD"
job_id: "job-1"
message: "mtime changed"
payload_len: 78 (0x0000004e)
```

**Raw Frame (90 bytes hex):**
```hex
52475754018100000000004e04030000ffffff8318d486e40ae47f620000000000000000000000000000100000000000000004b0000000085354414e44415244000000056a6f622d310000000d6d74696d65206368616e676564
```
