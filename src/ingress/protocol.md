# RGW Tiering Access Ingress Protocol Specification (v3)

This document defines the canonical wire datagram protocol v2, the `0xFF` byte storage key contract,
two independent DJB32 hashing schemes, the Bucket Control schema, and the persisted RADOS OMAP storage layout
according to [PLAN_v3](../../docs/PLANS/ingress/PLAN_v3.md).

---

## 1. Unix Datagram Wire Protocol (`AccessEventV1`)

The RGW access sender (a C native module executed inside RGW Lua postrequest context) serializes eligible
access events into binary datagrams and transmits them over a local non-blocking `AF_UNIX` datagram socket (`SOCK_DGRAM`)
to the Ingress service daemon running on the same host.

> **Clean implementation contract**: There is only one active wire contract (`AccessEventV1`, byte `0x01`). No backward compatibility, no legacy probing, and no fallback branches exist.

### 1.1. Packet Framing (12-byte Header + N-byte Payload)

| Offset | Length (bytes) | Type | Field | Description |
|---:|---:|---|---|---|
| 0 | 4 | ASCII | `magic` | Exactly `"RGWA"` (`0x52, 0x47, 0x57, 0x41`) |
| 4 | 1 | uint8 | `version` | Protocol wire version: `0x01` (`AccessEventV1`) |
| 5 | 1 | uint8 | `flags` | Reserved flags: must be `0x00` |
| 6 | 2 | uint16be | `reserved` | Reserved zero: must be `0x0000` |
| 8 | 4 | uint32be | `payload_len` | Payload length `N` in unsigned big-endian bytes |
| 12 | N | bytes | `payload` | Binary payload containing identity fields (N <= 4096) |

Total datagram length: `12 + N` bytes (bounded by 4108 bytes). Any packet violating header constants, flags,
reserved zeros, or length bounds is strictly dropped by the receiver and recorded in metrics.

### 1.2. Binary Payload Encoding

```text
payload = LP(tenant)
       || LP(bucket_instance_id)
       || LP(bucket_name)
       || LP(object_name)
       || kind                         # Exactly 1 raw byte ('u' or 'v')
       || LP(normalized_instance)
LP(x)  = u32be(byte_length(x)) || exact_bytes(x)
```

- `tenant`: Tenant ID string (empty payload if un-tenanted; length prefix is 0).
- `bucket_instance_id`: Unique bucket instance ID (from `Request.Bucket.Id` or fallback `Marker`).
- `bucket_name`: User-facing bucket name (from `Request.Bucket.Name`), enabling automatic bootstrap of Bucket Control without calling Ceph Admin API.
- `object_name`: Object name (from `Request.Object.Name`). Must be valid UTF-8, containing no NUL (`0x00`) and no raw `0xFF` bytes.
- `kind`: Exactly 1 raw byte: ASCII `'u'` (`0x75`) for null/unversioned objects, or ASCII `'v'` (`0x76`) for versioned objects with a non-null ID.
- `normalized_instance`: Served object version ID. For kind `'u'`, length must be 0. For kind `'v'`, must be non-empty and not literal `"null"`. Must contain no NUL or raw `0xFF` bytes.

### 1.3. Eligible RGW Operations

The sender emits a datagram only after the placement gate passes and the request matches one row below
(`docs/PLANS/ingress/PLAN_v4.md` §3). `RGWOp` is compared byte-exactly; the method is compared ASCII
case-insensitively. `Response.RGWCode` is not read.

| `Request.RGWOp` | `HTTP.Method` | `Response.HTTPStatusCode` | Extra condition | Identity |
|---|---|---|---|---|
| `get_obj` | `GET` | 200, 206 | — | served object/version |
| `put_obj` | `PUT` | 200 | no `uploadId` query parameter | written object/version |
| `copy_obj` | `PUT` | 200 | — | destination object/version |
| `complete_multipart` | `POST` | 200 | — | completed object/version |

Every other request is skipped, including upload parts, upload part copies, `post_obj`, `delete_obj`,
`multi_object_delete`, HEAD and SelectObjectContent. The wire format does not carry the operation type.

---

## 2. Storage Key K: The `0xFF` Delimiter Contract

The storage key `K` is the single authoritative OMAP key used across all tiering stores (`cnt`, `state`, `schedule`):

```text
normalized null / unversioned: K = object_name
non-null version:             K = object_name || byte(0xFF) || version_id
```

### 2.1. Invariants and Collision Avoidance
- The delimiter is the literal single raw byte `0xFF` (Go: `"\xff"`).
- Base64 encoding and hex encoding are retired from persisted keys and hot-path execution. Keys are stored as exact byte strings.
- Because valid UTF-8 never contains a solitary raw `0xFF` byte (RFC 3629), this contract guarantees:
  - `report` and `report\xff123` never collide.
  - An unversioned object named `report.123` or `reportÿ123` (UTF-8 bytes `0xC3 0xBF`) is distinct from version `123` of `report`.
- Decoder validation:
  1. No `0xFF`: Non-empty `K` is an unversioned/null object name.
  2. Exactly one `0xFF`: Non-empty prefix is `object_name`; non-empty suffix is `version_id`.
  3. More than one `0xFF`, or invalid UTF-8 prefix, or NUL bytes, or empty/`"null"` suffix: strictly rejected as a corrupt key.

---

## 3. Two Independent Hashing Schemes

Let `T = tenant`, `B = bucket_instance_id`, `K = storage_key`, `W = NUM_WORKER`, and `M = cached_num_shards`.

### 3.1. Worker Routing Hash
Routes events across in-memory worker goroutines in the local Go Ingress process:

```text
worker_input = T || "." || B || "." || K
worker_hash  = DJB32(worker_input)
worker_id    = uint64(worker_hash) % uint64(W)
```
*(If tenant is empty, `worker_input` begins with a leading dot: `.` || B || `.` || K)*

### 3.2. Persisted Shard Hash
Determines the durable RADOS OMAP shard number within Ceph storage:

```text
object_hash  = DJB32(K)
shard_number = uint64(object_hash) % M
```

Both hashes use the unsigned 32-bit DJB32 algorithm (`h = (h * 33 + b) mod 2^32` starting from `5381`).
The two hashing functions have distinct inputs and separate purposes; `worker_hash` is never reused to compute persisted shards.

---

## 4. Bucket Control Schema and Atomic Bootstrap

Each bucket managed by intelligent tiering has a single Bucket Control record located in the control pool (default tiering-control) at OID T.B. The control pool holds only Bucket Control records; algorithm state lives in the state pool.

### 4.1. Five OMAP Text Fields

| OMAP Key | Bootstrap Value | Read Validation |
|---|---|---|
| `bucket_name` | `Request.Bucket.Name` | Non-empty string, no NUL |
| `shard_version` | `0` | Unsigned decimal uint64 |
| `num_shards` | `65536` | Unsigned decimal uint64 (1..2^32) |
| `reshard_status` | `ACTIVE` | Exactly `"ACTIVE"` or `"RESHARDING"` |
| `target_num_shards` | `65536` | Unsigned decimal uint64 (1..2^32) |

### 4.2. Atomic Load-or-Create Algorithm
1. Read the 5 OMAP fields for OID `T.B`.
2. If the object does not exist (`ENOENT`), execute a single compound atomic operation:
   - `CREATE_EXCLUSIVE`
   - `OMAP SET` all 5 bootstrap fields.
3. If return code is 0: successfully initialized; publish snapshot to cache.
4. If return code is `-EEXIST`: another ingress node created the control record concurrently. Read the actual existing control record and publish to cache. Never overwrite existing settings with defaults.
5. If `reshard_status == "RESHARDING"`: writes for this bucket are blocked to prevent split routing across incompatible shard versions.

### 4.3. Authoritative Bucket Name Repair (Section 25.4)
`Request.Bucket.Name` from incoming requests is the authoritative source of truth:
- If a valid existing control record contains an older bucket name, a compound **`assert-exists` + `omap_set2` on `bucket_name`** is executed.
- All four routing fields (`shard_version`, `num_shards`, `target_num_shards`, `reshard_status`) are preserved completely untouched.
- Cache snapshot is updated only after confirmed persistence.

---

## 5. Persisted RADOS OMAP Storage Layout

| Pool / Data Kind | OID Format | OMAP Key | OMAP Value |
|---|---|---|---|
| **control: bucket control** | `T.B` | 5 text fields (Section 4.1) | Text values |
| **state: algorithm** | `T.B.V.S` | K | Binary versioned algorithm state (future service) |
| **cnt: counter** | `T.B.V.I.S` | K | Canonical non-negative decimal int64 cumulative total |
| **schedule: hint** | `D.T.B.V.S` | K | Exactly 1 ASCII byte `"1"` (`0x31`) |

Where:
- `T`: Tenant string (empty tenant retains the leading dot: `.B...`)
- `B`: Bucket instance ID
- `V`: Shard version (uint64 decimal from cached Bucket Control)
- `I`: Ingress ID (uint32 decimal read from host persistent file)
- `S`: Shard number (`DJB32(K) % M`)
- `D`: UTC epoch day (`floor(unix_seconds / 86400)`)

> **Invalid Counter Value Baseline (Section 25.2)**: If present bytes in the counter pool are malformed (leading zeros, sign, whitespace, NUL, non-digit, or overflow > MaxInt64), the baseline is reset to 0, increment `invalid_counter_resets` is recorded, and the counter is written using the accumulated delta.
