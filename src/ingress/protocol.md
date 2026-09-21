# RGW Tiering Access Ingress Protocol Specification (v2)

This document defines the canonical identity, wire datagram protocol, hash routing,
and persisted OMAP layout for the RGW Tiering Access Ingress pipeline.

---

## 1. Canonical Object Identity

Every tracked object version in Ceph RGW is identified by a binary `canonical_identity` buffer.
This format is byte-for-byte identical to the design specification:

```text
canonical = u32be(len(tenant))     || tenant
         || u32be(len(bucket))     || bucket
         || u32be(len(object_key)) || object_key
         || kind                   # Exactly 1 raw byte ('u' or 'v'), no length prefix
         || u32be(len(instance))   || instance
```

### 1.1. Field Definitions and Constraints

| Field | Source in RGW Request | Rules |
|---|---|---|
| `tenant` | `Request.Bucket.Tenant` | Optional string. If nil/empty, length is 0 and payload is empty. |
| `bucket` | `Request.Bucket.Id` (fallback `Request.Bucket.Marker`) | Required non-empty string. Never empty. |
| `object_key` | `Request.Object.Name` | Required non-empty string. Raw UTF-8 bytes, no URL decoding. |
| `kind` | Computed version kind | Exactly 1 byte: ASCII `'u'` (`0x75`) or ASCII `'v'` (`0x76`). |
| `instance` | `Request.Object.Instance` | Served object version. If `kind == 'v'`, must be non-empty and not literal `"null"`. If `kind == 'u'`, length must be 0. |

### 1.2. Version Kind Resolution Logic

- If `instance` is non-empty and `instance != "null"`:
  `kind = 'v'`, `instance` is preserved as-is.
- If `instance` is empty (or nil) and `cfg.bucket_modes[bucket] == "unversioned"`:
  `kind = 'u'`, `len(instance) = 0`, empty payload.
- All other cases (e.g. empty instance on versioned bucket, literal `"null"`, missing bucket mode):
  **Skip** tracking (indeterminate or delete-marker/unsupported state).

Embedded NUL (`0x00`) bytes inside text fields (`tenant`, `bucket`, `object_key`, `instance`) are strictly rejected.
Zero bytes occurring as part of the `u32be` length prefixes are valid and expected.

Maximum `canonical_identity` length is bounded by `max_identity_bytes` (hard protocol limit: **4096 bytes**).

---

## 2. Unix Datagram Wire Protocol (`AccessEventV1`)

The sender (C module inside RGW) formats eligible access events into an `AccessEventV1` datagram and transmits it over an `AF_UNIX` datagram socket (`SOCK_DGRAM`) to the Ingress service.

### 2.1. Packet Layout

| Offset | Length (bytes) | Type | Field | Description |
|---:|---:|---|---|---|
| 0 | 4 | ASCII | `magic` | Exactly `"RGWA"` (`0x52, 0x47, 0x57, 0x41`) |
| 4 | 1 | uint8 | `version` | Protocol wire version: `0x01` |
| 5 | 1 | uint8 | `flags` | Reserved flags: must be `0x00` |
| 6 | 2 | uint16be | `reserved` | Reserved zero: must be `0x0000` |
| 8 | 4 | uint32be | `canonical_len` | Unsigned big-endian length `N` of canonical identity |
| 12 | N | bytes | `canonical` | Exact binary canonical identity bytes (12 <= 12 + N <= 4108) |

Total packet size: `12 + N` bytes.
Maximum packet size: `12 + 4096 = 4108 bytes`.

### 2.2. Validation Rules

A receiver MUST strictly validate incoming datagrams:
1. Exact datagram length must equal `12 + N`.
2. Flags and truncation: datagram must not be truncated (`MSG_TRUNC` check).
3. Header validation:
   - `magic == "RGWA"`
   - `version == 0x01`
   - `flags == 0x00`
   - `reserved == 0x0000`
   - `0 < N <= max_identity_bytes` (<= 4096)
4. Canonical payload validation:
   - Must consume exactly `N` bytes without trailing or missing bytes.
   - `tenant_len + bucket_len + key_len + 1 + 4 + instance_len == N`.
   - `bucket_len > 0`, `key_len > 0`.
   - `kind` is `'u'` or `'v'`.
   - If `kind == 'u'`: `instance_len == 0`.
   - If `kind == 'v'`: `instance_len > 0` and `instance != "null"`.
   - Text fields must not contain embedded NUL bytes.

Any packet failing validation MUST be dropped and recorded in observability metrics.

---

## 3. Hash Routing and Storage Keys

### 3.1. DJB32 Hash

The routing hash `h` is computed over the entire binary `canonical_identity`:

```text
h = uint32(5381)
for b in canonical_identity:
    h = uint32(h * 33 + uint32(b))    # 32-bit unsigned overflow modulo 2^32
```

### 3.2. Worker and OMAP Shard Modulo

```text
worker_id = uint64(h) % worker_shard_cnt
omap_id   = uint64(h) % omap_shard_cnt
```

- `worker_shard_cnt` ($W$): Number of in-memory counter/flush worker goroutine pairs (1..256).
- `omap_shard_cnt` ($M$): Number of persisted RADOS OMAP shards (1..4294967296).
- $W$ and $M$ are completely independent; $W$ does not need to equal or divide $M$.

### 3.3. OMAP Key: Compact Base64url

The OMAP key is the standard unpadded Base64url encoding (RFC 4648 §5, `[A-Za-z0-9-_]`) of the `canonical_identity` bytes:

```text
omap_key = Base64url_no_padding(canonical_identity)
```

---

## 4. Persisted Layout and Conventions

### 4.1. Counter Store

- **Pool**: `tiering-cnt`
- **Namespace**: `tiering-v1`
- **OID**: `ingress_<ingress_id>.cnt.shard.<omap_id>`
- **Key**: `Base64url_no_padding(canonical_identity)`
- **Value**: Canonical non-negative ASCII decimal `int64` cumulative total (e.g. `"1"`, `"107"`).
  - Strictly no leading zeros (except `"0"`), no `+`/`-` signs, no whitespace, no trailing NUL.
  - Value range: `0 .. 9223372036854775807` (`INT64_MAX`).

### 4.2. Schedule Store

- **Pool**: `tiering-schedule`
- **Namespace**: `tiering-v1`
- **OID**: `day.<YYYY-MM-DD>.shard.<omap_id>`
  - Date is the UTC date at the moment the counter flush chunk is confirmed committed.
- **Key**: Same `omap_key`.
- **Value**: Exactly one ASCII byte `"1"` (`0x31`).

---

## 5. Golden Test Vectors

### Vector 1: Unversioned Object without Tenant

- **Tenant**: `""`
- **Bucket**: `"my-bucket"`
- **Key**: `"photos/cat.jpg"`
- **Kind**: `'u'`
- **Instance**: `""`

```text
Canonical Len: 40 bytes
Canonical Hex: 00000000000000096d792d6275636b65740000000e70686f746f732f6361742e6a70677500000000
DJB32 Hash:    983394357 (0x3a9d6835)
Worker ID (W=4): 1
OMAP ID (M=1000000): 394357
Base64URL Key: AAAAAAAAAAlteS1idWNrZXQAAAAOcGhvdG9zL2NhdC5qcGd1AAAAAA
Wire Packet Len: 52 bytes
Wire Packet Hex: 52475741010000000000002800000000000000096d792d6275636b65740000000e70686f746f732f6361742e6a70677500000000
```

### Vector 2: Versioned Object with Tenant

- **Tenant**: `"tenant1"`
- **Bucket**: `"data-bucket"`
- **Key**: `"docs/report.pdf"`
- **Kind**: `'v'`
- **Instance**: `"3/L.abcdef1234"`

```text
Canonical Len: 64 bytes
Canonical Hex: 0000000774656e616e74310000000b646174612d6275636b65740000000f646f63732f7265706f72742e706466760000000e332f4c2e61626364656631323334
DJB32 Hash:    2389143425 (0x8e676f81)
Worker ID (W=4): 1
OMAP ID (M=1000000): 143425
Base64URL Key: AAAAB3RlbmFudDEAAAALZGF0YS1idWNrZXQAAAAPZG9jcy9yZXBvcnQucGRmdgAAAA4zL0wuYWJjZGVmMTIzNA
Wire Packet Len: 76 bytes
Wire Packet Hex: 5247574101000000000000400000000774656e616e74310000000b646174612d6275636b65740000000f646f63732f7265706f72742e706466760000000e332f4c2e61626364656631323334
```

### Vector 3: UTF-8 Vietnamese Bucket and Key

- **Tenant**: `""`
- **Bucket**: `"bán-hàng"` (10 UTF-8 bytes)
- **Key**: `"tài-liệu/đồ-thị.png"` (27 UTF-8 bytes)
- **Kind**: `'u'`
- **Instance**: `""`

```text
Canonical Len: 54 bytes
Canonical Hex: 000000000000000a62c3a16e2d68c3a06e670000001b74c3a0692d6c69e1bb87752fc491e1bb932d7468e1bb8b2e706e677500000000
DJB32 Hash:    3211576208 (0xbf6cc390)
Worker ID (W=4): 0
OMAP ID (M=1000000): 576208
Base64URL Key: AAAAAAAAAApiw6FuLWjDoG5nAAAAG3TDoGktbGnhu4d1L8SR4buTLXRo4buLLnBuZ3UAAAAA
Wire Packet Len: 66 bytes
Wire Packet Hex: 524757410100000000000036000000000000000a62c3a16e2d68c3a06e670000001b74c3a0692d6c69e1bb87752fc491e1bb932d7468e1bb8b2e706e677500000000
```

### Vector 4: Distinct Buckets with Same Key (Disjoint Identity Verification)

**Version A**:
- **Tenant**: `""`, **Bucket**: `"bucket-alpha"`, **Key**: `"common.dat"`, **Kind**: `'v'`, **Instance**: `"ver-001"`
- Canonical Len: 46 bytes, DJB32: `3866380228` (`0xe67447c4`), W=4: 0, M=1000000: 380228
- Base64URL Key: `AAAAAAAAAAxidWNrZXQtYWxwaGEAAAAKY29tbW9uLmRhdHYAAAAHdmVyLTAwMQ`

**Version B**:
- **Tenant**: `""`, **Bucket**: `"bucket-beta"`, **Key**: `"common.dat"`, **Kind**: `'v'`, **Instance**: `"ver-002"`
- Canonical Len: 45 bytes, DJB32: `4169258298` (`0xf881d53a`), W=4: 2, M=1000000: 258298
- Base64URL Key: `AAAAAAAAAAtidWNrZXQtYmV0YQAAAApjb21tb24uZGF0dgAAAAd2ZXItMDAy`
