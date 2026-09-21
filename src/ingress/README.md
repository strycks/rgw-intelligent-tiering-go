# RGW Tiering Access Ingress (v2)

This directory contains the implementation of the RGW Tiering Access Ingress pipeline (v2),
replacing the v1 direct-librados CAS postrequest architecture.

The v2 design completely decouples the Ceph RGW request serving path from `librados` I/O.
Eligible data `GET` requests send a single non-blocking `AF_UNIX` datagram to a local Ingress daemon,
which aggregates access deltas in memory and flushes cumulative totals in batches into dedicated replicated RADOS OMAP pools.

---

## 1. Architecture Overview

```text
[ RGW Process (Ceph Reef v18.2.5) ]
  Successful GET (get_obj, 200/206)
     -> Lua postrequest (pcall fail-open boundary)
     -> C native module: record_access(Request, cfg)
        - Extracts tenant, bucket, key, instance
        - Resolves version kind ('u' unversioned vs 'v' versioned)
        - Serializes canonical identity & formats AccessEventV1 wire packet
        - Non-blocking sendto(fd, packet, MSG_DONTWAIT) over AF_UNIX
        - Closes socket, returns immediately without waiting for Ingress or RADOS
                                     |
                          AF_UNIX Datagram Socket
                                     |
                                     v
[ Ingress Service Daemon (Go) ]
  Receiver loop (net.ListenUnixgram)
     -> Validates wire header, truncation, and canonical fields
     -> Computes h = DJB32(canonical)
     -> Dispatches event non-blocking to worker[h % W].events (drops on queue full)
                                     |
  W Independent Worker Pairs (Counter + Flush Goroutines):
     - Counter Worker i:
         - Aggregates deltas into active[omap_key]
         - On interval or memory cap, swaps active map into flushQueue[i]
         - Complete transfer of map ownership; no shared mutable state
     - Flush Worker i:
         - Dequeues frozen batch from flushQueue[i]
         - Groups keys by omap_id = h % omap_shard_cnt
         - Chunks keys by batch_max_keys and batch_max_bytes
         - State Machine:
             1. UNREAD -> READ: reads existing totals from Ceph OMAP (absent -> 0)
             2. PREPARED: computes immutable new_total = checked_add(old, delta)
             3. SET_RETRY: writes prepared totals via compound idempotent create + omap_set.
                Retries on retryable errors with capped exponential backoff.
                NEVER re-reads or re-adds delta upon write failure!
             4. SCHEDULE_PENDING: upserts keys into day.YYYY-MM-DD.shard.<omap_id>
                with ASCII "1" (frozen at counter commit time)
             5. DONE: releases chunk memory and batch
                                     |
                                     v
[ Dedicated Replicated RADOS OMAP Pools ]
  Pool: tiering-cnt, namespace: tiering-v1
    OID: ingress_<ingress_id>.cnt.shard.<omap_id>
    Key: Base64url_no_padding(canonical)
    Val: ASCII decimal int64 cumulative total
  Pool: tiering-schedule, namespace: tiering-v1
    OID: day.<YYYY-MM-DD>.shard.<omap_id>
    Key: Base64url_no_padding(canonical)
    Val: ASCII "1" (0x31)
```

---

## 2. Directory Layout

```text
src/ingress/
  README.md                              Pipeline overview, contracts, and runbook
  protocol.md                            Wire protocol, canonical identity, and test vectors
  lua/
    postrequest.lua                      RGW postrequest adapter with fail-open boundary
    README.md                            C sender build, test, and installation guide
    native/
      CMakeLists.txt                     CMake build script for C sender and tests
      access_wire.h / access_wire.c      Pure C wire formatting, parsing, DJB32, Base64url
      rgw_tiering_sender.c               Lua C module exporting luaopen_rgw_tiering_sender
    tests/
      native_sender_test.c               Pure C unit tests (golden vectors, socket roundtrip)
      run.lua                            Lua contract tests for request adapter and filters
  service/
    go.mod                               Go module definition (Go 1.18+)
    config.example.json                  Example strict JSON configuration file
    README.md                            Go service documentation
    cmd/rgw-tiering-ingress/main.go      Main daemon entrypoint, CLI, and signal handling
    internal/config/                     Strict JSON configuration loader and ID validator
    internal/protocol/                   Datagram decoding, identity parsing, and routing
    internal/ingest/                     Receiver, process lock, stale socket cleaner, workers
    internal/flush/                      Batch state machine, chunking, retry backoff
    internal/store/                      Store interface, FakeStore, and LibradosStore (cgo)
    internal/observability/              Thread-safe metrics and periodic logging
```

---

## 3. Build and Test Commands

### 3.1. C Sender and Native Tests

To build and run the pure C sender tests (no Ceph cluster or Lua headers required):

```sh
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build
cmake --build /tmp/rgw-tiering-sender-build
ctest --test-dir /tmp/rgw-tiering-sender-build --output-on-failure
```

To build `rgw_tiering_sender.so` for RGW (requires matching Lua headers):

```sh
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build \
  -DLUA_INCLUDE_DIR=/usr/include/lua5.3
cmake --build /tmp/rgw-tiering-sender-build
```

### 3.2. Go Ingress Service

Pure Go unit tests with race detection (runs without Ceph or librados headers):

```sh
cd src/ingress/service
go test -v ./...
go test -v -race ./...
go vet ./...
```

Production build (requires Ceph `librados` C headers and development library):

```sh
cd src/ingress/service
go build -tags librados -o /tmp/rgw-tiering-ingress ./cmd/rgw-tiering-ingress
```

---

## 4. Persisted Contracts and Storage Layout

| Resource | Scope / Naming | Format |
|---|---|---|
| Ingress Node ID | Read from `ingress_id_file` (e.g. `/etc/rgw-tiering/ingress-id`) | ASCII decimal integer `1..4294967295` |
| Counter Pool | `tiering-cnt` | Replicated RADOS pool |
| Schedule Pool | `tiering-schedule` | Replicated RADOS pool |
| Namespace | `tiering-v1` | Fixed RADOS namespace |
| Counter OID | `ingress_<id>.cnt.shard.<m>` | `m = DJB32(canonical) % omap_shard_cnt` |
| Counter Key | `Base64url_no_padding(canonical)` | Compact unpadded Base64url (RFC 4648 §5) |
| Counter Val | Decimal `int64` cumulative total | Non-negative ASCII string without leading zeros (e.g. `"107"`) |
| Schedule OID | `day.<YYYY-MM-DD>.shard.<m>` | Current UTC date at confirmed counter flush |
| Schedule Key | Same `omap_key` | Same encoded identity |
| Schedule Val | ASCII `"1"` (`0x31`) | Exactly one byte |

---

## 5. Consumer Contract (Future CounterReader)

The Ingress service does NOT evaluate tiering policies or transition objects.
A future Scheduler / CounterReader calculates the global cumulative access count for an object identity across all ingress instances:

```text
total(identity) = sum(read ingress_i.cnt.shard.m[encoded_identity] for i in S)
```

Where:
- `S`: Operator-configured set of ingress node IDs (including retired nodes whose data is retained).
- `m = DJB32(canonical) % omap_shard_cnt`.
- If an identity is absent from an ingress OMAP shard, its contribution is `0`.
- If reading a source encounters a store error, the aggregation is considered unavailable (errors are never treated as zero).

---

## 6. Durability Scope and Limitations

1. **Crash Loss**: Ingress does not implement a Write-Ahead Log (WAL). Unflushed deltas held in RAM or queued datagrams may be lost if the daemon crashes or is forcibly killed (`SIGKILL`). The committed values in Ceph OMAP remain monotonic and become the baseline for subsequent batches.
2. **Single Writer Guarantee**: Each `ingress_id` MUST be uniquely allocated to a single active node/service instance within the cluster scope. The daemon enforces an exclusive non-blocking `flock` locally, but distributed fencing relies on operator configuration.
3. **Fail-Open**: RGW request processing never blocks on Ingress service responsiveness or Ceph RADOS latency. If the datagram buffer is full or the socket is closed, events are dropped with metric accounting.
