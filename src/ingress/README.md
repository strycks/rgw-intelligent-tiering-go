# RGW Tiering Access Ingress (v3)

This directory contains the implementation of the RGW Tiering Access Ingress pipeline (v3)
according to [PLAN_v3](../../docs/PLANS/ingress/PLAN_v3.md).

> [!NOTE]
> Updated by `docs/PLANS/agent/PLAN_v1.md` (moves to discrete DayIndex/EffectiveNamespace, ParseBucketControl, and filters GET 200/206 + PUT 200).
> Updated by `docs/PLANS/ingress/PLAN_v4.md`: also counts `copy_obj` (destination object) and `complete_multipart`; operations that are not counted and limits are in `src/agent/README.md` §8.

The v3 design completely decouples client S3 request processing from `librados` I/O:
- Eligible successful access requests (GET, PUT, CopyObject destination, CompleteMultipartUpload) emit a single non-blocking `AF_UNIX` datagram (`SOCK_DGRAM`) to a local Ingress daemon.
- The Ingress daemon aggregates access counts in memory per object identity and flushes cumulative totals in batches into dedicated replicated RADOS OMAP pools.
- When an eligible bucket is encountered for the first time, Ingress automatically bootstraps a Bucket Control record via a compound atomic operation in the control pool.

---

## 1. Architecture Overview

```text
[ RGW Process (Ceph Reef v18.2.5) ]
  Successful access (get_obj GET 200/206, put_obj PUT 200, copy_obj PUT 200, complete_multipart POST 200)
     -> Lua postrequest (pcall fail-open boundary)
     -> C native module: record_access(Request, cfg)
        - Placement Gate FIRST: Bucket.PlacementRule.Name == "intelligent-tiering"
        - Filter successful access operations (PLAN_v4 §3); everything else is skipped
        - Extract tenant, bucket instance, bucket name, object name, served instance
        - Normalize null/version: instance "" or "null" -> kind 'u'; version ID -> kind 'v'
        - Format AccessEventV1 wire packet (12-byte header + N-byte payload)
        - Non-blocking sendto(..., MSG_DONTWAIT) over AF_UNIX datagram socket
        - Close socket and return immediately
                                     |
                          AF_UNIX Datagram Socket
                                     |
                                     v
[ Ingress Service Daemon (Go) ]
  Receiver loop (net.ListenUnixgram):
     -> Validate wire header (magic "RGWA", version 0x01 AccessEventV1, length bounds)
     -> Construct storage key K: null -> object_name; version -> object_name || 0xFF || version_id
     -> Compute worker_hash = DJB32(T || "." || B || "." || K)
     -> Dispatch non-blocking to worker[worker_hash % W].events (drops on queue full)
                                     |
  W Independent Worker Pairs (Counter Worker + Flush Worker):
     - Counter Worker i:
         - Aggregates deltas into active[ObjectID] (checked addition preventing overflow)
         - On interval or memory cap: transfers map ownership to flushQueue[i]
         - Allocates a clean active map; no shared mutable state across threads
     - Flush Worker i:
         - Receives frozen batch from flushQueue[i]
         - Resolves Bucket Control from cache (lazy load / auto-bootstrap on cache miss)
         - Groups keys by full counter destination OID: T.B.V.I.S (S = DJB32(K) % M)
         - Chunks keys by batch_max_keys and batch_max_bytes
         - State Machine:
             1. UNREAD -> READ: reads existing totals from Ceph OMAP (absent -> 0)
             2. PREPARED: computes immutable new_total = checked_add(old, delta)
             3. SET_RETRY: writes prepared totals via CREATE_IDEMPOTENT + omap_set2.
                Retries on transient errors with capped exponential backoff.
                NEVER re-reads counter or re-adds delta upon write failure!
             4. SCHEDULE_PENDING: writes hint into schedule pool OID D.T.B.V.S with ASCII "1"
                (D = UTC epoch day frozen at counter commit time)
             5. DONE: releases chunk and batch memory
                                     |
                                     v
[ Dedicated Replicated RADOS OMAP Pools ]
  Pool: tiering-control, namespace: tiering-v1
    OID: <tenant>.<bucket_instance> (Bucket Control: 5 text OMAP fields)
  Pool: tiering-state, namespace: "" (root)
    OID: tiering.mode (global day_seconds record)
  Pool: tiering-cnt, namespace: tiering-v1
    OID: <tenant>.<bucket_instance>.<shard_version>.<ingress_id>.<shard_number>
    Key: K (exact bytes, delimited by raw 0xFF byte)
    Val: ASCII decimal int64 cumulative total
  Pool: tiering-schedule, namespace: tiering-v1
    OID: <epoch_day>.<tenant>.<bucket_instance>.<shard_version>.<shard_number>
    Key: K
    Val: ASCII "1" (0x31)
```

---

## 2. Directory Layout

```text
src/ingress/
  README.md                              Architecture overview, pipeline design, and build instructions
  protocol.md                            Wire protocol v2, key K codec, hashes, and OMAP layout
  lua/
    postrequest.lua                      RGW postrequest adapter with pcall fail-open boundary
    README.md                            C sender module build, test, and installation guide
    native/
      CMakeLists.txt                     CMake build script for C sender and native tests
      access_wire.h / access_wire.c      C library for wire v1 (AccessEventV1) framing, UTF-8 validation, and DJB32
      rgw_tiering_sender.c               Lua C module exporting luaopen_rgw_tiering_sender
    tests/
      native_sender_test.c               Pure C unit tests (golden vectors, UTF-8, FF delimiter checks)
      run.lua                            Lua contract tests (placement gate short-circuit, filters)
      ops_capture.lua                    Operation-matrix capture helper for U-LUA-OPS-01
  service/
    go.mod                               Go module definition (Go 1.18+)
    config.example.json                  Example strict JSON configuration file
    README.md                            Go ingress daemon documentation
    cmd/rgw-tiering-ingress/main.go      Daemon entrypoint, signal handling, and ordered shutdown
    internal/config/                     Configuration loader and ingress ID validator
    protocol/                            Wire v1 (AccessEventV1) decoder, storage key K codec, hashes, and OID builders
    internal/ingest/                     Datagram receiver, process flock, workers, and lifecycle join
    internal/flush/                      Batch state machine, chunking, and retry backoff
    internal/store/                      Store interface, FakeStore, BucketControlCache, and LibradosStore
    internal/observability/              Thread-safe metrics collector and periodic JSON logger
```

---

## 3. Build and Test Commands

### 3.1. C Sender and Native Tests
```sh
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build -DLUA_INCLUDE_DIR=/usr/include/lua5.3
cmake --build /tmp/rgw-tiering-sender-build
ctest --test-dir /tmp/rgw-tiering-sender-build --output-on-failure
```

### 3.2. Go Ingress Service Tests
```sh
cd src/ingress/service
go test -v ./...
go test -race ./...
go vet ./...
```

### 3.3. Build Ingress Binary with librados
```sh
cd src/ingress/service
go build -tags librados -o /tmp/rgw-tiering-ingress ./cmd/rgw-tiering-ingress
```
