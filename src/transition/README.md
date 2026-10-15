# Ceph RGW Intelligent Tiering Transition Daemon (`rgw-tier-transitiond`)

<!-- Spec: docs/PLANS/transition-nopostcheck/FIX_v2.md §3.3, §4.2 -->

`rgw-tier-transitiond` is a dedicated transition daemon for Ceph Object Gateway (RGW) Reef v18.2.5 (commit `a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1`). It serves as the native transition execution engine for the upcoming Intelligent Tiering Scheduler and Worker services.

## Architecture and Scope

The transition daemon decouples external scheduling policy from internal Ceph RGW storage abstraction layers (SAL):
- **Wire Protocol v1**: Framing with a 12-byte header (`!4sBBHI`) followed by length-prefixed binary fields. Raw object keys ($K$) are transmitted verbatim without JSON encoding or string transformations.
- **PURE C++ Core**: Decoupled modules (`protocol`, `config`, `inflight`, `bounded_queue`, `classify`, `socket_io`, `metrics`, `json_line`, `log_sink`, `signals`) compiled and tested standalone across Standard, ASan/UBSan, and TSan profiles without Ceph dependencies.
- **Ceph SAL Backend & Cache Bypass**: Integrated via CMake injection (`InjectIntoCeph.cmake`) without modifying upstream Ceph source. Reuses RGW's internal native transition path (`RGWRados::transition_obj`) while strictly bypassing RGW in-memory cache (`rgw_cache_enabled = false`) to eliminate stale cache reads.
- **Deterministic Signal Masking**: Blocks `SIGHUP`, `SIGINT`, and `SIGTERM` before spawning any threads (`LogSink` writer or worker pool). The main thread processes lifecycle signals sequentially via `sigwait`, ensuring clean drain without thread corruption. `SIGPIPE` is explicitly ignored (`SIG_IGN`).
- **Ring Buffer Logging (`LogSink`)**: Pre-allocates a fixed ring buffer (`slots_`). Enqueue does not allocate under the mutex; long records allocate outside the mutex before enqueue. Non-blocking `poll()` handles downstream pipe backpressure.
- **Go Client & CLI**: Pure Go standard-library implementation (no cgo, no `go-ceph`) including `protocol`, `client`, `rgw-tier-transition-cli`, and `rgw-tier-transition-ramp`.

### Lifecycle and State Fencing

State management and fencing in the daemon:
1. **Discovery**:
   - Locates exact versioned bucket index entry.
   - For non-current null versions, returns `DISCOVERED` with snapshot populated solely from the index entry without reading the object head, leaving `ID_TAG_REAL` and `IS_CURRENT` unset (`false`).
   - For all other entries, reads the head via `lookup_head()`. If head miss occurs while index entry exists, returns `UNKNOWN` to request revalidation (note: `pre_head_missing` is a TRANSITION pre-check decision; DISCOVER does not emit pre-check decisions). If index confirms entry gone, returns `NOT_FOUND`.
2. **Pre-check**:
   - Validates target storage class and bucket placement; returns `INVALID_REQUEST` if invalid.
   - Non-current null versions are rejected with `UNSUPPORTED` (`pre_null_noncurrent`) for all TRANSITION requests (even if the index is already at target) because Ceph Reef's native transition cannot address a non-current null head.
   - Reads head via `lookup_head()` (re-listing exactly once if head is missing to distinguish `EntryGone` from `HeadMissing`).
   - If head generation differs from expected, returns `STALE` (`pre_head_generation_mismatch`).
   - `ALREADY_IN_TARGET` (`pre_already_in_target`): Only returned after verifying that both index entry and head state match expected generation and reside in the target storage class.
   - If index and head storage class disagree, returns `UNKNOWN` (`pre_index_head_class_mismatch`).
3. **Execution**: Invokes native `SAL Object::transition` with observed mtime and passing `olh_epoch` to the native call (the daemon itself does not compare epoch).
4. **Classification by Return Code**: Classifies the native return code only, without re-reading the index or the head; the decision table (`rc_*`) is in `protocol.md` §3.3. `r == 0` counts as publication only because the daemon links Ceph patch 0001 (`transition_obj()` returns `-ECANCELED` when the final publication loses the ID-tag compare); patch 0002 makes the link fail without it.
5. **In-Flight Guard**: Ensures per-object mutual exclusion within the daemon instance, returning `BUSY` on concurrent overlapping requests for the same object identity.

---

## Directory Structure

```text
src/transition/
├── CMakeLists.txt              # Standalone CMake for pure C++ modules and unit tests
├── README.md                   # System documentation and operational procedures
├── protocol.md                 # Protocol v1 specification and golden test vectors
├── config.example.json         # Production-like configuration reference
├── config.vstart.json          # Working configuration for vstart development clusters
├── cmake/
│   └── InjectIntoCeph.cmake    # CMake injection module for Ceph Reef build tree
├── daemon/
│   ├── protocol.h / .cc        # Protocol v1 wire codec, UTF-8 validator, key splitting
│   ├── config.h / .cc          # Strict flat-JSON configuration parser (22 keys)
│   ├── inflight.h / .cc        # Thread-safe in-flight key registry with RAII guards
│   ├── bounded_queue.h         # Blocking bounded queue for worker thread pool
│   ├── classify.h / .cc        # Error mapping and native transition return code classification
│   ├── socket_io.h / .cc       # Deadline-bounded socket I/O, timeouts, inode cleanup
│   ├── log_sink.h / .cc        # Best-effort bounded asynchronous JSON log sink
│   ├── metrics.h / .cc         # Lock-free atomic operational counters
│   ├── json_line.h / .cc       # JSON escaping and line serialization helpers
│   ├── stop_signal.h           # Interruptible wait primitive for background threads
│   ├── test_hooks.h / .cc      # Deterministic race pause hooks (compiled out in prod)
│   ├── sal_backend.h / .cc     # Ceph SAL driver integration and native transitions
│   └── main.cc                 # Daemon entry point, signal masking, connection loop
├── tests/
│   ├── test_main.h             # Minimalist unit test macro framework
│   ├── protocol_test.cc        # Golden vector V1–V4 and wire encoding tests
│   ├── config_test.cc          # Configuration parser validation test suite
│   ├── inflight_test.cc        # In-flight set concurrency and RAII guard tests
│   ├── bounded_queue_test.cc   # Bounded queue blocking and drain tests
│   ├── classify_test.cc        # Outcome classification priority table tests (including 3b, 3c, 4b)
│   ├── socket_io_test.cc       # Deadline-bounded socket read/write exact and timeout tests
│   ├── log_sink_test.cc        # Bounded asynchronous log sink concurrency tests
│   ├── metrics_test.cc         # Metrics formatting and atomic counter tests
│   ├── json_line_test.cc       # Concurrent line serialization and stress tests
│   ├── stop_signal_test.cc     # StopSignal interruptible wait tests
│   ├── test_hooks_test.cc      # Test hooks synchronization tests
│   └── integration/            # Multi-suite integration test harness (run.sh, lib.sh, cases/)
├── client/
│   ├── go.mod                  # Go 1.24 module definition (no cgo)
│   ├── protocol/               # Go implementation of Protocol v1
│   ├── client/                 # Go client library with context deadlines and cancellation
│   ├── cmd/
│   │   ├── rgw-tier-transition-cli/   # Administrative CLI tool
│   │   └── rgw-tier-transition-ramp/  # Concurrency benchmark tool (input.go, runner.go)
└── container/
    ├── Dockerfile              # Minimal non-root Ubuntu 22.04 runtime container
    └── prepare-artifact.sh     # Strips and bundles daemon binary and Ceph shared libs
```

---

## Configuration

The daemon accepts a single argument: `--config <path>`. All configuration parameters are loaded strictly from the JSON configuration file. Refer to [`config.example.json`](config.example.json) for a production-like reference and [`config.vstart.json`](config.vstart.json) for local vstart clusters.

The 22 keys listed below are required; the keys under *Optional keys* may be omitted. Unexpected or duplicate keys, or a missing required key, trigger immediate validation failure:
1. `socket_path`: Absolute path to `AF_UNIX` domain socket (max 107 bytes).
2. `socket_mode`: Octal permission string (4 digits, e.g. `"0660"`; world-writable modes are rejected).
3. `lock_path`: Absolute path to instance lock file (flock acquired at startup).
4. `worker_threads`: Number of worker execution threads (1..256).
5. `accept_queue_capacity`: Capacity of the bounded connection queue (1..4096).
6. `request_read_timeout_ms`: Socket read timeout for receiving the full request frame (12-byte header plus payload), measured from when a worker thread begins processing the connection after dequeue (100..600000 ms). It does not include time spent waiting in the accept queue. Object payload size does not affect this timeout.
7. `response_write_timeout_ms`: Socket write timeout for transmitting the full response frame, measured from when response transmission starts (100..600000 ms). It does not include native transition execution time.
8. `shutdown_grace_ms`: Maximum grace duration to wait for in-flight transitions during graceful shutdown (1000..3600000 ms). Should be configured larger than the expected transition duration of the largest object.
9. `metrics_interval_ms`: Periodic metrics reporting interval (1000..3600000 ms).
10. `allowed_placement_ids`: Array of allowed bucket placement rule IDs (must not be empty, no duplicates).
11. `allowed_storage_classes`: Array of allowed destination storage classes (must not be empty, no duplicates).
12. `ceph_cluster`: Ceph cluster name (e.g. `"ceph"`).
13. `ceph_conf`: Path to Ceph configuration file.
14. `ceph_identity`: CephX client identity (e.g. `"client.rgw-tier-transition"`).
15. `keyring_path`: Path to CephX keyring file.
16. `admin_socket_path`: Path for Ceph admin socket.
17. `debug_rgw`: Ceph RGW debug log level string (e.g. `"1/5"` or `"20"`, 0..20).
18. `rgw_realm`: Multi-site realm name (optional string, empty if not configured).
19. `rgw_zonegroup`: Multi-site zonegroup name (optional string, empty if not configured).
20. `rgw_zone`: Multi-site zone name (optional string, empty if not configured).
21. `rados_osd_op_timeout_seconds`: Timeout for RADOS OSD operations in seconds (`0` disables timeout and explicitly overrides any value from `ceph.conf` or monitor configuration; logs `effective ceph config` to stderr).
22. `rados_mon_op_timeout_seconds`: Timeout for RADOS MON operations in seconds (`0` disables timeout and explicitly overrides any value from `ceph.conf` or monitor configuration; logs `effective ceph config` to stderr).

Optional keys (the default applies when the key is absent):

- `index_lookup` (string, default `"point"`): `"point"` resolves the DISCOVER and TRANSITION pre-check index entry with one OMAP point read and falls back to ordered listing when the result is not conclusive; `"list"` uses ordered listing only (previous behaviour, kill switch). Errors: `key 'index_lookup' must be a string`; `invalid index_lookup: must be "point" or "list"`. Mode `"point"` requires the RADOS store driver; otherwise startup fails with `index_lookup "point" requires the RADOS store driver`.
- `log_discover` (boolean, default `false`): emit one `discover` log line per DISCOVER request. Error: `key 'log_discover' must be a boolean`.

---

## Index Point Lookup

DISCOVER and the TRANSITION pre-check locate the bucket index entry with `find_entry`:

1. `index_lookup: list`: ordered listing (`find_exact_entry`) only.
2. `index_lookup: point`: if the bucket index layout is not `Normal`, fall back without reading. Otherwise build the OMAP keys of the object (one key for a non-empty instance; the plain, null-data and null-delete-marker keys for an empty instance), select the shard with `RGWRados::BucketShard::init` using the bucket info read by the same request, and read the keys with one `omap_get_vals_by_keys`.
3. A clean entry (matching name and instance, no pending operation, `exists` or a delete marker) is used directly, and a clean delete marker returns `NOT_FOUND`. Every other result falls back to ordered listing exactly once, without retry or sleep. An absent key never returns `NOT_FOUND` directly.

The re-list after a head miss still uses ordered listing.

| `lookup` value | Meaning |
|---|---|
| `none` | Request ended before the index lookup |
| `point` | Clean entry from the point read was used |
| `point_not_found` | Clean delete marker from the point read, `NOT_FOUND` |
| `fallback_absent` | Required key absent, then listing |
| `fallback_pending` | Pending operation, or `!exists` without delete marker, then listing |
| `fallback_mismatch` | Decode failure or key/instance mismatch, then listing |
| `fallback_error` | Shard read error or non-`Normal` index layout, then listing |
| `list` | `index_lookup: list`, listing only |

The point read depends on the internal cls_rgw OMAP key encoding of Ceph Reef v18.2.5 (`cls_rgw.cc`), which is not a stable contract. Any other Ceph version must be re-validated with the LK cases before use. `index_lookup: list` restores the previous listing-only behaviour.

---

## Observability & Logging

- **Best-Effort Asynchronous LogSink**: stdout JSON lines are queued into a bounded in-memory buffer (`LogSink`, capacity 4096 records) drained by a dedicated writer thread. Ring buffer is pre-allocated; enqueue does not allocate under the mutex; long records allocate outside the mutex before enqueue. Producers never block on downstream consumers; if the queue fills under heavy load or due to a stopped downstream consumer, incoming log records are safely dropped and counted.
- **Metrics**: Emitted periodically to stdout as structured JSON lines (`event: "metrics"`). Fields strictly match `metrics.cc`:
  - `ready` (boolean readiness indicator)
  - `connections_accepted`, `requests_truncated`, `requests_invalid`, `response_write_failures`, `overloaded`, `shutting_down_replies`
  - `discover_total`, `transition_total`
  - `outcome_*` counters: `outcome_discovered`, `outcome_completed`, `outcome_already_in_target`, `outcome_stale`, `outcome_not_found`, `outcome_busy`, `outcome_retryable`, `outcome_unknown`, `outcome_invalid_request`, `outcome_unsupported`, `outcome_internal_error`
  - `completed_bytes`, `transition_duration_us_sum`, `transition_duration_us_max`
  - `inflight`, `queue_depth`, `busy_workers`
  - `log_records_dropped` (JSON log records discarded due to a full sink queue or allocation limits)
  - `log_write_errors` (write failures encountered when writing to stdout fd)
  - `requests_timed_out` (incoming requests where the client exceeded `request_read_timeout_ms`)
  - `lookup_point`, `lookup_point_not_found`, `lookup_fallback_absent`, `lookup_fallback_pending`, `lookup_fallback_mismatch`, `lookup_fallback_error`, `lookup_list` (index lookups of DISCOVER and TRANSITION pre-check, by path)
  - `index_lookup_us_sum`, `index_lookup_us_max` (duration of the whole index lookup, including any fallback listing)
  - `transition_precheck_us_sum`, `transition_precheck_us_max`, `transition_copy_us_sum`, `transition_copy_us_max` (TRANSITION phase durations; a phase that was not reached is not added)
  *(Note: The Ceph admin socket exposes only standard Ceph/RGW internal counters, not daemon-level operational metrics).*
- **Response Ordering**: For every TRANSITION request, the binary response frame is fully transmitted over the socket *before* emitting the transition log record to the log sink.
- **Transition Log Fields**: each `transition` log line ends with `lookup`, `lookup_us`, `precheck_us`, `copy_us`. `precheck_us` runs from request start until just before the test-only `before_native_transition` hook (a no-op outside the testhooks binary), or until an early return; `copy_us` covers the native transition call; phases that were not reached are `0`.
- **Discover Log**: with `log_discover: true`, each DISCOVER request emits `{"event":"discover","job_id":"..","outcome":"..","error_code":N,"duration_us":N,"lookup":"..","lookup_us":N}` after the response is written. Disabled by default.
- **Shutdown Watchdog**: On SIGTERM/SIGINT, an unblockable watchdog thread terminates the process via `_Exit(3)` after `shutdown_grace_ms + 10s` if worker draining or Ceph SAL teardown hangs.

---

## Build & Test Instructions

### 1. Standalone Pure C++ Unit Tests (Host / CI)

Requires CMake 3.18+, GCC/Clang with C++20 support. Three build profiles are supported:

- **Standard Debug Profile (13 unit tests)**:
  Includes all pure unit tests and custom-allocator fault injection (`log_sink_alloc_test`):
  ```bash
  cmake -S src/transition -B build -DCMAKE_BUILD_TYPE=Debug
  cmake --build build -j$(nproc)
  ctest --test-dir build --output-on-failure
  ```

- **AddressSanitizer / UndefinedBehaviorSanitizer Profile (12 unit tests)**:
  Detects memory corruption, buffer overflows, and undefined behavior:
  ```bash
  cmake -S src/transition -B build-asan -DCMAKE_BUILD_TYPE=Debug -DTRANSITIOND_SANITIZE=ON
  cmake --build build-asan -j$(nproc)
  ctest --test-dir build-asan --output-on-failure
  ```

- **ThreadSanitizer (TSan) Profile (12 unit tests)**:
  Detects data races and thread synchronization flaws. Automatically includes `daemon/tsan_undef.h` to work around GCC 11 / Ubuntu 22.04 `pthread_cond_clockwait` interceptor incompatibility:
  ```bash
  cmake -S src/transition -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DTRANSITIOND_TSAN=ON
  cmake --build build-tsan -j$(nproc)
  ctest --test-dir build-tsan --output-on-failure
  ```

### 2. Integration Test Harness (`src/transition/tests/integration/`)

Test harness supporting deterministic dispatching, per-case subshell isolation, strict resource tracking, and trap cleanup:

- **Test Cluster Environment**: Single-OSD BlueStore vstart cluster file-backed on `/scratch` (filesystem label `tier-scratch`), deployed via `src/transition/tests/integration/vstart_bluestore.sh`. Cluster data, sockets, logs, and Ceph configuration reside under `/scratch/vstart`.
- **Registry & Test Selection**: Test cases are listed in exact dependency order in `registry.txt` (61 cases per FIX_v4 §7: C1, C2, G1, F01–F15, F16, F18–F21, N1, N1t, N2–N7, A1–A3, R0–R6, R2x, R3x, T1, L1–L3, S1, H8a, H8b, SP1–SP4, X01–X06). Note: `F17` maps to `T1`.
- **Exit Codes**:
  - `0`: All executed test cases passed (`PASS`).
  - `1`: One or more cases failed (`FAIL` or `ERROR`), fatal execution error, or runner aborted by signal (`SIGINT`/`SIGTERM`).
  - `2`: Bad invocation arguments, invalid case ID, missing `IT_SOURCE_REV`, or environment validation failure.
  - `3`: No failures or errors, but one or more cases were `INCONCLUSIVE` or `NOT_RUN`.
- **Environment Controls**:
  - `RUN_ID`: Unique run identifier (defaults to `$(date -u +%Y%m%d_%H%M%S)_$RANDOM`).
  - `IT_WS`: Integration workspace directory containing sockets, logs, and evidence (`$IT_WS/evidence/$RUN_ID`).
  - `IT_CLEANUP`: Cleanup mode for S3 buckets created during test runs: `pass` (delete only buckets for PASS cases, preserving FAIL/ERROR buckets for post-mortem, default), `always` (delete all created buckets), `never` (leave all buckets).
  - `IT_CASE_TIMEOUT_S`: Per-case execution timeout in seconds (default 3600s).
  - `IT_SELFTEST`: Run harness in standalone self-test mode without Ceph or AWS CLI (`IT_SELFTEST=1`).
  - `HELPER_BIN`: Path to `rgw-tier-helper-smoke` binary (required for H8b).
- **Run all registry test cases**:
  ```bash
  src/transition/tests/integration/run.sh
  ```
- **Run specific test cases**:
  ```bash
  src/transition/tests/integration/run.sh H8a H8b L1 T1
  ```
- **List available test cases from registry**:
  ```bash
  src/transition/tests/integration/run.sh --list
  ```
- **Run standalone harness self-test (21 assertions, no Ceph cluster required)**:
  ```bash
  src/transition/tests/integration/selftest.sh
  ```
- **Generate Markdown Summary Report**:
  ```bash
  src/transition/tests/integration/report.sh "$IT_WS/evidence/$RUN_ID" > report.md
  ```
- **Evidence Packaging**: Every run records per-case runtime state under `$IT_WS/run/$RUN_ID/cases/<CASE_ID>/` and evidence under `$IT_WS/evidence/$RUN_ID/<CASE_ID>/`. Daemon restarts produce separate invocation directories under `$IT_WS/evidence/$RUN_ID/<CASE_ID>/daemon/<NN>-<label>/`. The entire run is packaged into a tarball and archived for validation review.

### 3. Ceph Injection Build (`build-host`)

rgw-tier-transitiond builds only in a separate Ceph tree with `ceph-patches/0001` and `0002` applied, following
[`ceph-patches/README.md`](ceph-patches/README.md). Linking against the shared unpatched build tree fails by design.
On build-host the patched tree is `/work/rgw-tier-helper-patched/`; its build directory injects the transition
source from `/work/rgw-tier-helper-patched/transition`.

```bash
# On build-host, after syncing src/transition/ into /work/rgw-tier-helper-patched/transition/:
cd /work/rgw-tier-helper-patched/ceph-build
ninja rgw-tier-transitiond
```

Binary location: `$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-transitiond`, where `$CEPH_BUILD` is the patched build
directory. `src/bench/container/build-images.sh` defaults to the shared unpatched tree; pass
`--ceph-build /work/rgw-tier-helper-patched/ceph-build`.

Verification check:
```bash
nm -C "$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-transitiond" | grep -E 'RGWRados::transition_obj|RadosObject::transition'
ldd "$CEPH_BUILD/rgw-tier-transitiond/rgw-tier-transitiond"
```

#### Test-Hooks Target (`rgw-tier-transitiond-testhooks`)

For deterministic race tests, an auxiliary target `rgw-tier-transitiond-testhooks` is defined with `TRANSITIOND_TEST_HOOKS=1`. It is excluded from the default build (`EXCLUDE_FROM_ALL`), must only be built explicitly for race verification, and is rejected by packaging scripts.

### 4. Go Client & Tools

Build binaries to a directory outside the repository tree:

```bash
cd src/transition/client
go test -v -race ./...
go vet ./...
go build -o /tmp/rgw-tier-transition-cli ./cmd/rgw-tier-transition-cli
go build -o /tmp/rgw-tier-transition-ramp ./cmd/rgw-tier-transition-ramp
```

---

## Container Deployment

### 1. Package Artifacts

From the repository root on `build-host`:
```bash
src/transition/container/prepare-artifact.sh /work/rgw-tier-helper/ceph-build
```

### 2. Build Container Image

```bash
docker build -t rgw-tier-transitiond:reef-18.2.5-$(git rev-parse --short HEAD) -f src/transition/container/Dockerfile src/transition/container/
```

### 3. Host Layout and Run Procedure

For production/prototype host deployment:
```text
/opt/rgw-tiering/transition/config.json                                (ro)
/opt/rgw-tiering/transition/ceph.conf                                  (ro)
/opt/rgw-tiering/transition/ceph.client.rgw-tier-transition.keyring    (ro, readable by UID 10001)
/run/rgw-tiering/                                                      (rw, owned by UID 10001)
```

Launch container:
```bash
docker run -d --name rgw-tier-transitiond \
  --network host --read-only --tmpfs /tmp \
  --stop-timeout 90 --restart unless-stopped \
  -v /opt/rgw-tiering/transition:/opt/rgw-tiering/transition:ro \
  -v /run/rgw-tiering:/run/rgw-tiering \
  rgw-tier-transitiond:reef-18.2.5-$(git rev-parse --short HEAD)
```

---

## CLI & Ramp Tool Usage

### `rgw-tier-transition-cli`

Discover current object metadata:
```bash
rgw-tier-transition-cli \
  --socket /run/rgw-tiering/transition.sock \
  --op discover \
  --bucket my-bucket \
  --bucket-id 01234567-89ab-cdef-0123-456789abcdef.1234.1 \
  --object my-object
```

Perform transition:
```bash
rgw-tier-transition-cli \
  --socket /run/rgw-tiering/transition.sock \
  --op transition \
  --bucket my-bucket \
  --bucket-id 01234567-89ab-cdef-0123-456789abcdef.1234.1 \
  --object my-object \
  --target COLD \
  --expected-mtime-ns 1711234567000000000
```

Exit codes:
- `0`: `DISCOVERED`, `COMPLETED`, `ALREADY_IN_TARGET`
- `2`: `STALE` (mtime mismatch; caller must refresh state)
- `3`: `NOT_FOUND`
- `4`: Ceph or logic error (`UNSUPPORTED`, `INVALID_REQUEST`, `UNKNOWN`, etc.)
- `5`: Transport or connection error

JSON output fields:
`outcome`, `error_code`, `mtime_ns` (string), `olh_epoch`, `size`, `storage_class`, `duration_us`, `message`, `snapshot_flags`, `snapshot_present`, `id_tag_real`, `is_current`, `job_id`.

### `rgw-tier-transition-ramp`

Concurrency benchmark tool reading target objects from a JSON Lines input file:
```bash
rgw-tier-transition-ramp \
  --socket /run/rgw-tiering/transition.sock \
  --input objects.jsonl \
  --concurrency 16 \
  --discover-first \
  --summary-json /tmp/ramp-summary.json
```

- **Input Line Limit**: Max 1 MiB per line.
- **Input Schema**: Each line must contain `tenant`, `bucket`, `bucket_id`, `object`, `version_id`, `target`. Unknown fields or extra tokens are rejected.
- **Exit codes**:
  - `0`: Workload completed.
  - `1`: File I/O error or summary write failure.
  - `2`: Invalid command flags or input validation failure.

#### Metric Definitions

- `items_total`: Total valid input items (each item produces exactly one final result).
- `items_by_final`: Counts of items grouped by terminal final result.
- `discover_attempts` / `transition_attempts`: Total requests sent over the wire, including transport failures.
- `transition_attempts_by_outcome`: Counts of wire responses received per outcome.
- `transport_errors`: Transport failure counts by phase (`discover`, `transition`).
- `completed_objects_per_sec`: `items_by_final[COMPLETED] / elapsed_seconds`.
- `finished_items_per_sec`: `items_total / elapsed_seconds`.
- `transition_attempts_per_sec`: `transition_attempts / elapsed_seconds`.
- `completed_logical_bytes`: Sum of `resp.Size` for items whose final outcome is `COMPLETED` (logical object size, not physical OSD I/O).
- `completed_logical_mib_per_sec`: `completed_logical_bytes / 2^20 / elapsed_seconds`.
- `transition_attempt_latency_p50/p95/p99`: Nearest-rank percentiles computed over transition attempts that received a response.
- `item_latency_p50/p95/p99`: Total item processing latency (from worker dispatch through discover, retries, and backoff to final outcome).
- `completed_item_latency_p50/p95/p99`: Total item processing latency restricted to items with final outcome `COMPLETED`.

---

## Measured Performance and Validation Results

*(See `docs/PLANS/transition/VALIDATION_v2.md` for full FIX_v2 validation evidence and harness results).*

### 1. Concurrency Ramp Benchmark
Historical measurements conducted on `build-host` using `rgw-tier-transition-ramp` with `--discover-first` across 64 KiB objects on a single-OSD Reef v18.2.5 cluster (historical baseline; current integration suite executes on BlueStore over `/scratch`):

| Concurrency / Workers | Objects/sec | Throughput | p50 (ms) | p95 (ms) | p99 (ms) | Daemon RSS (KiB) | Slow Ops | Outcomes |
|---|---|---|---|---|---|---|---|---|
| **2** | 296.35 | 18.52 MB/sec | 4.87 | 6.52 | 7.32 | 114,120 | None | 64/64 COMPLETED |
| **4** | 359.99 | 22.50 MB/sec | 7.98 | 10.44 | 14.90 | 113,360 | None | 64/64 COMPLETED |
| **8** | 469.49 | 29.34 MB/sec | 12.39 | 14.01 | 14.87 | 114,020 | None | 64/64 COMPLETED |
| **16** | 529.16 | 33.07 MB/sec | 20.57 | 24.64 | 27.66 | 114,592 | None | 64/64 COMPLETED |
| **32** | 444.54 | 27.78 MB/sec | 50.65 | 57.47 | 58.79 | 115,700 | None | 64/64 COMPLETED |

Key observations:
- Throughput and rate scaled from 2 to 16 workers, peaking at 529.16 objects/sec (33.07 MB/sec).
- Throughput dropped at concurrency 32; cause not isolated (no queue/resource metrics captured).
- RSS stayed within ~113–115 MiB during this short ramp; this does not prove absence of leaks.

### 2. Functional Matrix (§21.4) Verification Summary

1. **Unversioned DISCOVER**: `DISCOVERED`, class `STANDARD`.
2. **Unversioned TRANSITION to COLD**: `COMPLETED`, MD5 verified, mtime preserved.
3. **Repeat TRANSITION**: `ALREADY_IN_TARGET` returned after head verification without duplicate tail copying.
4. **Expected mtime mismatch on overwritten object**: `STALE` (-125) returned, current object preserved untouched.
5. **Cold-to-Standard promotion**: `COMPLETED`, storage class transitioned back to `STANDARD`.
6. **Versioned bucket (non-current version)**: `COMPLETED`, targeted version updated while current version remained untouched.
7. **Suspended bucket (null version current)**: `COMPLETED`, null instance transitioned.
8. **Suspended bucket (shadowed non-current null version)**: `UNSUPPORTED` (`pre_null_noncurrent`) returned due to Reef OLH follow limitations.
9. **Current DeleteMarker**:
   - Suspended bucket with null delete marker: `NOT_FOUND` (`pre_entry_not_found`).
   - Versioned bucket with delete marker with ID: DISCOVER returns `DISCOVERED` (`is_current=false`); TRANSITION returns `UNSUPPORTED` (`pre_null_noncurrent`).
10. **Deleted version**: `NOT_FOUND` returned.
11. **Non-existent bucket ID**: `NOT_FOUND` returned immediately (`pre_bucket_not_found`).
12. **Target storage class not in allowlist**: `INVALID_REQUEST` rejected by daemon before touching SAL (`pre_target_not_allowed`).
13. **Bucket placement not in allowlist**: `INVALID_REQUEST` rejected (`pre_placement_not_allowed`).
14. **0-byte object**: `COMPLETED` cleanly without errors.
15. **Prefix siblings (1500+ objects)**: Exact discovery on `a` and `a-0001` with early listing termination; `NOT_FOUND` on non-existent `a-9999x`.
16. **Concurrent transition on same object**: In-flight guard accepted one request (`COMPLETED`) and rejected second with `BUSY`.
17. **Client timeout retry (T1)**: Returned `BUSY` while previous operation was running, then `ALREADY_IN_TARGET` upon completion.
18. **Accept queue overload**: Successfully rejected excess connections with `OVERLOADED` when queue capacity was exceeded.
19. **Graceful shutdown (SIGTERM)**: Active transition completed cleanly within grace period, emitting `shutdown_clean` and removing socket inode.
20. **Forced shutdown (SIGTERM with short grace)**: Grace timeout expired while copying large object, emitting `shutdown_forced` with inflight count; subsequent retry safely completed transition.
21. **Single-instance locking**: Second daemon instance with identical `lock_path` immediately exited with exit code 1.

---

## Known Limitations

1. **Prototype Status**: The daemon and tooling are research prototypes, not yet certified for multi-tenant production deployments.
2. **CephX Capability Scope**: The prototype credentials use broad Ceph capabilities (`mon 'allow r' osd 'allow rwx'`). Future versions will narrow caps to specific storage pools and manifests.
3. **Shared Host Directory Security**: The prototype directory `/opt/rgw-tiering/` is shared across hosts and mounted read-only into RGW containers. In production, transition credentials must be placed in a dedicated, unshared path.
4. **No Multi-Daemon Coordination**: Separate daemon instances do not share in-flight sets. Concurrent transitions of the same object across different daemons are safe due to Ceph's native atomic fencing, but cause redundant tail object copy I/O.
5. **No Mid-Flight Cancellation**: A transition requested over the socket cannot be aborted mid-flight. A client timeout leaves the final transition state ambiguous until re-verified via `DISCOVER`.
6. **Non-Current Null Versions**: In versioned/suspended buckets where a null version is shadowed by newer versions, Reef's internal `transition_obj` follows OLH to the current version's head (`rgw_rados.cc:5717, 6323`), causing head/index mtime divergence. The daemon rejects such requests with `UNSUPPORTED` (`pre_null_noncurrent`), even if the index is already at the target class.
7. **Ambiguous Native Errors**: Ambiguous errors after the native call (timeouts, lost connections) are classified from the return code only; the caller must revalidate. No integration case reproduces a timeout inside the native call yet (unit tests only).
8. **Compression During Transition**: `DEEPARCHIVE_*` transition compression features remain unbenchmarked.
9. **Ceph Release Pinning**: Built against private RGW SAL headers of Ceph Reef v18.2.5 (`a5b0e13f9c96f3b45f596a95ad098f51ca0ccce1`). Binary compatibility across other Ceph releases is not guaranteed.
10. **Stderr / Ceph Log Blocking**: Stderr and internal Ceph logs are output directly to stderr. If the process reading stderr stops reading, the daemon may block (behavior of `ceph::logging::Log` under blocked stderr pipe is not verified).
11. **Stdout Log is Best Effort**: JSON event logging to stdout is asynchronous and best-effort. Under heavy load or when the downstream consumer pauses, log records are discarded and counted in `log_records_dropped`.
12. **Index-Head Storage Class Mismatch**: `pre_index_head_class_mismatch` returns `UNKNOWN` when index and head disagree on storage class, but cannot be deterministically reproduced on vstart without code injection or artificial delays.
13. **ENOENT Classification (Missing Tail Object / Late Deletion)**: When a native transition fails with `-ENOENT` during tail read (e.g. damaged or prematurely deleted tail chunk), the daemon classifies this as `UNKNOWN` (`rc_enoent`, error code `-2`) rather than `NOT_FOUND`, signaling that the logical identity was verified in pre-check and must be revalidated via `DISCOVER` or S3 `HEAD`.
14. **Re-list Uses Ordered Listing**: The re-list after a pre-check head miss uses ordered listing across all index shards.
15. **NOT_FOUND Costs Two Reads**: A request for an absent key pays one point read plus one ordered listing before `NOT_FOUND`.
16. **Bucket Info Read Per Request**: `get_bucket` still reads the bucket instance from RADOS on every request because `rgw_cache_enabled = false`.
17. **Reshard Window**: A listing I/O `-ENOENT` (index shard object removed by a reshard committed after `get_bucket`) is returned as `RETRYABLE` (`-EAGAIN`), never `NOT_FOUND` (TNP4). No integration case reproduces this window yet (unit tests only).
18. **Ceph Upgrade**: The canceled-publication invariant (patch 0001) is specific to Ceph Reef v18.2.5 and must be re-checked on upgrade.
