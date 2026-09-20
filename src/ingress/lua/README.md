# Native librados CAS Lua Ingress

This directory implements the native Ceph Reef v18.2.5 Lua postrequest access tracking
adapter with atomic compare-and-set (CAS) updates via `librados`.

It replaces the previous shell/CLI prototype to eliminate fork/exec process overhead and
prevent lost-update races observed under concurrent requests.

## 1. Architecture

```text
postrequest.lua
  filter GET -> canonical identity -> Base64url -> DJB32 shard -> package.loadlib
             -> native.open({ ...cluster/pools/namespace/timeouts... })
             -> client:atomic_increment("cnt.shard.M", key, cas_retry_limit)
             -> client:upsert_schedule("day.YYYY-MM-DD.shard.M", key)
             -> client:close()

rgw_tiering_rados.so
  Lua 5.3 C API -> one librados cluster handle per request
                -> counter ioctx: read + compound CAS loop (create idempotent + omap_cmp + omap_set)
                -> lazy schedule ioctx: idempotent omap_set ("1")
```

### Components and Layout

- `postrequest.lua`: Lua request adapter, eligibility filtering, identity encoding,
  DJB32 routing, and fail-open lifecycle boundary.
- `native/CMakeLists.txt`: Standalone CMake build definition producing `rgw_tiering_rados.so`.
- `native/rgw_tiering_rados.c`: Lua 5.3 C binding and librados CAS loop with exponential jittered backoff.
- `native/counter_codec.h` / `counter_codec.c`: Pure C nonnegative `int64_t` decimal parser
  and incrementer with strict syntax and overflow protection.
- `tests/run.lua`: Contract tests validating eligibility, configuration bounds, Base64url
  golden keys, fail-open paths, call sequences, and client cleanup.
- `tests/native_counter_test.c`: Pure C boundary and edge-case unit tests for the decimal codec.

## 2. Persisted Contracts and Compatibility

The native backend preserves existing persisted data contracts byte-for-byte:

- **Canonical Identity**: `u32be(#tenant) .. tenant .. u32be(#bucket) .. bucket .. u32be(#key) .. key .. version_kind .. u32be(#instance) .. instance`
- **OMAP Key**: Compact unpadded Base64url (RFC 4648 §5) over canonical bytes without prefix.
- **Shard Routing**: 32-bit unsigned DJB hash modulo `shard_count`.
- **Counter Store**: Pool `tiering-cnt`, namespace `tiering-v1`, object `cnt.shard.M`.
  Values are canonical nonnegative ASCII decimal `int64_t` strings (e.g. `"1"`, `"22"`).
- **Schedule Store**: Pool `tiering-schedule`, namespace `tiering-v1`, object `day.YYYY-MM-DD.shard.M`.
  Values are exactly one ASCII byte `"1"` (`0x31`).
- **Ceiling**: The design ceiling is 10,000,000,000 shards, but configuration is bounded to
  `1 <= shard_count <= 4,294,967,296` because the 32-bit DJB hash cannot reach shard IDs above 2^32.

## 3. Building the Native Module

Build `rgw_tiering_rados.so` in an environment or container toolchain matching the host
RGW Ceph Reef v18.2.5 release (Ubuntu 22.04 LTS, Lua 5.3 ABI, `librados-dev`):

```sh
cmake -B build -S src/ingress/lua/native
cmake --build build
ctest --test-dir build
```

The build produces `build/rgw_tiering_rados.so` with hidden symbol visibility, exporting
only `luaopen_rgw_tiering_rados`.

## 4. Configuration and Installation

Edit the trusted `cfg` table at the top of `postrequest.lua`:

```lua
-- BEGIN TRUSTED CONFIG
local cfg = {
  enabled = true,
  native_module_path = "/opt/rgw-tiering/rgw_tiering_rados.so",
  ceph_cluster = "ceph",
  ceph_conf = "/etc/ceph/ceph.conf",
  ceph_identity = "client.rgw.tiering",
  keyring_path = "/etc/ceph/ceph.client.rgw.tiering.keyring",
  counter_pool = "tiering-cnt",
  schedule_pool = "tiering-schedule",
  namespace = "tiering-v1",
  shard_count = 1000000,
  cas_retry_limit = 32,
  cas_backoff_base_us = 50,
  cas_backoff_max_us = 5000,
  rados_osd_op_timeout_seconds = 2,
  rados_mon_op_timeout_seconds = 2,
  max_identity_bytes = 4096,
  bucket_modes = {
    -- ["<bucket-id>"] = "unversioned",
  },
}
-- END TRUSTED CONFIG
```

1. Authorize dedicated CephX credentials with minimal required caps:

```sh
ceph auth get-or-create client.rgw.tiering \
  mon 'allow r' \
  osd 'allow rwx pool=tiering-cnt namespace=tiering-v1, allow rwx pool=tiering-schedule namespace=tiering-v1' \
  -o /etc/ceph/ceph.client.rgw.tiering.keyring
```

2. Bind-mount `rgw_tiering_rados.so`, `ceph.conf`, and `keyring` read-only into the RGW container.
3. Install `postrequest.lua` into RGW:

```sh
radosgw-admin script put \
  --infile=src/ingress/lua/postrequest.lua \
  --context=postrequest
```

## 5. Local Testing

Run pure C codec unit tests:

```sh
gcc -Wall -Wextra -Wpedantic -O2 \
  src/ingress/lua/tests/native_counter_test.c \
  src/ingress/lua/native/counter_codec.c \
  -o /tmp/native_counter_test && /tmp/native_counter_test
```

Run Lua contract tests (using Vim's embedded Lua runtime without contacting Ceph):

```sh
vim --clean -Nu NONE -n --not-a-term \
  "+lua dofile('src/ingress/lua/tests/run.lua')" '+qa!'
```

## 6. Known Limitations

- **Per-request connection lifetime**: Version 1 initializes, connects, and shuts down a
  `librados` cluster handle for each eligible GET request. Reusing connections across RGW
  request lifetimes requires a separate concurrency-safe caching design.
- **CAS contention**: The C CAS loop eliminates process and IPC overhead, but conflicts under
  heavy write contention still incur OSD network round-trips. Throughput must be evaluated
  under realistic workloads.
- **Non-fetch-add semantics**: Generic librados compound operations do not provide a native
  server-side fetch-and-add primitive; atomic increments rely on server-side compare before set.
- **Unknown outcomes on timeout**: If a counter write times out (`-ETIMEDOUT`), the write may
  have committed on the OSD. Retrying blindly could result in double counting, so the update
  is marked unknown without retry or schedule, leaving repair to the background Reconciler.
- **Librados timeouts**: `rados_osd_op_timeout` and `rados_mon_op_timeout` do not act as hard
  watchdogs for all phases of `rados_connect` or `rados_shutdown`.
- **Non-transactional stores**: Counter and schedule writes reside in separate RADOS pools/objects.
  Atomicity is bounded to single RADOS objects; missing schedule markers are repaired by
  the Reconciler contract.
- **Served version resolution**: `Request.Object.Instance` provides the resolved instance for
  standard RADOS GET requests, but lifecycle edge-cases (null overwrites, delete markers,
  bucket resharding) require comprehensive lifecycle handling.
- **In-flight requests**: Requests in progress are counted only upon successful completion at
  the `postrequest` phase.
