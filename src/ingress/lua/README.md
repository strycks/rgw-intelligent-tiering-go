# RGW Tiering Access Sender (v2)

This directory contains the Lua request adapter and pure C datagram sender module (`rgw_tiering_sender.so`)
running inside Ceph RGW (Ceph Reef v18.2.5).

It replaces the v1 direct librados CAS module. By removing `librados` completely from the RGW request path,
eligible data GET requests only perform lightweight in-memory filtering, canonical identity encoding, and a
single non-blocking `AF_UNIX` datagram transmission (`SOCK_DGRAM`) to the local Ingress service.

---

## 1. Components

- `postrequest.lua`: Fail-open Lua postrequest script executed by RGW.
- `native/access_wire.h` / `native/access_wire.c`: Pure C canonical identity codec, wire packet formatter, DJB32 hashing, and Base64url encoding.
- `native/rgw_tiering_sender.c`: Lua C module exporting `luaopen_rgw_tiering_sender` with `record_access(Request, cfg)`.
- `native/CMakeLists.txt`: CMake build script.
- `tests/native_sender_test.c`: Pure C unit tests (protocol fixtures, golden vectors, rejection cases, socket roundtrip).
- `tests/run.lua`: Lua boundary and filter contract tests.

---

## 2. Building

### 2.1. Pure C Unit Tests (No Lua or Ceph headers required)

```sh
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build
cmake --build /tmp/rgw-tiering-sender-build
ctest --test-dir /tmp/rgw-tiering-sender-build --output-on-failure
```

### 2.2. Native Shared Module (`rgw_tiering_sender.so`)

Building the shared module requires Lua development headers matching the host RGW deployment (typically Lua 5.3 on Ubuntu 22.04 LTS / Ceph Reef):

```sh
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build \
  -DLUA_INCLUDE_DIR=/usr/include/lua5.3
cmake --build /tmp/rgw-tiering-sender-build
```

The resulting library `/tmp/rgw-tiering-sender-build/rgw_tiering_sender.so` exports only `luaopen_rgw_tiering_sender`.

---

## 3. Testing

Run Lua contract tests against the built `.so`:

```sh
lua5.3 src/ingress/lua/tests/run.lua /path/to/rgw_tiering_sender.so
```

---

## 4. RGW Deployment and Fail-Open

1. Place `rgw_tiering_sender.so` at `/opt/rgw-tiering/rgw_tiering_sender.so`.
2. Configure `postrequest.lua` with the target `socket_path` (e.g. `/run/rgw-tiering/access.sock`) and unversioned bucket mappings.
3. Attach `postrequest.lua` to RGW via `radosgw-admin script put --context=postrequest --infile=postrequest.lua`.

The adapter runs inside a `pcall` protected boundary. Any configuration error, socket error, or transmission drop will fail open silently without impacting client S3 request latency or HTTP responses.
