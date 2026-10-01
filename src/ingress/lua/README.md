# RGW Tiering Access Sender (v3)

This directory contains the Lua request adapter and the native C sender module (`rgw_tiering_sender.so`)
executing inside Ceph RGW (Ceph Reef v18.2.5).

Key architectural decisions implemented in v3:
- **Placement Gate First**: `Request.Bucket.PlacementRule.Name == "intelligent-tiering"` is evaluated first in C to short-circuit all subsequent parsing.
- **Operation Filtering** (`docs/PLANS/ingress/PLAN_v4.md` §3): sends an event only for successful `get_obj` (GET 200/206), `put_obj` (PUT 200 without the `uploadId` query parameter), `copy_obj` (PUT 200, counted for the destination object) and `complete_multipart` (POST 200). Upload parts and upload part copies (`uploadId`), `init_multipart`, `abort_multipart`, `list_multipart`, `post_obj` (browser-form upload, not supported), `delete_obj`, `multi_object_delete`, HEAD, SelectObjectContent (`get_obj` with POST), tagging/ACL/metadata operations and failed requests are skipped. `Response.RGWCode` is not read.
- **Universal Null/Version Normalization**: Empty instance string `""` or literal `"null"` is mapped to kind `'u'` across all bucket modes; no manual `bucket_modes` table required.
- **AccessEventV1 Wire Datagram**: Carries user-facing `bucket_name` to support automatic Bucket Control bootstrap without Admin API overhead.
- **Strict Input Validation**: Validates UTF-8 encoding on object names and forbids NUL bytes and raw `0xFF` delimiter bytes in raw text fields.
- **Fail-Open Non-blocking Socket**: Datagrams are transmitted via non-blocking `AF_UNIX` datagram sockets (`SOCK_DGRAM`) with `MSG_DONTWAIT`.

---

## 1. Directory Structure

- `postrequest.lua`: Lua postrequest script executed by RGW inside a `pcall` protected boundary.
- `native/access_wire.h` / `native/access_wire.c`: C library for wire v1 (AccessEventV1) packet framing, UTF-8 validation, and DJB32 hashing.
- `native/rgw_tiering_sender.c`: Lua C module exporting `luaopen_rgw_tiering_sender` with `record_access(Request, cfg)`.
- `native/CMakeLists.txt`: CMake build configuration.
- `tests/native_sender_test.c`: Standalone C unit tests (golden vectors from section 7.2, UTF-8 checks, raw FF rejection).
- `tests/run.lua`: Lua contract tests (placement gate short-circuiting, method filtering, null/version normalization).

---

## 2. Compilation

### 2.1. Standalone C Unit Tests (No Lua or Ceph headers required)

```sh
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build
cmake --build /tmp/rgw-tiering-sender-build
ctest --test-dir /tmp/rgw-tiering-sender-build --output-on-failure
```

### 2.2. Native Shared Module (`rgw_tiering_sender.so`)

Ceph Reef official container images (`ceph/ceph:v18.2.5` on CentOS Stream 9 / RHEL) run Lua 5.4, whereas Ubuntu 22.04 LTS host environments provide Lua 5.3 or 5.4.
CMake defaults to `LUA_VERSION=5.4` and probes multi-distro pkg-config identifiers (`lua-5.4`, `lua5.4`, `lua-5.3`, `lua5.3`, `lua`):

```sh
# Default: targets Lua 5.4 (standard for CentOS / RHEL Ceph Reef containers)
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/rgw-tiering-sender-build

# Or explicitly target Lua 5.3 if required:
cmake -S src/ingress/lua/native -B /tmp/rgw-tiering-sender-build -DLUA_VERSION=5.3
cmake --build /tmp/rgw-tiering-sender-build
```

The output module is `/tmp/rgw-tiering-sender-build/rgw_tiering_sender.so`.

> **Note on Cross-Distro Portability**: On Linux, `rgw_tiering_sender.so` is built without linking directly to `liblua.so`. Lua symbols (`lua_*`, `luaL_*`) are resolved at runtime from the hosting `radosgw` process. This avoids binding to distro-specific library sonames (e.g. `liblua5.4.so.0` on Ubuntu vs `liblua-5.4.so` on CentOS/RHEL).

---

## 3. Lua Contract Verification

Execute the contract test suite against the compiled shared library using Lua 5.4 (or 5.3):

```sh
# For Lua 5.4 (default container target):
lua5.4 src/ingress/lua/tests/run.lua /path/to/rgw_tiering_sender.so

# For Lua 5.3:
lua5.3 src/ingress/lua/tests/run.lua /path/to/rgw_tiering_sender.so
```

---

## 4. Deployment and Fail-Open Properties

1. Copy `rgw_tiering_sender.so` to `/opt/rgw-tiering/rgw_tiering_sender.so`.
2. Configure `postrequest.lua` with the target socket path (`/run/rgw-tiering/access.sock`).
3. Register the script into Ceph RGW:
   ```sh
   radosgw-admin script put --context=postrequest --infile=postrequest.lua
   ```

All tracking logic executes within a `pcall` protected boundary. Any configuration error or socket buffer exhaustion fails open silently without impacting client S3 request latency or HTTP responses.
