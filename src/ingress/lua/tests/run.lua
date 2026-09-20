-- Contract test suite for native librados CAS ingress postrequest script.
-- Validates eligibility filtering, configuration bounds, Base64url identity encoding,
-- native module loading, CAS method call sequencing, fail-open behavior, and resource cleanup.

local script_dir = (debug.getinfo(1, "S").source:match("^@(.*/)") or "./")
local runtime_path = script_dir .. "../postrequest.lua"

-- Reads the entire content of a file into memory.
local function read_file(path)
  local file = assert(io.open(path, "rb"), "cannot open file: " .. path)
  local content = file:read("*a")
  file:close()
  return content
end

-- Compares two values and raises an assertion error with detail if they differ.
local function assert_equal(actual, expected, message)
  assert(actual == expected,
    (message or "values differ") .. ": got=" .. tostring(actual)
      .. ", expected=" .. tostring(expected))
end

-- Checks whether a string contains the expected needle substring.
local function assert_contains(haystack, needle, message)
  assert(type(haystack) == "string" and haystack:find(needle, 1, true),
    (message or "substring missing") .. ": expected '" .. tostring(needle)
      .. "' in '" .. tostring(haystack):sub(1, 200) .. "'")
end

local source = read_file(runtime_path)
local begin_marker = "-- BEGIN TRUSTED CONFIG"
local end_marker = "-- END TRUSTED CONFIG"
local begin_pos = assert(source:find(begin_marker, 1, true), "config begin marker missing")
local end_pos = assert(source:find(end_marker, begin_pos + #begin_marker, true), "config end marker missing")

-- Helper to format Lua string literals.
local function lua_str(value)
  return string.format("%q", value)
end

-- Constructs a test configuration block with customizable parameters.
local function make_config_block(opts)
  opts = opts or {}
  local lines = {
    begin_marker,
    "local cfg = {",
    "  enabled = " .. (opts.enabled ~= nil and tostring(opts.enabled) or "true") .. ",",
    "  native_module_path = " .. lua_str(opts.native_module_path or "/opt/rgw-tiering/rgw_tiering_rados.so") .. ",",
    "  ceph_cluster = " .. lua_str(opts.ceph_cluster or "ceph") .. ",",
    "  ceph_conf = " .. lua_str(opts.ceph_conf or "/etc/ceph/ceph.conf") .. ",",
    "  ceph_identity = " .. lua_str(opts.ceph_identity or "client.rgw.tiering") .. ",",
    "  keyring_path = " .. lua_str(opts.keyring_path or "/etc/ceph/ceph.client.rgw.tiering.keyring") .. ",",
    "  counter_pool = " .. lua_str(opts.counter_pool or "tiering-cnt") .. ",",
    "  schedule_pool = " .. lua_str(opts.schedule_pool or "tiering-schedule") .. ",",
    "  namespace = " .. lua_str(opts.namespace or "tiering-v1") .. ",",
    "  shard_count = " .. (opts.shard_count or "8") .. ",",
    "  cas_retry_limit = " .. (opts.cas_retry_limit or "32") .. ",",
    "  cas_backoff_base_us = " .. (opts.cas_backoff_base_us or "50") .. ",",
    "  cas_backoff_max_us = " .. (opts.cas_backoff_max_us or "5000") .. ",",
    "  rados_osd_op_timeout_seconds = " .. (opts.rados_osd_op_timeout_seconds or "2") .. ",",
    "  rados_mon_op_timeout_seconds = " .. (opts.rados_mon_op_timeout_seconds or "2") .. ",",
    "  max_identity_bytes = " .. (opts.max_identity_bytes or "4096") .. ",",
    "  bucket_modes = {",
    "    [\"bucket-id-1\"] = \"unversioned\",",
    "    [\"bucket-id-x\"] = \"unversioned\",",
    "  },",
    "}",
    end_marker,
  }
  return table.concat(lines, "\n")
end

-- Replaces the runtime trusted configuration section with test configuration.
local function fixture_source_for(opts)
  return source:sub(1, begin_pos - 1)
    .. make_config_block(opts)
    .. source:sub(end_pos + #end_marker)
end

-- Storage for diagnostics emitted via RGWDebugLog.
local logs = {}
_G.RGWDebugLog = function(msg)
  logs[#logs + 1] = tostring(msg)
end

-- State tracking for fake native librados module invocations.
local fake_state = {
  loadlib_calls = {},
  open_calls = {},
  increment_calls = {},
  schedule_calls = {},
  close_calls = {},
  fail_loadlib = false,
  fail_loader = false,
  fail_open_code = nil,
  fail_open_errno = nil,
  fail_increment_code = nil,
  fail_increment_errno = nil,
  fail_schedule_code = nil,
  fail_schedule_errno = nil,
  increment_return_value = "1",
}

-- Resets recorded state and diagnostics between tests.
local function reset_state()
  logs = {}
  fake_state.loadlib_calls = {}
  fake_state.open_calls = {}
  fake_state.increment_calls = {}
  fake_state.schedule_calls = {}
  fake_state.close_calls = {}
  fake_state.fail_loadlib = false
  fake_state.fail_loader = false
  fake_state.fail_open_code = nil
  fake_state.fail_open_errno = nil
  fake_state.fail_increment_code = nil
  fake_state.fail_increment_errno = nil
  fake_state.fail_schedule_code = nil
  fake_state.fail_schedule_errno = nil
  fake_state.increment_return_value = "1"
end

-- Constructs a fake client object simulating the native userdata.
local function make_fake_client(client_id)
  local client = { id = client_id, closed = false }

  function client:atomic_increment(counter_oid, omap_key, retry_limit)
    fake_state.increment_calls[#fake_state.increment_calls + 1] = {
      client_id = self.id,
      counter_oid = counter_oid,
      omap_key = omap_key,
      retry_limit = retry_limit,
    }
    if fake_state.fail_increment_code then
      return nil, fake_state.fail_increment_code, fake_state.fail_increment_errno or -1
    end
    return fake_state.increment_return_value
  end

  function client:upsert_schedule(schedule_oid, omap_key)
    fake_state.schedule_calls[#fake_state.schedule_calls + 1] = {
      client_id = self.id,
      schedule_oid = schedule_oid,
      omap_key = omap_key,
    }
    if fake_state.fail_schedule_code then
      return nil, fake_state.fail_schedule_code, fake_state.fail_schedule_errno or -1
    end
    return true
  end

  function client:close()
    fake_state.close_calls[#fake_state.close_calls + 1] = {
      client_id = self.id,
      already_closed = self.closed,
    }
    self.closed = true
    return true
  end

  return client
end

local client_counter = 0

-- Installs a temporary stub for package.loadlib to intercept native module calls.
local real_loadlib = package.loadlib
local function install_fake_loadlib()
  package.loadlib = function(path, symbol)
    fake_state.loadlib_calls[#fake_state.loadlib_calls + 1] = { path = path, symbol = symbol }
    if fake_state.fail_loadlib then
      return nil, "library not found"
    end
    if fake_state.fail_loader then
      return function() return "invalid_module" end
    end
    return function()
      return {
        open = function(options)
          fake_state.open_calls[#fake_state.open_calls + 1] = options
          if fake_state.fail_open_code then
            return nil, fake_state.fail_open_code, fake_state.fail_open_errno or -1
          end
          client_counter = client_counter + 1
          return make_fake_client(client_counter)
        end
      }
    end
  end
end

-- Constructs a simulated Request table matching Ceph RGW postrequest data structure.
local function make_request(bucket_id, object_key, instance, status)
  return {
    RGWOp = "get_obj",
    HTTP = { Method = "GET" },
    Response = { HTTPStatusCode = status or 200 },
    Bucket = {
      Tenant = "tenant-a",
      Id = bucket_id,
      Marker = bucket_id .. "-marker",
    },
    Object = {
      Name = object_key,
      Instance = instance,
    },
  }
end

-- Executes the postrequest script under test with injected Request and configuration.
local function run_script(req, config_opts)
  _G.Request = req
  install_fake_loadlib()
  local src = fixture_source_for(config_opts)
  local chunk, load_err = load(src, runtime_path, "t", _G)
  assert(chunk, "failed to compile runtime script: " .. tostring(load_err))
  local ok, runtime_err = pcall(chunk)
  package.loadlib = real_loadlib
  assert(ok, "script raised uncaught exception: " .. tostring(runtime_err))
end

-- ============================================================================
-- 1. Eligibility Checks: only eligible successful GET requests load native module.
-- ============================================================================
reset_state()
run_script(make_request("bucket-id-1", "obj", "", 304))
run_script(make_request("bucket-id-1", "obj", "", 500))

local head_req = make_request("bucket-id-1", "obj", "", 200)
head_req.RGWOp = "head_obj"
run_script(head_req)

local head_method = make_request("bucket-id-1", "obj", "", 200)
head_method.HTTP = { Method = "HEAD" }
run_script(head_method)

local post_method = make_request("bucket-id-1", "obj", "", 200)
post_method.HTTP = { Method = "POST" }
run_script(post_method)

local missing_http = make_request("bucket-id-1", "obj", "", 200)
missing_http.HTTP = nil
run_script(missing_http)

local missing_method = make_request("bucket-id-1", "obj", "", 200)
missing_method.HTTP = {}
run_script(missing_method)

local non_string_method = make_request("bucket-id-1", "obj", "", 200)
non_string_method.HTTP = { Method = 123 }
run_script(non_string_method)

assert_equal(#fake_state.loadlib_calls, 0, "ineligible requests must not call package.loadlib")
assert_equal(#fake_state.open_calls, 0, "ineligible requests must not call native.open")

-- ============================================================================
-- 2. Configuration Validation: default placeholders or invalid bounds must skip.
-- ============================================================================
-- 2.1 Default unchanged postrequest.lua contains CHANGE-ME placeholders.
reset_state()
_G.Request = make_request("bucket-id-1", "obj", "", 200)
install_fake_loadlib()
local raw_chunk = assert(load(source, runtime_path, "t", _G))
assert(pcall(raw_chunk))
package.loadlib = real_loadlib
assert_equal(#fake_state.loadlib_calls, 0, "raw script with CHANGE-ME placeholders must not load native module")
assert_contains(table.concat(logs, "\n"), "config_invalid", "default config diagnostic")

-- 2.2 Individual placeholder variables.
for _, ph in ipairs({ "native_module_path", "ceph_identity", "keyring_path" }) do
  reset_state()
  run_script(make_request("bucket-id-1", "obj", "", 200), { [ph] = "CHANGE-ME" })
  assert_equal(#fake_state.loadlib_calls, 0, ph .. " placeholder must skip native load")
  assert_contains(table.concat(logs, "\n"), "config_invalid", ph .. " placeholder diagnostic")
end

-- 2.3 Shard bounds: 1 and 4294967296 (2^32) are valid; floats, negatives, and >2^32 skip.
for _, valid_shard in ipairs({ "1", "4294967296" }) do
  reset_state()
  run_script(make_request("bucket-id-1", "obj", "", 200), { shard_count = valid_shard })
  assert_equal(#fake_state.open_calls, 1, "valid shard count " .. valid_shard .. " must call open")
end

for _, invalid_shard in ipairs({ "0", "-1", "8.5", "4294967297", "10000000000" }) do
  reset_state()
  run_script(make_request("bucket-id-1", "obj", "", 200), { shard_count = invalid_shard })
  assert_equal(#fake_state.open_calls, 0, "invalid shard count " .. invalid_shard .. " must skip native open")
  assert_contains(table.concat(logs, "\n"), "config_invalid", "invalid shard diagnostic for " .. invalid_shard)
end

-- ============================================================================
-- 3. Lua 64-bit Integer Capability Guard.
-- ============================================================================
local host_math = _G.math
for _, bad_math in ipairs({
  {},
  { maxinteger = 2147483647, type = function() return "integer" end },
}) do
  reset_state()
  _G.math = bad_math
  run_script(make_request("bucket-id-1", "obj", "", 200))
  assert_equal(#fake_state.open_calls, 0, "non-64bit math must skip native open")
  assert_contains(table.concat(logs, "\n"), "int64_unavailable", "int64_unavailable diagnostic")
end
_G.math = host_math

-- ============================================================================
-- 4. Module Load and Open Failure Handling (Fail-Open).
-- ============================================================================
-- 4.1 package.loadlib fails (file missing or symbol unresolved).
reset_state()
fake_state.fail_loadlib = true
run_script(make_request("bucket-id-1", "obj", "", 200))
assert_equal(#fake_state.loadlib_calls, 1, "loadlib attempted")
assert_equal(#fake_state.open_calls, 0, "open not called on loadlib failure")
assert_contains(table.concat(logs, "\n"), "module_load_failed", "loadlib failure diagnostic")

-- 4.2 loader returns unexpected type.
reset_state()
fake_state.fail_loader = true
run_script(make_request("bucket-id-1", "obj", "", 200))
assert_equal(#fake_state.open_calls, 0, "open not called when loader returns invalid table")
assert_contains(table.concat(logs, "\n"), "module_load_failed", "loader failure diagnostic")

-- 4.3 native.open fails (e.g. cluster unreachable, ioctx failed).
reset_state()
fake_state.fail_open_code = "connect_failed"
fake_state.fail_open_errno = -2
run_script(make_request("bucket-id-1", "obj", "", 200))
assert_equal(#fake_state.open_calls, 1, "open was called")
assert_equal(#fake_state.increment_calls, 0, "increment not called when open fails")
assert_equal(#fake_state.close_calls, 0, "close not called when open fails (unwind was in C)")
assert_contains(table.concat(logs, "\n"), "open_failed: connect_failed -2", "open failure diagnostic")

-- ============================================================================
-- 5. Base64url Golden Keys and DJB32 Shard Routing (Byte-for-Byte Freeze).
-- ============================================================================
-- 5.1 Empty tenant golden key and shard 0.
reset_state()
local empty_tenant_req = make_request("bucket-id-1", "object", "", 200)
empty_tenant_req.Bucket.Tenant = nil
run_script(empty_tenant_req)
assert_equal(#fake_state.increment_calls, 1)
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAAAAAAAAtidWNrZXQtaWQtMQAAAAZvYmplY3R1AAAAAA",
  "empty-tenant golden key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.0", "empty-tenant golden shard")

-- 5.2 UTF-8 object key golden key and shard 4.
reset_state()
run_script(make_request("bucket-id-x", "café/đ", "", 200))
assert_equal(#fake_state.increment_calls, 1)
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC14AAAACGNhZsOpL8SRdQAAAAA",
  "UTF-8 golden key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.4", "UTF-8 golden shard")

-- 5.3 Unversioned object with known bucket identity -> shard 0.
reset_state()
run_script(make_request("bucket-id-1", "object", "", 200))
assert_equal(#fake_state.increment_calls, 1)
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC0xAAAABm9iamVjdHUAAAAA",
  "unversioned golden key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.0", "unversioned golden shard")

-- 5.4 Versioned v2 object in bucket-id-2 -> shard 4.
reset_state()
run_script(make_request("bucket-id-2", "object", "v2", 206))
assert_equal(#fake_state.increment_calls, 1)
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC0yAAAABm9iamVjdHYAAAACdjI",
  "versioned bucket identity key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.4", "versioned bucket identity shard")

-- 5.5 Object version V1 and V2 in same bucket.
reset_state()
run_script(make_request("bucket-id-1", "same/key", "v1", 200))
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC0xAAAACHNhbWUva2V5dgAAAAJ2MQ",
  "V1 golden key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.3", "V1 golden shard")

reset_state()
run_script(make_request("bucket-id-1", "same/key", "v2", 200))
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC0xAAAACHNhbWUva2V5dgAAAAJ2Mg",
  "V2 golden key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.4", "V2 golden shard")

-- 5.6 Hostile key containing apostrophe, shell metacharacters, and newlines -> shard 1.
reset_state()
local hostile_key = "odd " .. string.char(39) .. ";$()" .. string.char(96) .. string.char(10) .. "key"
run_script(make_request("bucket-id-x", hostile_key, "", 200))
assert_equal(fake_state.increment_calls[1].omap_key,
  "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC14AAAADm9kZCAnOyQoKWAKa2V5dQAAAAA",
  "hostile-key golden key")
assert_equal(fake_state.increment_calls[1].counter_oid, "cnt.shard.1", "hostile-key golden shard")

-- ============================================================================
-- 6. Empty Instance and Unversioned vs Null Ambiguity.
-- ============================================================================
-- Unknown bucket with empty instance or instance="null" must skip tracking.
reset_state()
run_script(make_request("unknown-bucket", "object", "", 200))
run_script(make_request("bucket-id-1", "object", "null", 200))
assert_equal(#fake_state.open_calls, 0, "unknown instance must not call native open")
assert_contains(table.concat(logs, "\n"), "identity_skipped", "identity_skipped diagnostic")

-- ============================================================================
-- 7. Call Sequence, Arguments, and UTC Schedule Marker.
-- ============================================================================
reset_state()
fake_state.increment_return_value = "42"
run_script(make_request("bucket-id-1", "object", "", 200))

-- Verify open options
assert_equal(#fake_state.open_calls, 1, "open call count")
local opts = fake_state.open_calls[1]
assert_equal(opts.cluster, "ceph", "open cluster")
assert_equal(opts.conf_path, "/etc/ceph/ceph.conf", "open conf_path")
assert_equal(opts.client_name, "client.rgw.tiering", "open client_name")
assert_equal(opts.keyring_path, "/etc/ceph/ceph.client.rgw.tiering.keyring", "open keyring_path")
assert_equal(opts.counter_pool, "tiering-cnt", "open counter_pool")
assert_equal(opts.schedule_pool, "tiering-schedule", "open schedule_pool")
assert_equal(opts.namespace, "tiering-v1", "open namespace")
assert_equal(opts.osd_op_timeout_seconds, 2, "open osd_timeout")
assert_equal(opts.mon_op_timeout_seconds, 2, "open mon_timeout")
assert_equal(opts.backoff_base_us, 50, "open backoff_base")
assert_equal(opts.backoff_max_us, 5000, "open backoff_max")
assert_equal(opts.max_identity_bytes, 4096, "open max_identity_bytes")

-- Verify atomic_increment arguments
assert_equal(#fake_state.increment_calls, 1, "increment call count")
local inc = fake_state.increment_calls[1]
assert_equal(inc.counter_oid, "cnt.shard.0", "increment counter_oid")
assert_equal(inc.omap_key, "AAAACHRlbmFudC1hAAAAC2J1Y2tldC1pZC0xAAAABm9iamVjdHUAAAAA", "increment omap_key")
assert_equal(inc.retry_limit, 32, "increment retry_limit")

-- Verify upsert_schedule arguments
assert_equal(#fake_state.schedule_calls, 1, "schedule call count")
local sched = fake_state.schedule_calls[1]
local expected_day_oid = "day." .. os.date("!%Y-%m-%d") .. ".shard.0"
assert_equal(sched.schedule_oid, expected_day_oid, "schedule day_oid")
assert_equal(sched.omap_key, inc.omap_key, "schedule omap_key must match counter key")

-- Verify explicit client closure
assert_equal(#fake_state.close_calls, 1, "close must be called exactly once")
assert_equal(fake_state.close_calls[1].already_closed, false, "first close must be on open client")

-- ============================================================================
-- 8. Partial Failure and Fail-Open Error Handling.
-- ============================================================================
-- 8.1 Counter CAS fails: schedule is NOT attempted; client is closed.
reset_state()
fake_state.fail_increment_code = "conflict_exhausted"
fake_state.fail_increment_errno = -125
run_script(make_request("bucket-id-1", "object", "", 200))
assert_equal(#fake_state.increment_calls, 1, "increment attempted")
assert_equal(#fake_state.schedule_calls, 0, "schedule must not be called when counter fails")
assert_equal(#fake_state.close_calls, 1, "close must be called even when counter fails")
assert_contains(table.concat(logs, "\n"), "counter_failed: conflict_exhausted -125", "counter failure diagnostic")

-- 8.2 Schedule write fails: counter remains committed; client is closed.
reset_state()
fake_state.fail_schedule_code = "schedule_failed"
fake_state.fail_schedule_errno = -5
run_script(make_request("bucket-id-1", "object", "", 200))
assert_equal(#fake_state.increment_calls, 1, "counter committed")
assert_equal(#fake_state.schedule_calls, 1, "schedule attempted")
assert_equal(#fake_state.close_calls, 1, "close called after schedule failure")
assert_contains(table.concat(logs, "\n"), "schedule_failed: schedule_failed -5", "schedule failure diagnostic")

-- 8.3 Unhandled exception in main: client is closed; fail-open diagnostic emitted.
reset_state()
_G.Request = make_request("bucket-id-1", "object", "", 200)
local orig_date = os.date
os.date = function() error("simulated clock fault") end
run_script(_G.Request)
os.date = orig_date
assert_equal(#fake_state.increment_calls, 1, "counter incremented before fault")
assert_equal(#fake_state.close_calls, 1, "close called despite exception in main")
assert_contains(table.concat(logs, "\n"), "tracking_exception", "tracking_exception diagnostic")
assert_equal(_G.Request.Response.HTTPStatusCode, 200, "Request.Response must never be modified")

-- ============================================================================
-- 9. Per-Request Client Lifetime.
-- ============================================================================
-- Two consecutive requests must create two independent clients and close both.
reset_state()
client_counter = 0
run_script(make_request("bucket-id-1", "obj1", "", 200))
run_script(make_request("bucket-id-1", "obj2", "", 200))
assert_equal(#fake_state.open_calls, 2, "two requests create two clients")
assert_equal(#fake_state.close_calls, 2, "two requests close two clients")
assert_equal(fake_state.close_calls[1].client_id, 1, "first client closed")
assert_equal(fake_state.close_calls[2].client_id, 2, "second client closed")

-- ============================================================================
-- 10. No Shell Dependencies Verification.
-- ============================================================================
-- Confirm postrequest.lua has no io.popen, os.execute, rados_bin, or shell binaries.
assert(not source:find("io.popen", 1, true), "postrequest.lua must not use io.popen")
assert(not source:find("os.execute", 1, true), "postrequest.lua must not use os.execute")
assert(not source:find("rados_bin", 1, true), "postrequest.lua must not reference rados_bin")
assert(not source:find("timeout_bin", 1, true), "postrequest.lua must not reference timeout_bin")

print("run.lua: all 10 test suites passed successfully.")
