-- Integration tests for the self-contained postrequest Lua script.
-- Run from the repository root using Vim's Lua runtime; no real Ceph cluster is required.

local repo_root = os.getenv("PWD") or "."
local runtime_path = repo_root .. "/src/ingress/lua/postrequest.lua"
local fake_path = repo_root .. "/src/ingress/lua/tests/fake-rados.sh"
local fake_root = os.getenv("FAKE_RADOS_ROOT")
  or "/tmp/rgw-tiering-lua-fake-rados"
local work_root = fake_root .. "/work"

-- Quotes fixture paths with POSIX single quotes to prevent injection.
local function shell_quote(value)
  return "'" .. value:gsub("'", "'\\''") .. "'"
end

-- Reads the entire fixture file; fails immediately if the file cannot be opened or closed.
local function read_file(path)
  local file = assert(io.open(path, "rb"), "cannot open " .. path)
  local value = file:read("*a") or ""
  assert(file:close() ~= false, "cannot close " .. path)
  return value
end

-- Reads an optional log file; returns an empty string if the file does not exist.
local function optional_file(path)
  local file = io.open(path, "rb")
  if not file then
    return ""
  end
  local value = file:read("*a") or ""
  file:close()
  return value
end

-- Writes content to a file in binary I/O mode.
local function write_file(path, value)
  local file = assert(io.open(path, "wb"), "cannot write " .. path)
  assert(file:write(value))
  assert(file:close() ~= false)
end

-- Compares two values and adds context to the error message if they differ.
local function assert_equal(actual, expected, message)
  assert(actual == expected,
    (message or "values differ") .. ": got=" .. tostring(actual)
      .. ", expected=" .. tostring(expected))
end

-- Checks whether a string contains the expected substring.
local function assert_contains(value, needle, message)
  assert(value:find(needle, 1, true), message or ("missing " .. needle))
end

assert(os.execute("mkdir -p " .. shell_quote(fake_root)))
assert(os.execute("mkdir -p " .. shell_quote(work_root)))
for _, name in ipairs({
  "mode", "value", "invocations.log", "writes.log", "sentinel",
}) do
  os.remove(fake_root .. "/" .. name)
end
os.execute("rm -f " .. shell_quote(fake_root) .. "/shard_created_*")

local sentinel = fake_root .. "/sentinel"
local source = read_file(runtime_path)
local begin_marker = "-- BEGIN TRUSTED CONFIG"
local end_marker = "-- END TRUSTED CONFIG"
local begin = assert(source:find(begin_marker, 1, true), "config begin marker missing")
local finish = assert(source:find(end_marker, begin + #begin_marker, true),
  "config end marker missing")
local _, begin_count = source:gsub(begin_marker, "")
local _, end_count = source:gsub(end_marker, "")
assert_equal(begin_count, 1, "config begin marker count")
assert_equal(end_count, 1, "config end marker count")

-- Encodes a string literal for the trusted config fixture table without changing business logic.
local function lua_string(value)
  return string.format("%q", value)
end

-- Recreates the trusted config block with an arbitrary shard_count for each test case.
local function config_block(shard_literal)
  local lines = {
    begin_marker,
    "local cfg = {",
    "  enabled = true,",
    "  rados_bin = " .. lua_string(fake_path) .. ",",
    "  timeout_bin = \"/usr/bin/timeout\",",
    "  mktemp_bin = \"/usr/bin/mktemp\",",
    "  ceph_conf = \"/tmp/test-ceph.conf\",",
    "  ceph_identity = \"client.test\",",
    "  keyring_path = \"/tmp/test-ceph.keyring\",",
    "  counter_pool = "
      .. lua_string("counter pool;$(touch " .. sentinel .. ") #") .. ",",
    "  schedule_pool = \"schedule-pool\",",
    "  namespace = \"test namespace\",",
    "  shard_count = " .. shard_literal .. ",",
    "  deployment_scope = \"lab-scope\",",
    "  bucket_modes = {",
    "    [\"bucket-id-1\"] = \"unversioned\",",
    "    [\"bucket-id-x\"] = \"unversioned\",",
    "  },",
    "  temp_root = " .. lua_string(work_root) .. ",",
    "  timeout_seconds = 1,",
    "  kill_after_seconds = 1,",
    "  max_identity_bytes = 4096,",
    "  max_capture_bytes = 4096,",
    "  max_value_bytes = 64,",
    "}",
    end_marker,
  }
  return table.concat(lines, "\n")
end

-- Replaces the runtime source config block with the test fixture configuration.
local function fixture_source_for(shard_literal)
  return source:sub(1, begin - 1)
    .. config_block(shard_literal)
    .. source:sub(finish + #end_marker)
end

local fixture_source = fixture_source_for("8")

local logs = {}
-- Stubs RGWDebugLog to inspect diagnostics emitted during each fail-open scenario.
_G.RGWDebugLog = function(message)
  logs[#logs + 1] = message
end

-- Runs the postrequest script with the Request variable injected into the global scope.
local function run_script(request, shard_literal)
  _G.Request = request
  local chunk, load_error = load(shard_literal
    and fixture_source_for(shard_literal) or fixture_source,
    runtime_path, "t", _G)
  assert(chunk, load_error)
  local ok, runtime_error = pcall(chunk)
  assert(ok, runtime_error)
end

-- Simulates the shell pipe closing before the exit code can be printed.
local function run_script_without_exit_code(request)
  local original_popen = io.popen
  local command_count = 0
  io.popen = function(command, mode)
    if command:find(fake_path, 1, true) then
      command_count = command_count + 1
      if command_count == 1 then
        return original_popen(command, mode)
      end
      local out_path = assert(command:match("> '([^']+)' 2>"))
      local err_path = assert(command:match("2> '([^']+)'"))
      write_file(out_path, "")
      write_file(err_path, "")
      return {
        read = function() return "" end,
        close = function() return true end,
      }
    end
    return original_popen(command, mode)
  end
  local ok, runtime_error = pcall(run_script, request)
  io.popen = original_popen
  assert(ok, runtime_error)
end

-- Constructs a minimal Request table simulating RGW postrequest with Object.Instance.
local function request(bucket_id, object_key, instance, status)
  return {
    RGWOp = "get_obj",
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

-- Cleans up log and fixture files between test cases.
local function clear_fixture()
  for _, name in ipairs({ "mode", "value", "invocations.log", "writes.log" }) do
    os.remove(fake_root .. "/" .. name)
  end
  os.execute("rm -f " .. shell_quote(fake_root) .. "/shard_created_*")
  logs = {}
  os.remove(sentinel)
end

-- Sets the operational mode for fake-rados in the next invocation.
local function set_mode(value)
  write_file(fake_root .. "/mode", value .. "\n")
end

-- Sets the counter value returned by fake getomapval to the caller.
local function set_value(value)
  write_file(fake_root .. "/value", value)
end

-- Counts the number of times fake rados executable was actually invoked.
local function invocation_count()
  local _, count = optional_file(fake_root .. "/invocations.log")
    :gsub("BEGIN\n", "")
  return count
end

-- Reads and parses successfully recorded setomapval commands.
local function successful_writes()
  local output = optional_file(fake_root .. "/writes.log")
  local records = {}
  for line in output:gmatch("[^\n]+") do
    local kind, pool, oid, key, value = line:match(
      "^([^\t]*)\t([^\t]*)\t([^\t]*)\t([^\t]*)\t(.*)$")
    records[#records + 1] = {
      kind = kind, pool = pool, oid = oid, key = key, value = value,
    }
  end
  return records
end

-- Filters out setomapval records specifically for counter OMAP values.
local function counter_writes()
  local records = {}
  for _, record in ipairs(successful_writes()) do
    if record.kind == "counter" then
      records[#records + 1] = record
    end
  end
  return records
end

-- Verifies that the temporary request workspace directory was completely cleaned up.
local function work_empty()
  local pipe = assert(io.popen(
    "find " .. shell_quote(work_root)
      .. " -mindepth 1 -maxdepth 1 -print -quit", "r"))
  local output = pipe:read("*a") or ""
  pipe:close()
  return output == ""
end

-- 1. Eligibility check: only GET 200/206 perform shell I/O; HEAD/LIST/304/500 skip immediately.
clear_fixture()
run_script(request("bucket-id-1", "ignored", "", 304))
run_script(request("bucket-id-1", "ignored", "", 500))
local head = request("bucket-id-1", "ignored", "", 200)
head.RGWOp = "head_obj"
run_script(head)
assert_equal(invocation_count(), 0, "ineligible request shell calls")
assert(work_empty(), "ineligible request left a workspace")

-- 2. Capability guard: rejects Lua runtime lacking math.type or signed 64-bit integer.
local function fake_integer_type()
  return "integer"
end

local host_math = _G.math
for _, unsupported_math in ipairs({
  {},
  { maxinteger = 2147483647, type = fake_integer_type },
}) do
  clear_fixture()
  _G.math = unsupported_math
  run_script(request("bucket-id-1", "object", "", 200))
  assert_equal(invocation_count(), 0, "unsupported Lua shell calls")
  assert_contains(table.concat(logs, "\n"), "int64_unavailable",
    "unsupported Lua diagnostic")
  assert(work_empty(), "unsupported Lua workspace")
end
_G.math = host_math

-- 3. Shard bounds: 1 and 2^32 are valid; float, 0, negative, >2^32, or 10 billion skip before shell I/O.
for _, shard_literal in ipairs({ "1", "4294967296" }) do
  clear_fixture()
  set_mode("missing")
  run_script(request("bucket-id-1", "object", "", 200), shard_literal)
  assert_equal(invocation_count(), 3, "valid shard shell calls")
  assert(work_empty(), "valid shard workspace")
end
for _, shard_literal in ipairs({ "0", "-1", "8.5", "4294967297", "10000000000" }) do
  clear_fixture()
  run_script(request("bucket-id-1", "object", "", 200), shard_literal)
  assert_equal(invocation_count(), 0, "invalid shard shell calls")
  assert_contains(table.concat(logs, "\n"), "config_invalid",
    "invalid shard diagnostic")
  assert(work_empty(), "invalid shard workspace")
end

-- 4. Base64url Golden Keys: validates format '2.' + Base64url over canonical bytes and shard routing.
clear_fixture()
set_mode("missing")
local empty_tenant = request("bucket-id-1", "object", "", 200)
empty_tenant.Bucket.Tenant = nil
run_script(empty_tenant)
local writes = counter_writes()
assert_equal(writes[1].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAAAAAAC2J1Y2tldC1pZC0xAAAABm9iamVjdHUAAAAA",
  "empty-tenant golden key")
assert_equal(writes[1].oid, "cnt.cli.v1.shard.0", "empty-tenant golden shard")

run_script(request("bucket-id-x", "café/đ", "", 200))
writes = counter_writes()
assert_equal(writes[2].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAIdGVuYW50LWEAAAALYnVja2V0LWlkLXgAAAAIY2Fmw6kvxJF1AAAAAA",
  "UTF-8 golden key")
assert_equal(writes[2].oid, "cnt.cli.v1.shard.4", "UTF-8 golden shard")

clear_fixture()
set_mode("missing")
run_script(request("bucket-id-1", "object", "", 200))
writes = counter_writes()
assert_equal(writes[1].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAIdGVuYW50LWEAAAALYnVja2V0LWlkLTEAAAAGb2JqZWN0dQAAAAA",
  "unversioned golden key")
assert_equal(writes[1].oid, "cnt.cli.v1.shard.0", "unversioned golden shard")

run_script(request("bucket-id-2", "object", "v2", 206))
writes = counter_writes()
assert_equal(writes[2].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAIdGVuYW50LWEAAAALYnVja2V0LWlkLTIAAAAGb2JqZWN0dgAAAAJ2Mg",
  "versioned bucket identity key")
assert_equal(writes[2].oid, "cnt.cli.v1.shard.4", "versioned bucket identity shard")

run_script(request("bucket-id-1", "same/key", "v1", 200))
run_script(request("bucket-id-1", "same/key", "v2", 200))
writes = counter_writes()
assert_equal(writes[3].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAIdGVuYW50LWEAAAALYnVja2V0LWlkLTEAAAAIc2FtZS9rZXl2AAAAAnYx",
  "V1 golden key")
assert_equal(writes[3].oid, "cnt.cli.v1.shard.3", "V1 golden shard")
assert_equal(writes[4].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAIdGVuYW50LWEAAAALYnVja2V0LWlkLTEAAAAIc2FtZS9rZXl2AAAAAnYy",
  "V2 golden key")
assert_equal(writes[4].oid, "cnt.cli.v1.shard.4", "V2 golden shard")

run_script(request("bucket-id-x",
  "odd " .. string.char(39) .. ";$()" .. string.char(96)
    .. string.char(10) .. "key", "", 200))
writes = counter_writes()
assert_equal(writes[5].key,
  "2.AQAAAAlsYWItc2NvcGUAAAAIdGVuYW50LWEAAAALYnVja2V0LWlkLXgAAAAOb2RkICc7JCgpYAprZXl1AAAAAA",
  "hostile-key golden key")
assert_equal(writes[5].oid, "cnt.cli.v1.shard.1", "hostile-key golden shard")
assert(not io.open(sentinel, "rb"), "trusted pool escaped its shell quote")
assert(work_empty(), "golden fixture left a workspace")

-- 5. Empty instance: valid only with configured unversioned mode; unconfigured or 'null' fails open.
clear_fixture()
run_script(request("unknown-bucket", "object", "", 200))
run_script(request("bucket-id-1", "object", "null", 200))
assert_equal(invocation_count(), 0, "unknown instance shell calls")
assert_contains(table.concat(logs, "\n"), "identity_skipped", "unknown identity diagnostic")

-- 6. Reads valid counter and increments exact native signed int64, without passing through float.
for _, fixture in ipairs({
  { old = "0", next = "1" },
  { old = "9", next = "10" },
  { old = "99", next = "100" },
  { old = "9007199254740993", next = "9007199254740994" },
  { old = "9223372036854775806", next = "9223372036854775807" },
}) do
  clear_fixture()
  set_mode("found")
  set_value(fixture.old)
  run_script(request("bucket-id-1", "object", "", 200))
  writes = successful_writes()
  assert_equal(writes[1].value, fixture.next, "exact native int64 increment")
  assert_equal(writes[2].kind, "schedule", "schedule after counter")
  assert_equal(writes[2].oid, "day." .. os.date("!%Y-%m-%d") .. ".shard.0",
    "UTC schedule oid")
  assert(work_empty(), "successful read left a workspace")
end

-- 7. Invalid values, values exceeding INT64_MAX, or read errors must not write counter.
for _, fixture in ipairs({
  { mode = "found-empty", value = "", label = "empty value" },
  { mode = "found", value = "09", label = "leading zero" },
  { mode = "read-error", value = "", label = "backend read error" },
  { mode = "found", value = "9223372036854775807", label = "INT64_MAX" },
  { mode = "found", value = "9223372036854775808", label = "INT64_MAX+1" },
  { mode = "found", value = "18446744073709551615", label = "UINT64_MAX" },
  { mode = "found", value = "-1", label = "negative" },
  { mode = "found", value = "1.0", label = "float syntax" },
}) do
  clear_fixture()
  set_mode(fixture.mode)
  if fixture.value ~= "" then
    set_value(fixture.value)
  end
  run_script(request("bucket-id-1", "object", "", 200))
  assert_equal(invocation_count(), 1, fixture.label .. " calls")
  assert_equal(#successful_writes(), 0, fixture.label .. " writes")
  assert(work_empty(), fixture.label .. " workspace")
end

-- 8. Lazy-create counter shard success flows:
-- 8.1. Missing shard -> create succeeds -> re-read finds missing key -> writes 1 -> writes schedule (5 calls).
clear_fixture()
set_mode("missing-shard")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 5, "lazy-create missing key calls count")
writes = successful_writes()
assert_equal(#writes, 2, "lazy-create writes count")
assert_equal(writes[1].value, "1", "lazy-create missing key writes 1")
assert_equal(writes[2].kind, "schedule", "lazy-create writes schedule")
assert(work_empty(), "lazy-create left a workspace")

-- 8.2. Missing shard -> create succeeds -> re-read finds key N=7 -> increments to 8 -> writes schedule (5 calls).
clear_fixture()
set_mode("missing-shard")
set_value("7")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 5, "lazy-create existing key calls count")
writes = successful_writes()
assert_equal(#writes, 2, "lazy-create existing key writes count")
assert_equal(writes[1].value, "8", "lazy-create existing key writes N+1")
assert_equal(writes[2].kind, "schedule", "lazy-create existing key writes schedule")
assert(work_empty(), "lazy-create existing key left a workspace")

-- 8.3. Missing shard -> create EEXIST (17) due to race -> re-read finds N=7 -> increments to 8 (5 calls).
clear_fixture()
set_mode("missing-shard-eexist")
set_value("7")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 5, "lazy-create EEXIST calls count")
writes = successful_writes()
assert_equal(#writes, 2, "lazy-create EEXIST writes count")
assert_equal(writes[1].value, "8", "lazy-create EEXIST writes N+1")
assert(work_empty(), "lazy-create EEXIST left a workspace")

-- 9. Create failure or timeout: must not write counter or schedule, never retry create.
clear_fixture()
set_mode("create-fail")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 2, "create-fail calls count")
assert_equal(#successful_writes(), 0, "create-fail writes")
assert_contains(table.concat(logs, "\n"), "create_failed", "create-fail diagnostic")
assert(work_empty(), "create-fail workspace")

clear_fixture()
set_mode("create-timeout")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 2, "create-timeout calls count")
assert_equal(#successful_writes(), 0, "create-timeout writes")
assert_contains(table.concat(logs, "\n"), "create_unknown", "create-timeout diagnostic")
assert(work_empty(), "create-timeout workspace")

clear_fixture()
set_mode("create-killed")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 2, "create-killed calls count")
assert_equal(#successful_writes(), 0, "create-killed writes")
assert_contains(table.concat(logs, "\n"), "create_unknown", "create-killed diagnostic")
assert(work_empty(), "create-killed workspace")

clear_fixture()
set_mode("create-wrong-diag")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 2, "create-wrong-diag calls count")
assert_equal(#successful_writes(), 0, "create-wrong-diag writes")
assert_contains(table.concat(logs, "\n"), "create_failed", "create-wrong-diag diagnostic")
assert(work_empty(), "create-wrong-diag workspace")

-- 10. Re-read after create fails or shard still missing: do not loop create; stop tracking.
clear_fixture()
set_mode("missing-shard-read-error")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 3, "second read error calls count")
assert_equal(#successful_writes(), 0, "second read error writes")
assert_contains(table.concat(logs, "\n"), "read_failed", "second read error diagnostic")
assert(work_empty(), "second read error workspace")

clear_fixture()
set_mode("missing-shard-persistent")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 3, "second read persistent missing shard calls count")
assert_equal(#successful_writes(), 0, "second read persistent missing shard writes")
assert_contains(table.concat(logs, "\n"), "read_failed", "second read persistent missing shard diagnostic")
assert(work_empty(), "second read persistent missing shard workspace")

-- 11. Timeout/killed/missing-rc on counter write: treated as unknown, attempted once, never scheduled.
clear_fixture()
set_mode("counter-timeout")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 2, "counter timeout attempts")
assert_equal(#successful_writes(), 0, "counter timeout writes")
assert_contains(table.concat(logs, "\n"), "counter_unknown", "timeout diagnostic")
assert(work_empty(), "timeout left a workspace")

clear_fixture()
set_mode("counter-killed")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 2, "killed counter attempts")
assert_equal(#successful_writes(), 0, "killed counter writes")
assert_contains(table.concat(logs, "\n"), "counter_unknown", "killed diagnostic")
assert(work_empty(), "killed counter left a workspace")

clear_fixture()
set_mode("missing")
run_script_without_exit_code(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 1, "missing exit-code attempts")
assert_equal(#successful_writes(), 0, "missing exit-code writes")
assert_contains(table.concat(logs, "\n"), "counter_unknown",
  "missing exit-code diagnostic")
assert(work_empty(), "missing exit-code left a workspace")

-- 12. Schedule write failure: counter is not rolled back or incremented again.
clear_fixture()
set_mode("schedule-fail")
run_script(request("bucket-id-1", "object", "", 200))
assert_equal(invocation_count(), 3, "partial failure calls")
writes = successful_writes()
assert_equal(#writes, 1, "partial failure rollback")
assert_equal(writes[1].value, "1", "partial failure counter")
assert_contains(table.concat(logs, "\n"), "schedule_failed", "schedule diagnostic")
assert(work_empty(), "partial failure left a workspace")

-- 13. Unit tests for Base64url codec: RFC 4648 test vectors, N modulo 3, zero pad bits, round-trip.
local B64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
local b64_rev = {}
for i = 1, #B64URL do
  b64_rev[B64URL:sub(i, i)] = i - 1
end

local function test_b64url_decode(s)
  local t = {}
  local len = #s
  local i = 1
  while i <= len - 3 do
    local c1, c2, c3, c4 = b64_rev[s:sub(i, i)], b64_rev[s:sub(i+1, i+1)],
      b64_rev[s:sub(i+2, i+2)], b64_rev[s:sub(i+3, i+3)]
    if not (c1 and c2 and c3 and c4) then return nil end
    local n = c1 * 262144 + c2 * 4096 + c3 * 64 + c4
    t[#t + 1] = string.char(math.floor(n / 65536) % 256, math.floor(n / 256) % 256, n % 256)
    i = i + 4
  end
  local rem = len - i + 1
  if rem == 2 then
    local c1, c2 = b64_rev[s:sub(i, i)], b64_rev[s:sub(i+1, i+1)]
    if not (c1 and c2) then return nil end
    local n = c1 * 262144 + c2 * 4096
    if n % 65536 ~= 0 then return nil end -- pad bits must be 0
    t[#t + 1] = string.char(math.floor(n / 65536) % 256)
  elseif rem == 3 then
    local c1, c2, c3 = b64_rev[s:sub(i, i)], b64_rev[s:sub(i+1, i+1)], b64_rev[s:sub(i+2, i+2)]
    if not (c1 and c2 and c3) then return nil end
    local n = c1 * 262144 + c2 * 4096 + c3 * 64
    if n % 256 ~= 0 then return nil end -- pad bits must be 0
    t[#t + 1] = string.char(math.floor(n / 65536) % 256, math.floor(n / 256) % 256)
  elseif rem == 1 then
    return nil
  end
  return table.concat(t)
end

-- Validate test vectors from RFC 4648 section 10 (unpadded)
local rfc_vectors = {
  { plain = "", expected = "" },
  { plain = "f", expected = "Zg" },
  { plain = "fo", expected = "Zm8" },
  { plain = "foo", expected = "Zm9v" },
  { plain = "foob", expected = "Zm9vYg" },
  { plain = "fooba", expected = "Zm9vYmE" },
  { plain = "foobar", expected = "Zm9vYmFy" },
}
for _, v in ipairs(rfc_vectors) do
  local dec = test_b64url_decode(v.expected)
  assert_equal(dec, v.plain, "RFC 4648 vector decode for '" .. v.plain .. "'")
end

-- Verify round-trip across various payload lengths (covering 0, 1, 2 modulo 3)
for len = 1, 64 do
  local bytes = {}
  for j = 1, len do
    -- Use safe ASCII bytes (no NUL or control characters)
    bytes[j] = string.char(((j * 31 + 17) % 200) + 33)
  end
  local payload = table.concat(bytes)
  clear_fixture()
  set_mode("missing")
  local req = request("bucket-id-1", payload, "", 200)
  run_script(req)
  local sw = successful_writes()
  assert_equal(#sw, 2, "counter + schedule writes for len " .. len)
  assert_equal(sw[1].key, sw[2].key, "counter and schedule use same key for len " .. len)
  local key = sw[1].key
  assert_equal(key:sub(1, 2), "2.", "key marker 2.")
  local encoded_b64 = key:sub(3)
  assert(not encoded_b64:find("="), "base64url must not contain padding =")
  assert(not encoded_b64:find("%s"), "base64url must not contain whitespace")
  local decoded = test_b64url_decode(encoded_b64)
  assert(decoded ~= nil, "decoded canonical must not be nil")
  assert_contains(decoded, payload, "decoded canonical contains object key payload")
  assert(work_empty(), "codec test left a workspace")
end

print("ingress Lua integration checks: ok")
