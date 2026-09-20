-- Self-contained ingress postrequest script for Ceph Reef v18.2.5.
-- Records successful GET requests via the rados CLI. Does not implement EWMA,
-- Worker, Scheduler, Reconciler, or object transitions in this script.

-- BEGIN TRUSTED CONFIG
local cfg = {
  enabled = true,
  rados_bin = "/usr/bin/rados",
  timeout_bin = "/usr/bin/timeout",
  mktemp_bin = "/usr/bin/mktemp",
  ceph_conf = "/etc/ceph/ceph.conf",
  ceph_identity = "client.rgw-tier-ingress",
  keyring_path = "/var/lib/ceph/radosgw/ceph-rgw.example.rgw-1.abcdef/keyring",
  counter_pool = "tiering-cnt-cli-v1",
  schedule_pool = "tiering-schedule-cli-v1",
  namespace = "tiering-cli-v1",
  shard_count = 1000000,
  deployment_scope = "reef-proto",
  bucket_modes = {
      ["01234567-89ab-cdef-0123-456789abcdef.1234.1"] = "unversioned",
  },
  temp_root = "/run/rgw-tiering/ingress",
  timeout_seconds = 2,
  kill_after_seconds = 1,
  max_identity_bytes = 4096,
  max_capture_bytes = 4096,
  max_value_bytes = 64,
}
-- END TRUSTED CONFIG

local COUNTER_PREFIX = "cnt.cli.v1.shard."
local B64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

-- Emits a short diagnostic to RGW debug logs if RGWDebugLog is available; GET continues normally.
local function diagnostic(message)
  if type(RGWDebugLog) == "function" then
    RGWDebugLog("tiering-ingress: " .. tostring(message):sub(1, 160))
  end
end

-- Validates string inputs and rejects NUL bytes to prevent shell command injection or truncation.
local function text(value, allow_empty)
  return type(value) == "string"
    and (allow_empty or #value > 0)
    and not value:find(string.char(0), 1, true)
end

-- Validates a trusted absolute path that does not contain newlines.
local function path(value)
  return text(value, false)
    and value:sub(1, 1) == "/"
    and value ~= "/"
    and not value:find("\n", 1, true)
    and not value:find("\r", 1, true)
end

-- Accepts only native Lua integers; shard_count must not become a float to prevent modulo errors.
local function integer(value)
  return type(value) == "number"
    and math.type(value) == "integer"
    and value >= 1 and value == math.floor(value) and value < math.huge
end

-- Validates a finite positive timeout value.
local function finite_positive(value)
  return type(value) == "number" and value > 0 and value == value
    and value ~= math.huge and value ~= -math.huge
end

-- Capability guard confirming native signed 64-bit integer support before performing shell I/O.
local function int64_capable()
  return type(math.type) == "function"
    and math.type(math.maxinteger) == "integer"
    and tostring(math.maxinteger) == "9223372036854775807"
end

-- Validates configuration constants before execution; bounds shard_count within 32-bit range.
-- The design ceiling is 10 billion shards, but the current routing hash produces only 32-bit (2^32)
-- output, so shard IDs above 4,294,967,295 would never be selected if shard_count exceeded 2^32.
local function config_ok()
  for _, value in ipairs({
    cfg.rados_bin, cfg.timeout_bin, cfg.mktemp_bin, cfg.ceph_conf,
    cfg.keyring_path, cfg.temp_root,
  }) do
    if not path(value) then return false end
  end
  for _, value in ipairs({
    cfg.counter_pool, cfg.schedule_pool, cfg.namespace, cfg.deployment_scope,
  }) do
    if not text(value, false) then return false end
  end
  if not text(cfg.ceph_identity, false) or type(cfg.bucket_modes) ~= "table"
      or cfg.deployment_scope == "CHANGE-ME"
      or not integer(cfg.shard_count) or cfg.shard_count > 4294967296
      or not integer(cfg.max_identity_bytes)
      or not integer(cfg.max_capture_bytes)
      or not integer(cfg.max_value_bytes)
      or not finite_positive(cfg.timeout_seconds)
      or not finite_positive(cfg.kill_after_seconds) then
    return false
  end
  return true
end

-- Quotes a single argument in POSIX single quotes; prevents shell injection from request or key data.
local function quote(value)
  if not text(value, true) then return nil end
  return "'" .. value:gsub("'", "'\\''") .. "'"
end

-- Encodes Base64url (RFC 4648 section 5) without padding '=' directly on canonical bytes.
-- Remaining pad bits when length % 3 is 1 or 2 are guaranteed to be zero.
local function base64url_no_padding(s)
  local out = {}
  local len = #s
  local i = 1
  while i <= len - 2 do
    local b1, b2, b3 = string.byte(s, i, i + 2)
    local n = b1 * 65536 + b2 * 256 + b3
    local c1 = (math.floor(n / 262144) % 64) + 1
    local c2 = (math.floor(n / 4096) % 64) + 1
    local c3 = (math.floor(n / 64) % 64) + 1
    local c4 = (n % 64) + 1
    out[#out + 1] = B64URL:sub(c1, c1) .. B64URL:sub(c2, c2)
      .. B64URL:sub(c3, c3) .. B64URL:sub(c4, c4)
    i = i + 3
  end
  local rem = len - i + 1
  if rem == 1 then
    local b1 = string.byte(s, i)
    local n = b1 * 65536
    local c1 = (math.floor(n / 262144) % 64) + 1
    local c2 = (math.floor(n / 4096) % 64) + 1
    out[#out + 1] = B64URL:sub(c1, c1) .. B64URL:sub(c2, c2)
  elseif rem == 2 then
    local b1, b2 = string.byte(s, i, i + 1)
    local n = b1 * 65536 + b2 * 256
    local c1 = (math.floor(n / 262144) % 64) + 1
    local c2 = (math.floor(n / 4096) % 64) + 1
    local c3 = (math.floor(n / 64) % 64) + 1
    out[#out + 1] = B64URL:sub(c1, c1) .. B64URL:sub(c2, c2) .. B64URL:sub(c3, c3)
  end
  return table.concat(out)
end

-- Reads small files with a size limit; an empty file returns "", whereas open/read errors return nil.
-- Empty file is distinct from read error: prevents an empty stderr from being classified as an error.
local function read_small_file(filename, limit)
  local file = io.open(filename, "rb")
  if not file then return nil end
  local value = file:read(limit + 1)
  if value == nil then
    if file:seek("end") == 0 then
      value = ""
    else
      file:close()
      return nil
    end
  end
  local closed = file:close()
  if not closed or #value > limit then return nil end
  return value
end

-- Clears the value file before each getomapval to avoid reading stale data; absent file succeeds.
local function clear_value_file(filename)
  local file = io.open(filename, "rb")
  if not file then return true end
  file:close()
  return os.remove(filename) ~= nil
end

-- Creates a private request directory via mktemp with umask 077; verifies containment in temp_root.
local function create_workspace()
  local mktemp, root = quote(cfg.mktemp_bin), quote(cfg.temp_root)
  if not mktemp or not root then return nil end
  local pipe = io.popen("umask 077; " .. mktemp .. " -d -p " .. root, "r")
  if not pipe then return nil end
  local output = pipe:read("*a")
  pipe:close()
  if type(output) ~= "string" then return nil end
  if output:sub(-1) == "\n" then output = output:sub(1, -2) end
  local prefix = cfg.temp_root
  if prefix:sub(-1) ~= "/" then prefix = prefix .. "/" end
  if output == "" or output == cfg.temp_root
      or output:sub(1, #prefix) ~= prefix
      or output:find("\n", 1, true) or output:find("\r", 1, true)
      or output:find("/../", 1, true) or output:sub(-3) == "/.." then
    return nil
  end
  return {
    path = output,
    value = output .. "/value",
    out = output .. "/out",
    err = output .. "/err",
  }
end

-- Executes a fixed RADOS operation (getomapval, setomapval, create); returns exit code, stdout, stderr.
-- On timeout (124/137), the write may have committed on the OSD, so the caller must never retry blindly.
local function run_rados(pool, operation, args, workspace)
  if operation ~= "getomapval" and operation ~= "setomapval" and operation ~= "create" then
    return nil
  end
  local parts = { "LC_ALL=C" }
  local function add(value)
    local quoted = quote(value)
    if not quoted then return false end
    parts[#parts + 1] = quoted
    return true
  end
  for _, value in ipairs({
    cfg.timeout_bin, "--kill-after=" .. tostring(cfg.kill_after_seconds),
    tostring(cfg.timeout_seconds), cfg.rados_bin,
    "--conf", cfg.ceph_conf, "--name", cfg.ceph_identity,
    "--keyring", cfg.keyring_path, "-p", pool, "-N", cfg.namespace,
    operation,
  }) do
    if not add(value) then return nil end
  end
  for _, value in ipairs(args) do
    if not add(value) then return nil end
  end
  parts[#parts + 1] = ">"
  if not add(workspace.out) then return nil end
  parts[#parts + 1] = "2>"
  if not add(workspace.err) then return nil end

  local pipe = io.popen(table.concat(parts, " ")
    .. "; rc=$?; printf '%s\\n' \"$rc\"", "r")
  if not pipe then return nil end
  local status_text = pipe:read("*a")
  pipe:close()
  local stdout = read_small_file(workspace.out, cfg.max_capture_bytes)
  local stderr = read_small_file(workspace.err, cfg.max_capture_bytes)
  if stdout == nil or stderr == nil then return nil, stdout, stderr end
  local digits = type(status_text) == "string"
    and status_text:match("^(%d+)\n?$")
  local code = digits and tonumber(digits)
  if not code or code > 255 or code ~= math.floor(code) then
    return nil, stdout, stderr
  end
  return code, stdout, stderr
end

-- Distinguishes a missing OMAP key from a missing shard or backend error: exit 1, empty stderr, exact stdout.
local function counter_missing(rc, stdout, stderr, pool, oid, key)
  if rc ~= 1 or type(stdout) ~= "string" or stderr ~= "" then return false end
  local expected = "No such key: " .. pool .. "/" .. oid .. "/" .. key
  return stdout == expected or stdout == expected .. "\n"
end

-- Identifies a missing shard object (ENOENT) during getomapval: exit 1, empty stdout, exact stderr diagnostic.
local function shard_missing(rc, stdout, stderr, pool, oid, key)
  if rc ~= 1 or stdout ~= "" or type(stderr) ~= "string" then return false end
  local expected = "error getting omap value " .. pool .. "/" .. oid .. "/" .. key
    .. ": (2) No such file or directory"
  return stderr == expected or stderr == expected .. "\n"
end

-- Identifies a race condition where the shard object was created concurrently by another request (EEXIST 17).
local function create_eexist(rc, stdout, stderr, pool, oid)
  if rc ~= 1 or stdout ~= "" or type(stderr) ~= "string" then return false end
  local expected = "error creating " .. pool .. "/" .. oid .. ": (17) File exists"
  return stderr == expected or stderr == expected .. "\n"
end

-- Increments a signed 64-bit integer counter; checks canonical decimal format and guards against INT64_MAX overflow before +1.
local function increment_counter(value)
  local digits = type(value) == "string" and value:match("^([0-9]+)$")
  if not digits or (#digits > 1 and digits:sub(1, 1) == "0") then
    return nil
  end
  local number = tonumber(digits)
  if math.type(number) ~= "integer"
      or number < 0
      or number == math.maxinteger then
    return nil
  end
  return tostring(number + 1)
end

-- Appends one field prefixed with big-endian u32 length to the canonical identity.
local function append_field(parts, value, allow_empty)
  if not text(value, allow_empty) or #value > 4294967295 then return false end
  local length = #value
  parts[#parts + 1] = string.char(
    math.floor(length / 16777216) % 256,
    math.floor(length / 65536) % 256,
    math.floor(length / 256) % 256, length % 256)
  parts[#parts + 1] = value
  return true
end

-- Builds canonical identity from Request.Object.Instance resolved by RGW during GET; encodes key as '2.' + Base64url.
-- The 32-bit DJB hash is computed over canonical raw bytes to preserve stable shard routing.
local function make_identity(request)
  if type(request) ~= "table" or type(request.Bucket) ~= "table"
      or type(request.Object) ~= "table" then return nil end
  local bucket, object = request.Bucket, request.Object
  local tenant = bucket.Tenant
  if tenant == nil then tenant = "" end
  local bucket_id = bucket.Id
  if type(bucket_id) ~= "string" or #bucket_id == 0 then bucket_id = bucket.Marker end
  local key, instance = object.Name, object.Instance
  if not text(tenant, true) or not text(bucket_id, false)
      or not text(key, false) or not text(instance, true) then return nil end

  -- A nonempty instance represents the resolved version; an empty instance requires trusted bucket_modes.
  -- "null" or unconfigured empty instance must be skipped to avoid tracking an ambiguous incarnation.
  local kind
  if #instance > 0 and instance ~= "null" then kind = "v"
  elseif #instance == 0 and cfg.bucket_modes[bucket_id] == "unversioned" then kind = "u"
  else return nil end

  local parts = { string.char(1) }
  if not append_field(parts, cfg.deployment_scope, false)
      or not append_field(parts, tenant, true)
      or not append_field(parts, bucket_id, false)
      or not append_field(parts, key, false)
      or not append_field(parts, instance, true) then
    return nil
  end
  table.insert(parts, #parts - 1, kind)
  local canonical = table.concat(parts)
  if #canonical > cfg.max_identity_bytes then return nil end

  local hash = 5381
  for index = 1, #canonical do
    local byte = string.byte(canonical, index)
    hash = (hash * 33 + byte) % 4294967296
  end
  return "2." .. base64url_no_padding(canonical), hash % cfg.shard_count
end

-- Accepts only successful data GET requests (200/206); HEAD, LIST, 304, and errors fail open before shell I/O.
local function eligible_get(request)
  if type(request) ~= "table" or request.RGWOp ~= "get_obj"
      or type(request.Response) ~= "table" then return false end
  local status = request.Response.HTTPStatusCode
  return status == 200 or status == 206
end

-- Deletes exactly the 3 temporary files and current request directory; never performs recursive deletion elsewhere.
local function cleanup(workspace)
  if not workspace then return true end
  os.remove(workspace.value)
  os.remove(workspace.out)
  os.remove(workspace.err)
  local directory = quote(workspace.path)
  if not directory then return false end
  local status, reason, code = os.execute("rmdir -- " .. directory)
  local ok = status ~= nil and status ~= false
  return ok
    and (type(status) ~= "number" or status == 0)
    and (reason == nil or reason == "exit")
    and (code == nil or code == 0)
end

local workspace

-- Main flow: read counter -> lazy-create shard if missing -> increment counter -> write counter -> write schedule.
local function main()
  if cfg.enabled ~= true or not eligible_get(Request) then return end
  if not int64_capable() then diagnostic("int64_unavailable"); return end
  if not config_ok() then diagnostic("config_invalid"); return end
  local omap_key, shard = make_identity(Request)
  if not omap_key then diagnostic("identity_skipped"); return end
  workspace = create_workspace()
  if not workspace then diagnostic("workspace_failed"); return end

  local counter_oid = COUNTER_PREFIX .. tostring(shard)
  local read_rc, stdout, stderr = run_rados(
    cfg.counter_pool, "getomapval",
    { counter_oid, omap_key, workspace.value }, workspace)

  -- If the shard object does not exist, lazy-create an empty object (no OMAP data) and re-read getomapval.
  if shard_missing(read_rc, stdout, stderr, cfg.counter_pool, counter_oid, omap_key) then
    local create_rc, c_out, c_err = run_rados(
      cfg.counter_pool, "create", { counter_oid }, workspace)
    local create_ok = create_rc == 0
      or create_eexist(create_rc, c_out, c_err, cfg.counter_pool, counter_oid)
    if not create_ok then
      local unknown = create_rc == nil or create_rc == 124 or create_rc == 137
      diagnostic(unknown and "create_unknown" or "create_failed")
      return
    end
    if not clear_value_file(workspace.value) then
      diagnostic("read_failed")
      return
    end
    -- Must re-read; do not loop back to create if the second read still reports missing shard.
    read_rc, stdout, stderr = run_rados(
      cfg.counter_pool, "getomapval",
      { counter_oid, omap_key, workspace.value }, workspace)
  end

  local old_counter
  if read_rc == 0 then
    old_counter = read_small_file(workspace.value, cfg.max_value_bytes)
    if old_counter == nil or old_counter == "" then
      diagnostic("read_failed")
      return
    end
  elseif counter_missing(read_rc, stdout, stderr,
      cfg.counter_pool, counter_oid, omap_key) then
    old_counter = "0"
  else
    diagnostic("read_failed")
    return
  end

  local next_counter = increment_counter(old_counter)
  if not next_counter then diagnostic("counter_invalid"); return end
  local write_rc = run_rados(
    cfg.counter_pool, "setomapval",
    { counter_oid, omap_key, next_counter }, workspace)
  if write_rc ~= 0 then
    local unknown = write_rc == nil or write_rc == 124 or write_rc == 137
    diagnostic(unknown and "counter_unknown" or "counter_failed")
    return
  end

  local day = os.date("!%Y-%m-%d")
  if type(day) ~= "string" then diagnostic("schedule_failed"); return end
  -- Use ! to retrieve UTC date at recording time; schedule is a due bucket for the Scheduler/Worker.
  local schedule_oid = "day." .. day .. ".shard." .. tostring(shard)
  local schedule_rc = run_rados(
    cfg.schedule_pool, "setomapval",
    { schedule_oid, omap_key, "true" }, workspace)
  if schedule_rc ~= 0 then diagnostic("schedule_failed") end
end

-- Fail-open boundary: tracking errors must never modify the client HTTP response.
local ok = pcall(main)
if not cleanup(workspace) then diagnostic("cleanup_failed") end
if not ok then diagnostic("tracking_exception") end
