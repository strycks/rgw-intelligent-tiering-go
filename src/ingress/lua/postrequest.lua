-- Self-contained ingress postrequest script for Ceph Reef v18.2.5.
-- Records successful GET requests via the rados CLI over pipes (no temporary files).
-- Does not implement EWMA, Worker, Scheduler, Reconciler, or object transitions in this script.
--
-- Setup instructions for required Ceph pools (replicated pools required for OMAP):
--   1. Create replicated pools for counters and scheduling index:
--        ceph osd pool create tiering-cnt 32 32 replicated_mgr
--        ceph osd pool create tiering-schedule 32 32 replicated_mgr
--   2. Enable application tag (e.g., rgw or rados):
--        ceph osd pool application enable tiering-cnt rgw
--        ceph osd pool application enable tiering-schedule rgw
--   3. (Optional) Authorize a dedicated CephX client with access to namespace tiering-v1:
--        ceph auth get-or-create client.rgw.tiering \
--          mon 'allow r' \
--          osd 'allow rwx pool=tiering-cnt namespace=tiering-v1, allow rwx pool=tiering-schedule namespace=tiering-v1' \
--          -o /etc/ceph/ceph.client.rgw.tiering.keyring

-- BEGIN TRUSTED CONFIG
local cfg = {
  enabled = true,
  rados_bin = "/usr/bin/rados",
  timeout_bin = "/usr/bin/timeout",
  ceph_conf = "/etc/ceph/ceph.conf",
  ceph_identity = "client.admin",
  keyring_path = "/opt/rgw-tiering/ceph.client.admin.keyring",
  counter_pool = "tiering-cnt",
  schedule_pool = "tiering-schedule",
  namespace = "tiering-v1",
  shard_count = 1000000,
  bucket_modes = {
      ["01234567-89ab-cdef-0123-456789abcdef.1234.1"] = "unversioned",
  },
  timeout_seconds = 2,
  kill_after_seconds = 1,
  max_identity_bytes = 4096,
  max_capture_bytes = 4096,
  max_value_bytes = 64,
}
-- END TRUSTED CONFIG

local COUNTER_PREFIX = "cnt.shard."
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
-- Fails open and skips execution if credentials (ceph_identity or keyring_path) are still placeholder.
-- The design ceiling is 10 billion shards, but the current routing hash produces only 32-bit (2^32)
-- output, so shard IDs above 4,294,967,295 would never be selected if shard_count exceeded 2^32.
local function config_ok()
  if cfg.ceph_identity == "CHANGE-ME"
      or cfg.keyring_path == "CHANGE-ME" then
    return false
  end
  for _, value in ipairs({
    cfg.rados_bin, cfg.timeout_bin, cfg.ceph_conf, cfg.keyring_path,
  }) do
    if not path(value) then return false end
  end
  for _, value in ipairs({
    cfg.counter_pool, cfg.schedule_pool, cfg.namespace,
  }) do
    if not text(value, false) then return false end
  end
  if not text(cfg.ceph_identity, false) or type(cfg.bucket_modes) ~= "table"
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

-- Executes a fixed RADOS operation (getomapval, setomapval, create) via pipe; captures stdout/stderr merged (2>&1).
-- Reads pipe up to max_capture_bytes; drains to EOF on overflow to prevent child from hanging.
-- On timeout/signal/error, returns rc=nil to signal unknown outcome to caller; writes must never be blindly retried.
local function run_rados(pool, operation, args)
  if operation ~= "getomapval" and operation ~= "setomapval" and operation ~= "create" then
    return nil, nil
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
    if not add(value) then return nil, nil end
  end
  for _, value in ipairs(args) do
    if not add(value) then return nil, nil end
  end
  parts[#parts + 1] = "2>&1"

  local command = table.concat(parts, " ")
  local pipe = io.popen(command, "r")
  if not pipe then return nil, nil end

  local chunks = {}
  local total_len = 0
  local overflow = false
  local read_error = false
  local chunk_size = 4096

  while true do
    local chunk, err = pipe:read(chunk_size)
    if chunk == nil then
      if err ~= nil then
        read_error = true
      end
      break
    end
    if not overflow then
      if total_len + #chunk <= cfg.max_capture_bytes then
        chunks[#chunks + 1] = chunk
        total_len = total_len + #chunk
      else
        local allowed = cfg.max_capture_bytes - total_len
        if allowed > 0 then
          chunks[#chunks + 1] = chunk:sub(1, allowed)
          total_len = total_len + allowed
        end
        overflow = true
      end
    end
  end

  local ok, reason, status = pipe:close()
  local rc = nil
  if ok == true and reason == "exit" and (status == 0 or status == nil) then
    rc = 0
  elseif ok == nil and reason == "exit" and type(status) == "number"
      and status >= 1 and status <= 255 then
    rc = status
  end

  if read_error or overflow then
    return nil, nil
  end
  return rc, table.concat(chunks)
end

-- Distinguishes a missing OMAP key from a missing shard or backend error: exit 1, exact stdout diagnostic.
local function counter_missing(rc, output, pool, oid, key)
  if rc ~= 1 or type(output) ~= "string" then return false end
  local expected = "No such key: " .. pool .. "/" .. oid .. "/" .. key
  return output == expected or output == expected .. "\n"
end

-- Identifies a missing shard object (ENOENT) during getomapval: exit 1, exact stderr diagnostic merged in output.
local function shard_missing(rc, output, pool, oid, key)
  if rc ~= 1 or type(output) ~= "string" then return false end
  local expected = "error getting omap value " .. pool .. "/" .. oid .. "/" .. key
    .. ": (2) No such file or directory"
  return output == expected or output == expected .. "\n"
end

-- Identifies a race condition where the shard object was created concurrently by another request (EEXIST 17).
local function create_eexist(rc, output, pool, oid)
  if rc ~= 1 or type(output) ~= "string" then return false end
  local expected = "error creating " .. pool .. "/" .. oid .. ": (17) File exists"
  return output == expected or output == expected .. "\n"
end

-- Strips exact "Writing to -\n" banner from getomapval output; verifies canonical decimal int64 syntax.
local function parse_counter_output(output)
  local banner = "Writing to -\n"
  if type(output) ~= "string" or output:sub(1, #banner) ~= banner then
    return nil
  end
  local raw = output:sub(#banner + 1)
  if #raw == 0 or #raw > cfg.max_value_bytes then
    return nil
  end
  local digits = raw:match("^([0-9]+)$")
  if not digits or (#digits > 1 and digits:sub(1, 1) == "0") then
    return nil
  end
  local number = tonumber(digits)
  if math.type(number) ~= "integer" or number < 0 then
    return nil
  end
  return raw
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

-- Builds canonical identity from Request.Object.Instance resolved by RGW during GET; encodes key as pure Base64url without prefix.
-- The canonical format contains: u32be tenant, u32be bucket_id, u32be object_name, raw byte kind, u32be instance.
-- No schema byte and no deployment_scope are present in canonical identity.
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

  local parts = {}
  if not append_field(parts, tenant, true)
      or not append_field(parts, bucket_id, false)
      or not append_field(parts, key, false) then
    return nil
  end
  parts[#parts + 1] = kind
  if not append_field(parts, instance, true) then
    return nil
  end
  local canonical = table.concat(parts)
  if #canonical > cfg.max_identity_bytes then return nil end

  local hash = 5381
  for index = 1, #canonical do
    local byte = string.byte(canonical, index)
    hash = (hash * 33 + byte) % 4294967296
  end
  return base64url_no_padding(canonical), hash % cfg.shard_count
end

-- Accepts only successful data GET requests (200/206); HEAD, LIST, 304, and errors fail open before shell I/O.
-- Requires Request.HTTP.Method == "GET"; missing, nil, or non-string HTTP method fails open without guessing.
local function eligible_get(request)
  if type(request) ~= "table" or request.RGWOp ~= "get_obj"
      or type(request.Response) ~= "table"
      or type(request.HTTP) ~= "table"
      or type(request.HTTP.Method) ~= "string"
      or request.HTTP.Method:upper() ~= "GET" then
    return false
  end
  local status = request.Response.HTTPStatusCode
  return status == 200 or status == 206
end

-- Main flow: read counter -> lazy-create shard if missing -> increment counter -> write counter -> write schedule.
local function main()
  if cfg.enabled ~= true or not eligible_get(Request) then return end
  if not int64_capable() then diagnostic("int64_unavailable"); return end
  if not config_ok() then diagnostic("config_invalid"); return end
  local omap_key, shard = make_identity(Request)
  if not omap_key then diagnostic("identity_skipped"); return end

  local counter_oid = COUNTER_PREFIX .. tostring(shard)
  local read_rc, output = run_rados(
    cfg.counter_pool, "getomapval",
    { counter_oid, omap_key, "-" })

  -- If the shard object does not exist, lazy-create an empty object (no OMAP data) and re-read getomapval.
  if shard_missing(read_rc, output, cfg.counter_pool, counter_oid, omap_key) then
    local create_rc, create_out = run_rados(
      cfg.counter_pool, "create", { counter_oid })
    local create_ok = create_rc == 0
      or create_eexist(create_rc, create_out, cfg.counter_pool, counter_oid)
    if not create_ok then
      local unknown = create_rc == nil or create_rc == 124 or create_rc == 137 or (create_rc and create_rc >= 128)
      diagnostic(unknown and "create_unknown" or "create_failed")
      return
    end
    -- Must re-read; do not loop back to create if the second read still reports missing shard.
    read_rc, output = run_rados(
      cfg.counter_pool, "getomapval",
      { counter_oid, omap_key, "-" })
  end

  local old_counter
  if read_rc == 0 then
    old_counter = parse_counter_output(output)
    if not old_counter then
      diagnostic("read_failed")
      return
    end
  elseif counter_missing(read_rc, output, cfg.counter_pool, counter_oid, omap_key) then
    old_counter = "0"
  else
    diagnostic("read_failed")
    return
  end

  local next_counter = increment_counter(old_counter)
  if not next_counter then diagnostic("counter_invalid"); return end
  local write_rc = run_rados(
    cfg.counter_pool, "setomapval",
    { counter_oid, omap_key, next_counter })
  if write_rc ~= 0 then
    local unknown = write_rc == nil or write_rc == 124 or write_rc == 137 or (write_rc and write_rc >= 128)
    diagnostic(unknown and "counter_unknown" or "counter_failed")
    return
  end

  local day = os.date("!%Y-%m-%d")
  if type(day) ~= "string" then diagnostic("schedule_failed"); return end
  -- Use ! to retrieve UTC date at recording time; schedule is a due bucket for the Scheduler/Worker.
  -- Schedule marker value is exactly one ASCII byte '1' (0x31).
  local schedule_oid = "day." .. day .. ".shard." .. tostring(shard)
  local schedule_rc = run_rados(
    cfg.schedule_pool, "setomapval",
    { schedule_oid, omap_key, "1" })
  if schedule_rc ~= 0 then diagnostic("schedule_failed") end
end

-- Fail-open boundary: tracking errors must never modify the client HTTP response.
local ok = pcall(main)
if not ok then diagnostic("tracking_exception") end
