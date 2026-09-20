-- Self-contained ingress postrequest script for Ceph Reef v18.2.5.
-- Tracks successful GET requests using native librados CAS module (rgw_tiering_rados.so).
-- Avoids shell/CLI processes and eliminates blind read-modify-write lost-update races.
-- Does not implement EWMA, Worker, Scheduler, Reconciler, or object transitions in this script.
--
-- Setup instructions for required Ceph pools (replicated pools required for OMAP):
--   1. Create replicated pools for counters and scheduling index:
--        ceph osd pool create tiering-cnt 32 32 replicated_mgr
--        ceph osd pool create tiering-schedule 32 32 replicated_mgr
--   2. Enable application tag (e.g., rgw or rados):
--        ceph osd pool application enable tiering-cnt rgw
--        ceph osd pool application enable tiering-schedule rgw
--   3. Authorize dedicated CephX client with access to namespace tiering-v1:
--        ceph auth get-or-create client.rgw.tiering \
--          mon 'allow r' \
--          osd 'allow rwx pool=tiering-cnt namespace=tiering-v1, allow rwx pool=tiering-schedule namespace=tiering-v1' \
--          -o /etc/ceph/ceph.client.rgw.tiering.keyring

-- BEGIN TRUSTED CONFIG
local cfg = {
  enabled = true,
  native_module_path = "CHANGE-ME",
  ceph_cluster = "ceph",
  ceph_conf = "/etc/ceph/ceph.conf",
  ceph_identity = "CHANGE-ME",
  keyring_path = "CHANGE-ME",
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
    -- ["bucket-id"] = "unversioned",
  },
}
-- END TRUSTED CONFIG

local B64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

-- Emits a bounded diagnostic to RGW debug log if available; normal GET execution is never interrupted.
local function diagnostic(message)
  if type(RGWDebugLog) == "function" then
    RGWDebugLog("tiering-ingress: " .. tostring(message):sub(1, 160))
  end
end

-- Validates string inputs and rejects NUL bytes to prevent truncation or malformed boundaries.
local function text(value, allow_empty)
  return type(value) == "string"
    and (allow_empty or #value > 0)
    and not value:find(string.char(0), 1, true)
end

-- Validates a trusted absolute path inside the RGW container without newlines or NUL.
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
    and value >= 0 and value == math.floor(value) and value < math.huge
end

-- Validates a finite positive number used for timeouts.
local function finite_positive(value)
  return type(value) == "number" and value > 0 and value == value
    and value ~= math.huge and value ~= -math.huge
end

-- Capability guard confirming native signed 64-bit integer support in Lua before running.
local function int64_capable()
  return type(math.type) == "function"
    and math.type(math.maxinteger) == "integer"
    and tostring(math.maxinteger) == "9223372036854775807"
end

-- Validates trusted configuration constants before execution.
-- Fails open if operator placeholders remain or if parameters violate contract bounds.
-- Shard count is bounded to 4294967296 (2^32) because the DJB hash produces a 32-bit integer.
local function config_ok()
  if cfg.native_module_path == "CHANGE-ME"
      or cfg.ceph_identity == "CHANGE-ME"
      or cfg.keyring_path == "CHANGE-ME" then
    return false
  end
  for _, p in ipairs({ cfg.native_module_path, cfg.ceph_conf, cfg.keyring_path }) do
    if not path(p) then return false end
  end
  for _, str in ipairs({ cfg.ceph_cluster, cfg.ceph_identity, cfg.counter_pool, cfg.schedule_pool, cfg.namespace }) do
    if not text(str, false) then return false end
  end
  if not integer(cfg.shard_count) or cfg.shard_count < 1 or cfg.shard_count > 4294967296 then
    return false
  end
  if not integer(cfg.cas_retry_limit) or cfg.cas_retry_limit < 0 then
    return false
  end
  if not integer(cfg.cas_backoff_base_us) or cfg.cas_backoff_base_us < 0 then
    return false
  end
  if not integer(cfg.cas_backoff_max_us) or cfg.cas_backoff_max_us < cfg.cas_backoff_base_us then
    return false
  end
  if not finite_positive(cfg.rados_osd_op_timeout_seconds)
      or not finite_positive(cfg.rados_mon_op_timeout_seconds) then
    return false
  end
  if not integer(cfg.max_identity_bytes) or cfg.max_identity_bytes < 1 then
    return false
  end
  return true
end

-- Encodes an integer into a 4-byte big-endian unsigned integer prefix.
local function u32be(n)
  local b1 = math.floor(n / 16777216) % 256
  local b2 = math.floor(n / 65536) % 256
  local b3 = math.floor(n / 256) % 256
  local b4 = n % 256
  return string.char(b1, b2, b3, b4)
end

-- Encodes raw canonical bytes into unpadded Base64url (RFC 4648 §5).
local function b64url_encode(bytes)
  local len = #bytes
  local parts = {}
  local i = 1
  while i <= len - 2 do
    local b1, b2, b3 = bytes:byte(i, i + 2)
    local n = b1 * 65536 + b2 * 256 + b3
    local c1 = math.floor(n / 262144) % 64 + 1
    local c2 = math.floor(n / 4096) % 64 + 1
    local c3 = math.floor(n / 64) % 64 + 1
    local c4 = n % 64 + 1
    parts[#parts + 1] = B64URL:sub(c1, c1) .. B64URL:sub(c2, c2)
      .. B64URL:sub(c3, c3) .. B64URL:sub(c4, c4)
    i = i + 3
  end
  local remaining = len - i + 1
  if remaining == 1 then
    local b1 = bytes:byte(i)
    local n = b1 * 65536
    local c1 = math.floor(n / 262144) % 64 + 1
    local c2 = math.floor(n / 4096) % 64 + 1
    parts[#parts + 1] = B64URL:sub(c1, c1) .. B64URL:sub(c2, c2)
  elseif remaining == 2 then
    local b1, b2 = bytes:byte(i, i + 1)
    local n = b1 * 65536 + b2 * 256
    local c1 = math.floor(n / 262144) % 64 + 1
    local c2 = math.floor(n / 4096) % 64 + 1
    local c3 = math.floor(n / 64) % 64 + 1
    parts[#parts + 1] = B64URL:sub(c1, c1) .. B64URL:sub(c2, c2) .. B64URL:sub(c3, c3)
  end
  return table.concat(parts)
end

-- Computes 32-bit unsigned DJB hash over canonical identity bytes.
local function djb32(bytes)
  local hash = 5381
  for i = 1, #bytes do
    hash = (hash * 33 + bytes:byte(i)) % 4294967296
  end
  return hash
end

-- Resolves object identity and version semantics from the postrequest Request table.
-- Reef resolves Object.Instance to the actual served version during read preparation,
-- so GET without ?versionId correctly reads the resolved instance.
-- For empty instances, only explicit bucket_modes configuration marks the object unversioned ('u').
local function make_identity(request)
  local tenant = (request.Bucket and request.Bucket.Tenant) or ""
  local bucket = (request.Bucket and request.Bucket.Id)
  if not bucket or bucket == "" then
    bucket = (request.Bucket and request.Bucket.Marker) or ""
  end
  local key = (request.Object and request.Object.Name) or ""
  local instance = (request.Object and request.Object.Instance) or ""

  if not text(bucket, false) or not text(key, false) then
    diagnostic("identity_skipped")
    return nil
  end

  local version_kind
  if instance ~= "" and instance ~= "null" then
    version_kind = "v"
  elseif instance == "" and cfg.bucket_modes and cfg.bucket_modes[bucket] == "unversioned" then
    version_kind = "u"
    instance = ""
  else
    diagnostic("identity_skipped")
    return nil
  end

  local canonical = u32be(#tenant) .. tenant
    .. u32be(#bucket) .. bucket
    .. u32be(#key) .. key
    .. version_kind
    .. u32be(#instance) .. instance

  if #canonical > cfg.max_identity_bytes then
    diagnostic("identity_skipped")
    return nil
  end

  local omap_key = b64url_encode(canonical)
  local shard = djb32(canonical) % cfg.shard_count
  return omap_key, shard
end

-- Checks whether the incoming request is an eligible successful data GET.
-- Filters out HEAD, LIST, 304, error responses, and non-GET HTTP methods before loading native module.
local function eligible_get(request)
  if not cfg.enabled then return false end
  if not request or type(request) ~= "table" then return false end
  local res = request.Response
  if not res or (res.HTTPStatusCode ~= 200 and res.HTTPStatusCode ~= 206) then
    return false
  end
  if request.RGWOp ~= "get_obj" then
    return false
  end
  local http = request.HTTP
  if not http or type(http.Method) ~= "string" or http.Method:upper() ~= "GET" then
    return false
  end
  return true
end

-- Main postrequest tracking flow with explicit per-request client lifecycle.
local client
local function main()
  if not eligible_get(Request) then
    return
  end

  if not int64_capable() then
    diagnostic("int64_unavailable")
    return
  end

  if not config_ok() then
    diagnostic("config_invalid")
    return
  end

  local omap_key, shard = make_identity(Request)
  if not omap_key then
    return
  end

  -- Load native C module using absolute path and fixed symbol
  local loader, load_err = package.loadlib(cfg.native_module_path, "luaopen_rgw_tiering_rados")
  if not loader then
    diagnostic("module_load_failed: " .. tostring(load_err):sub(1, 80))
    return
  end

  local native = loader()
  if type(native) ~= "table" or type(native.open) ~= "function" then
    diagnostic("module_load_failed: invalid_module_table")
    return
  end

  local opened, open_code, open_errno = native.open({
    cluster = cfg.ceph_cluster,
    conf_path = cfg.ceph_conf,
    client_name = cfg.ceph_identity,
    keyring_path = cfg.keyring_path,
    counter_pool = cfg.counter_pool,
    schedule_pool = cfg.schedule_pool,
    namespace = cfg.namespace,
    osd_op_timeout_seconds = cfg.rados_osd_op_timeout_seconds,
    mon_op_timeout_seconds = cfg.rados_mon_op_timeout_seconds,
    backoff_base_us = cfg.cas_backoff_base_us,
    backoff_max_us = cfg.cas_backoff_max_us,
    max_identity_bytes = cfg.max_identity_bytes,
  })

  if not opened then
    diagnostic("open_failed: " .. tostring(open_code) .. " " .. tostring(open_errno))
    return
  end
  client = opened

  -- Atomic counter CAS on counter shard object (cnt.shard.M)
  local counter_oid = "cnt.shard." .. tostring(shard)
  local new_value, inc_code, inc_errno = client:atomic_increment(counter_oid, omap_key, cfg.cas_retry_limit)
  if not new_value then
    diagnostic("counter_failed: " .. tostring(inc_code) .. " " .. tostring(inc_errno))
    return
  end

  -- Upsert UTC day schedule marker after counter CAS success (day.YYYY-MM-DD.shard.M)
  local day_oid = "day." .. os.date("!%Y-%m-%d") .. ".shard." .. tostring(shard)
  local ok, sched_code, sched_errno = client:upsert_schedule(day_oid, omap_key)
  if not ok then
    diagnostic("schedule_failed: " .. tostring(sched_code) .. " " .. tostring(sched_errno))
  end
end

-- Outer protected boundary guarantees explicit client closure and fail-open behavior.
local ok, err = pcall(main)
if client then
  client:close()
end
if not ok then
  diagnostic("tracking_exception: " .. tostring(err):sub(1, 80))
end
