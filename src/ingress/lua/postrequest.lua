-- RGW Lua postrequest access tracking adapter (v2)
--
-- This script runs inside Ceph RGW Lua postrequest context.
-- It forwards eligible data GET access events to the external local Ingress service
-- via the native rgw_tiering_sender C module over an AF_UNIX datagram socket.
--
-- All heavy filtering, identity encoding, packet formatting, and socket operations
-- are executed in C. This script serves purely as a safe, fail-open boundary.

-- BEGIN TRUSTED CONFIG
local cfg = {
  enabled = true,
  native_module_path = "/opt/rgw-tiering/rgw_tiering_sender.so",
  socket_path = "/run/rgw-tiering/access.sock",
  max_identity_bytes = 4096,
  bucket_modes = {
    -- Map unversioned bucket IDs to "unversioned" mode:
    -- ["my-bucket-id"] = "unversioned",
  },
}
-- END TRUSTED CONFIG

local function run_tracking(req)
  if not cfg.enabled then
    return false, "disabled"
  end

  if not cfg.native_module_path or cfg.native_module_path == "CHANGE-ME" then
    return false, "unconfigured_module_path"
  end

  -- Load the native C sender module dynamically
  local loader, err = package.loadlib(cfg.native_module_path, "luaopen_rgw_tiering_sender")
  if not loader then
    return false, "loader_failed: " .. tostring(err)
  end

  local native = loader()
  if type(native) ~= "table" or type(native.record_access) ~= "function" then
    return false, "invalid_native_module_interface"
  end

  -- Delegate event filtering, canonical identity encoding, and non-blocking datagram send to C
  local ok, code, errno_val = native.record_access(req, cfg)
  return ok, code, errno_val
end

-- Fail-open boundary: never let tracking logic interrupt or alter client S3 response
local pcall_ok, result, code, errno_val = pcall(run_tracking, Request)
if not pcall_ok then
  -- Fail-open silently in production; optional debug printing can be inspected in lab
end
