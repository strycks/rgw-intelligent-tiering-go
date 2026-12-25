-- SPDX-License-Identifier: LGPL-2.1-or-later
-- RGW Lua postrequest access tracking adapter (v3)
--
-- This script executes in Ceph RGW Lua postrequest context.
-- It forwards successful access events (GET, PUT, CopyObject destination, CompleteMultipartUpload; see
-- docs/PLANS/ingress/PLAN_v4.md §3) to the internal Ingress service
-- via the native C module rgw_tiering_sender over an AF_UNIX datagram socket.
--
-- Placement rule checking, operation filtering, binary packet encoding,
-- and non-blocking datagram transmission are executed in C to minimize overhead.
-- This Lua script serves as a robust fail-open boundary (pcall).

-- BEGIN TRUSTED CONFIG
local cfg = {
  enabled = true,
  native_module_path = "/opt/rgw-tiering/rgw_tiering_sender.so",
  socket_path = "/run/rgw-tiering/access.sock",
  max_identity_bytes = 4096,
}
-- END TRUSTED CONFIG

local function run_tracking(req)
  if not cfg.enabled then
    return false, "disabled"
  end

  if not cfg.native_module_path or cfg.native_module_path == "CHANGE-ME" then
    return false, "unconfigured_module_path"
  end

  -- Dynamically load the native C module
  local loader, err = package.loadlib(cfg.native_module_path, "luaopen_rgw_tiering_sender")
  if not loader then
    return false, "loader_failed: " .. tostring(err)
  end

  local native = loader()
  if type(native) ~= "table" or type(native.record_access) ~= "function" then
    return false, "invalid_native_module_interface"
  end

  -- Delegate placement rule filtering, identity extraction, and non-blocking socket send to C
  local ok, code, errno_val = native.record_access(req, cfg)
  return ok, code, errno_val
end

-- Fail-open boundary: never alter, delay, or disrupt the client's S3 response
local pcall_ok, result, code, errno_val = pcall(run_tracking, Request)
if not pcall_ok then
  -- Fail-open silently in production
end
