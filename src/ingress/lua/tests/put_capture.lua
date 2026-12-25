-- SPDX-License-Identifier: LGPL-2.1-or-later
-- Purpose: Test helper for sender PUT capture (FIX_v1 §6.5)
-- Sends 2 PUT requests: (1) versioned with instance="abc", (2) unversioned without instance
-- Exits with non-zero if record_access fails.

local so_path = arg[1]
local sock_path = arg[2]
if not so_path or not sock_path then
  io.stderr:write("Usage: put_capture.lua <so> <socket>\n")
  os.exit(1)
end

local loader, err = package.loadlib(so_path, "luaopen_rgw_tiering_sender")
if not loader then
  io.stderr:write("Failed to load native library " .. tostring(so_path) .. ": " .. tostring(err) .. "\n")
  os.exit(1)
end

local native = loader()
if type(native) ~= "table" or type(native.record_access) ~= "function" then
  io.stderr:write("Native library does not export record_access function\n")
  os.exit(1)
end

local cfg = {
  socket_path = sock_path,
  max_identity_bytes = 4096,
}

local function create_mock_request(opts)
  opts = opts or {}
  return {
    RGWOp = opts.rgw_op or "put_obj",
    HTTP = {
      Method = opts.method or "PUT",
      Parameters = opts.parameters or {},
    },
    Response = {
      HTTPStatusCode = opts.status_code or 200,
    },
    Bucket = {
      Tenant = opts.tenant or "mytenant",
      Id = opts.bucket_id or "test-bucket-inst",
      Marker = opts.bucket_marker or "",
      Name = opts.bucket_name or "test-bucket",
      PlacementRule = {
        Name = opts.placement_target or "intelligent-tiering",
        StorageClass = opts.storage_class or "STANDARD",
      },
    },
    Object = {
      Name = opts.object_name or "test-file.txt",
      Instance = opts.instance or "",
    },
  }
end

-- Request 1: PUT 200, no uploadId, instance="abc" (versioned -> kind 'v')
local req1 = create_mock_request({
  method = "PUT",
  rgw_op = "put_obj",
  status_code = 200,
  instance = "abc",
  tenant = "mytenant",
  bucket_id = "test-bucket-inst",
  bucket_name = "test-bucket",
  object_name = "test-file.txt",
})
local ok1, code1 = native.record_access(req1, cfg)
if not ok1 then
  io.stderr:write("Request 1 record_access failed: " .. tostring(code1) .. "\n")
  os.exit(1)
end

-- Request 2: PUT 200, no instance (unversioned -> kind 'u')
local req2 = create_mock_request({
  method = "PUT",
  rgw_op = "put_obj",
  status_code = 200,
  instance = "",
  tenant = "mytenant",
  bucket_id = "test-bucket-inst",
  bucket_name = "test-bucket",
  object_name = "test-file.txt",
})
local ok2, code2 = native.record_access(req2, cfg)
if not ok2 then
  io.stderr:write("Request 2 record_access failed: " .. tostring(code2) .. "\n")
  os.exit(1)
end

os.exit(0)
