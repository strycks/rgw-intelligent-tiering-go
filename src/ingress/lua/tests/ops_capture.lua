-- SPDX-License-Identifier: LGPL-2.1-or-later
-- Purpose: Operation-matrix capture helper for the native access sender (U-LUA-OPS-01).
-- Spec reference: docs/PLANS/ingress/PLAN_v4.md §5.2.
-- Key Invariant: Sends every request of CASES in order and prints one line "<name> <ok> <code>" per request.
-- Boundary: Test helper only; driven by ops_capture_test.go with a real AF_UNIX datagram receiver.

local so_path = arg[1]
local sock_path = arg[2]
if not so_path or not sock_path then
  io.stderr:write("Usage: ops_capture.lua <so> <socket>\n")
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

local function create_mock_request(c)
  return {
    RGWOp = c.op,
    HTTP = {
      Method = c.method,
      Parameters = c.params or {},
    },
    Response = {
      HTTPStatusCode = c.status,
      RGWCode = 0,
    },
    Bucket = {
      Tenant = "",
      Id = "ops-inst",
      Marker = "",
      Name = "ops-bucket",
      PlacementRule = {
        Name = c.placement or "intelligent-tiering",
        StorageClass = "STANDARD",
      },
    },
    Object = {
      Name = "obj-" .. c.name,
      Instance = c.instance or "",
    },
  }
end

local CASES = {
  { name = "s01", op = "get_obj", method = "GET", status = 200 },
  { name = "k01", op = "put_obj", method = "PUT", status = 200, params = { uploadId = "u2" } },
  { name = "s02", op = "get_obj", method = "GET", status = 206 },
  { name = "k02", op = "copy_obj", method = "PUT", status = 403 },
  { name = "s03", op = "put_obj", method = "PUT", status = 200 },
  { name = "k03", op = "copy_obj", method = "PUT", status = 404 },
  { name = "s04", op = "copy_obj", method = "PUT", status = 200 },
  { name = "k04", op = "copy_obj", method = "POST", status = 200 },
  { name = "s05", op = "copy_obj", method = "PUT", status = 200, instance = "vc1" },
  { name = "k05", op = "complete_multipart", method = "POST", status = 400, params = { uploadId = "u3" } },
  { name = "s06", op = "complete_multipart", method = "POST", status = 200, params = { uploadId = "u4" } },
  { name = "k06", op = "complete_multipart", method = "PUT", status = 200 },
  { name = "s07", op = "complete_multipart", method = "POST", status = 200, instance = "vm1", params = { uploadId = "u5" } },
  { name = "k07", op = "post_obj", method = "POST", status = 204 },
  { name = "s08", op = "put_obj", method = "PUT", status = 200, instance = "null" },
  { name = "k08", op = "post_obj", method = "POST", status = 200 },
  { name = "k09", op = "post_obj", method = "POST", status = 201 },
  { name = "k10", op = "init_multipart", method = "POST", status = 200, params = { uploads = "" } },
  { name = "k11", op = "abort_multipart", method = "DELETE", status = 204, params = { uploadId = "u6" } },
  { name = "k12", op = "list_multipart", method = "GET", status = 200, params = { uploadId = "u7" } },
  { name = "k13", op = "delete_obj", method = "DELETE", status = 204 },
  { name = "k14", op = "multi_object_delete", method = "POST", status = 200, params = { delete = "" } },
  { name = "k15", op = "get_obj", method = "HEAD", status = 200 },
  { name = "k16", op = "get_obj", method = "POST", status = 200 },
  { name = "k17", op = "get_obj_tags", method = "GET", status = 200, params = { tagging = "" } },
  { name = "k18", op = "put_obj_tags", method = "PUT", status = 200, params = { tagging = "" } },
  { name = "k19", op = "get_acls", method = "GET", status = 200, params = { acl = "" } },
  { name = "k20", op = "copy_obj", method = "PUT", status = 200, placement = "default-placement" },
  { name = "k21", op = "get_obj", method = "GET", status = 304 },
}

for _, c in ipairs(CASES) do
  local req = create_mock_request(c)
  local ok, code = native.record_access(req, cfg)
  print(c.name .. " " .. tostring(ok) .. " " .. tostring(code))
end

os.exit(0)
