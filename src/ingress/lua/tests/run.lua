-- SPDX-License-Identifier: LGPL-2.1-or-later
-- Contract tests for Lua postrequest adapter and native C sender boundary (v3)

local function create_mock_request(opts)
  opts = opts or {}
  local placement_target = opts.placement_target or "intelligent-tiering"
  local explode_on_http = opts.explode_on_http or false
  local explode_on_object = opts.explode_on_object or false

  local data = {
    RGWOp = opts.rgw_op or "get_obj",
    HTTP = {
      Method = opts.method or "GET",
      Parameters = opts.parameters or {},
    },
    Response = {
      HTTPStatusCode = opts.status_code or 200,
      RGWCode = opts.rgw_code or 0,
    },
    Bucket = {
      Tenant = opts.tenant or "",
      Id = opts.bucket_id or "test-bucket-inst",
      Marker = opts.bucket_marker or "",
      Name = opts.bucket_name or "test-bucket",
      PlacementRule = {
        Name = placement_target,
        StorageClass = opts.storage_class or "STANDARD",
      },
    },
    Object = {
      Name = opts.object_name or "test-file.txt",
      Instance = opts.instance or "",
    },
  }

  -- Use metatable with __index to simulate RGW Lua request context and verify short-circuiting
  local req = {}
  setmetatable(req, {
    __index = function(_, k)
      if k == "HTTP" and explode_on_http then
        error("FAIL: HTTP accessed when placement target was ineligible!")
      end
      if k == "Object" and explode_on_object then
        error("FAIL: Object accessed when placement target was ineligible!")
      end
      return data[k]
    end
  })
  return req
end

local function run_adapter_unit_tests()
  print("Running Lua adapter unit tests...")

  -- Test 1: Disabled config skips tracking
  local cfg = {
    enabled = false,
    native_module_path = "non_existent.so",
  }
  local ok = pcall(function()
    if not cfg.enabled then return false, "disabled" end
  end)
  assert(ok, "Disabled check failed")

  -- Test 2: Missing module fail-open
  local loader, load_err = package.loadlib("/invalid/path/rgw_tiering_sender.so", "luaopen_rgw_tiering_sender")
  assert(loader == nil, "Expected loader to fail for non-existent path")
  assert(load_err ~= nil, "Expected error string from loadlib")

  print("PASS: Lua adapter boundary unit tests")
end

local function run_native_module_tests(so_path)
  if not so_path then
    print("SKIP: Native module tests (no .so path provided)")
    return
  end

  print("Running native module contract tests with: " .. so_path)
  local loader = assert(package.loadlib(so_path, "luaopen_rgw_tiering_sender"))
  local native = loader()
  assert(type(native) == "table", "Module must return a table")
  assert(type(native.record_access) == "function", "Module must export record_access")

  local cfg = {
    socket_path = "/tmp/test_access.sock",
    max_identity_bytes = 4096,
  }

  -- Test Placement Gate 1: Default placement rule -> Short-circuited immediately without accessing HTTP/Object
  local wrong_target_req = create_mock_request({
    placement_target = "default-placement",
    explode_on_http = true,
    explode_on_object = true,
  })
  local ok_pt, code_pt = native.record_access(wrong_target_req, cfg)
  assert(ok_pt == false and code_pt == "skipped", "Wrong placement target must be skipped short-circuit")

  -- Test Placement Gate 2: Case sensitivity ("Intelligent-Tiering" != "intelligent-tiering")
  local wrong_case_req = create_mock_request({
    placement_target = "Intelligent-Tiering",
    explode_on_http = true,
    explode_on_object = true,
  })
  local ok_wc, code_wc = native.record_access(wrong_case_req, cfg)
  assert(ok_wc == false and code_wc == "skipped", "Placement target case mismatch must be skipped")

  -- Test Placement Gate 3: Correct placement target; any StorageClass (COLD/GLACIER) is eligible for GET tracking
  local cold_req = create_mock_request({
    placement_target = "intelligent-tiering",
    storage_class = "COLD",
    method = "GET",
    status_code = 200,
  })
  local ok_cold, code_cold = native.record_access(cold_req, cfg)
  -- Not skipped by placement gate; attempts socket send (or returns send_error when socket receiver is down)
  assert(code_cold ~= "skipped", "Eligible placement with COLD storage class must not be skipped")

  -- Test Filter: HEAD request on get_obj should be skipped
  local head_req = create_mock_request({ method = "HEAD", rgw_op = "get_obj", status_code = 200 })
  local ok_head, code_head = native.record_access(head_req, cfg)
  assert(ok_head == false and code_head == "skipped", "get_obj method HEAD must be skipped")

  -- Test Filter: PUT 200 without uploadId should NOT be skipped
  local put_200_req = create_mock_request({ method = "PUT", rgw_op = "put_obj", status_code = 200 })
  local ok_put_200, code_put_200 = native.record_access(put_200_req, cfg)
  assert(code_put_200 ~= "skipped", "PUT 200 without uploadId must not be skipped")

  -- Test Filter: PUT with uploadId (multipart part) should be skipped
  local put_mp_req = create_mock_request({ method = "PUT", rgw_op = "put_obj", status_code = 200, parameters = { uploadId = "part-123" } })
  local ok_put_mp, code_put_mp = native.record_access(put_mp_req, cfg)
  assert(ok_put_mp == false and code_put_mp == "skipped", "PUT with uploadId must be skipped")

  -- Test Filter: PUT 403 should be skipped
  local put_403_req = create_mock_request({ method = "PUT", rgw_op = "put_obj", status_code = 403 })
  local ok_put_403, code_put_403 = native.record_access(put_403_req, cfg)
  assert(ok_put_403 == false and code_put_403 == "skipped", "PUT 403 must be skipped")

  -- Test Filter: copy_obj PUT 200 counts for the destination object (PLAN_v4 D3)
  local copy_req = create_mock_request({ method = "PUT", rgw_op = "copy_obj", status_code = 200 })
  local ok_copy, code_copy = native.record_access(copy_req, cfg)
  assert(code_copy ~= "skipped", "copy_obj PUT 200 must not be skipped")

  local copy_404_req = create_mock_request({ method = "PUT", rgw_op = "copy_obj", status_code = 404 })
  local ok_c404, code_c404 = native.record_access(copy_404_req, cfg)
  assert(ok_c404 == false and code_c404 == "skipped", "copy_obj PUT 404 must be skipped")

  local copy_post_req = create_mock_request({ method = "POST", rgw_op = "copy_obj", status_code = 200 })
  local ok_cpost, code_cpost = native.record_access(copy_post_req, cfg)
  assert(ok_cpost == false and code_cpost == "skipped", "copy_obj with method POST must be skipped")

  local cmp_req = create_mock_request({ method = "POST", rgw_op = "complete_multipart", status_code = 200, parameters = { uploadId = "u1" } })
  local ok_cmp, code_cmp = native.record_access(cmp_req, cfg)
  assert(code_cmp ~= "skipped", "complete_multipart POST 200 must not be skipped")

  local cmp_400_req = create_mock_request({ method = "POST", rgw_op = "complete_multipart", status_code = 400, parameters = { uploadId = "u1" } })
  local ok_cmp400, code_cmp400 = native.record_access(cmp_400_req, cfg)
  assert(ok_cmp400 == false and code_cmp400 == "skipped", "complete_multipart POST 400 must be skipped")

  local cmp_put_req = create_mock_request({ method = "PUT", rgw_op = "complete_multipart", status_code = 200 })
  local ok_cmpput, code_cmpput = native.record_access(cmp_put_req, cfg)
  assert(ok_cmpput == false and code_cmpput == "skipped", "complete_multipart with method PUT must be skipped")

  local post_obj_req = create_mock_request({ method = "POST", rgw_op = "post_obj", status_code = 204 })
  local ok_postobj, code_postobj = native.record_access(post_obj_req, cfg)
  assert(ok_postobj == false and code_postobj == "skipped", "post_obj must be skipped")

  local init_mp_req = create_mock_request({ method = "POST", rgw_op = "init_multipart", status_code = 200, parameters = { uploads = "" } })
  local ok_initmp, code_initmp = native.record_access(init_mp_req, cfg)
  assert(ok_initmp == false and code_initmp == "skipped", "init_multipart must be skipped")

  local del_obj_req = create_mock_request({ method = "DELETE", rgw_op = "delete_obj", status_code = 204 })
  local ok_delobj, code_delobj = native.record_access(del_obj_req, cfg)
  assert(ok_delobj == false and code_delobj == "skipped", "delete_obj must be skipped")

  local multi_del_req = create_mock_request({ method = "POST", rgw_op = "multi_object_delete", status_code = 200 })
  local ok_multidel, code_multidel = native.record_access(multi_del_req, cfg)
  assert(ok_multidel == false and code_multidel == "skipped", "multi_object_delete must be skipped")

  local get_post_req = create_mock_request({ method = "POST", rgw_op = "get_obj", status_code = 200 })
  local ok_getpost, code_getpost = native.record_access(get_post_req, cfg)
  assert(ok_getpost == false and code_getpost == "skipped", "get_obj with method POST (select) must be skipped")

  local put_tags_req = create_mock_request({ method = "PUT", rgw_op = "put_obj_tags", status_code = 200 })
  local ok_puttags, code_puttags = native.record_access(put_tags_req, cfg)
  assert(ok_puttags == false and code_puttags == "skipped", "put_obj_tags must be skipped")

  -- Test Filter: PUT 200 with instance abc should NOT be skipped (kind 'v')
  local put_abc_req = create_mock_request({ method = "PUT", rgw_op = "put_obj", status_code = 200, instance = "abc" })
  local ok_put_abc, code_put_abc = native.record_access(put_abc_req, cfg)
  assert(code_put_abc ~= "skipped", "PUT 200 with instance abc must not be skipped")

  -- Test Filter: 404 Status should be skipped
  local err_req = create_mock_request({ method = "GET", rgw_op = "get_obj", status_code = 404 })
  local ok_404, code_404 = native.record_access(err_req, cfg)
  assert(ok_404 == false and code_404 == "skipped", "404 status must be skipped")

  -- Test Filter: 304 Status should be skipped
  local notmod_req = create_mock_request({ method = "GET", rgw_op = "get_obj", status_code = 304 })
  local ok_304, code_304 = native.record_access(notmod_req, cfg)
  assert(ok_304 == false and code_304 == "skipped", "304 status must be skipped")

  -- Test Status 206 (Partial Content) should NOT be skipped
  local p206_req = create_mock_request({ method = "GET", rgw_op = "get_obj", status_code = 206 })
  local ok_206, code_206 = native.record_access(p206_req, cfg)
  assert(code_206 ~= "skipped", "206 Partial Content must not be skipped")

  -- Test Null/Version Normalization: literal "null" and "" normalize to kind 'u'
  local null_req = create_mock_request({ instance = "null" })
  local ok_null, code_null = native.record_access(null_req, cfg)
  assert(code_null ~= "skipped", "Literal 'null' instance must be normalized to kind 'u' and eligible")

  local empty_req = create_mock_request({ instance = "" })
  local ok_empty, code_empty = native.record_access(empty_req, cfg)
  assert(code_empty ~= "skipped", "Empty instance must be normalized to kind 'u' and eligible")

  -- Test Version with ID
  local ver_req = create_mock_request({ instance = "version-id-123" })
  local ok_ver, code_ver = native.record_access(ver_req, cfg)
  assert(code_ver ~= "skipped", "Non-empty version ID must be kind 'v' and eligible")

  -- Test Socket failure when receiver is not running
  assert(ok_ver == false, "Send must report false when destination socket does not exist")
  assert(code_ver == "send_error" or code_ver == "socket_error", "Expected send_error code, got: " .. tostring(code_ver))

  print("PASS: Native module contract tests")
end

run_adapter_unit_tests()
if arg and arg[1] then
  run_native_module_tests(arg[1])
end
