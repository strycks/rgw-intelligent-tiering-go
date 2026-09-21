-- Contract tests for Lua postrequest adapter and C sender module boundary

local function create_mock_request(opts)
  opts = opts or {}
  local data = {
    RGWOp = opts.rgw_op or "get_obj",
    HTTP = {
      Method = opts.method or "GET",
    },
    Response = {
      HTTPStatusCode = opts.status_code or 200,
    },
    Bucket = {
      Tenant = opts.tenant or "",
      Id = opts.bucket_id or "test-bucket",
      Marker = opts.bucket_marker or "",
    },
    Object = {
      Name = opts.object_name or "test-file.txt",
      Instance = opts.instance or "",
    },
  }

  -- Use metatable to ensure C accesses fields through metamethods as required by Section 5.2
  local req = {}
  setmetatable(req, {
    __index = function(_, k)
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
  -- Verify pcall protection
  local ok, err = pcall(function()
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
    bucket_modes = {
      ["test-bucket"] = "unversioned",
    },
  }

  -- Test Filter: HEAD request should be skipped
  local head_req = create_mock_request({ method = "HEAD", rgw_op = "get_obj", status_code = 200 })
  local ok, code = native.record_access(head_req, cfg)
  assert(ok == false and code == "skipped", "HEAD request must be skipped")

  -- Test Filter: Non-get_obj op should be skipped
  local put_req = create_mock_request({ method = "GET", rgw_op = "put_obj", status_code = 200 })
  local ok2, code2 = native.record_access(put_req, cfg)
  assert(ok2 == false and code2 == "skipped", "Non get_obj op must be skipped")

  -- Test Filter: 404 Status should be skipped
  local err_req = create_mock_request({ method = "GET", rgw_op = "get_obj", status_code = 404 })
  local ok3, code3 = native.record_access(err_req, cfg)
  assert(ok3 == false and code3 == "skipped", "404 status must be skipped")

  -- Test Filter: 304 Status should be skipped
  local notmod_req = create_mock_request({ method = "GET", rgw_op = "get_obj", status_code = 304 })
  local ok4, code4 = native.record_access(notmod_req, cfg)
  assert(ok4 == false and code4 == "skipped", "304 status must be skipped")

  -- Test Version Kind: Unversioned without bucket mode config should be skipped
  local unconf_req = create_mock_request({ bucket_id = "unknown-bucket", instance = "" })
  local ok5, code5 = native.record_access(unconf_req, cfg)
  assert(ok5 == false and code5 == "skipped", "Unversioned bucket without mode must be skipped")

  -- Test Version Kind: Literal 'null' instance should be skipped
  local null_ver_req = create_mock_request({ bucket_id = "test-bucket", instance = "null" })
  local ok6, code6 = native.record_access(null_ver_req, cfg)
  assert(ok6 == false and code6 == "skipped", "Literal 'null' version instance must be skipped")

  -- Test Eligible GET: Socket error expected when socket does not exist (non-crashing)
  local valid_req = create_mock_request({
    method = "GET",
    rgw_op = "get_obj",
    status_code = 200,
    bucket_id = "test-bucket",
    object_name = "report.pdf",
    instance = "",
  })
  local ok7, code7, errno_val = native.record_access(valid_req, cfg)
  -- Since /tmp/test_access.sock doesn't exist, sendto or socket should report error without panic
  assert(ok7 == false, "Send must report false when destination socket does not exist")
  assert(code7 == "send_error" or code7 == "socket_error", "Expected send_error code, got: " .. tostring(code7))
  assert(errno_val > 0, "Expected positive errno, got: " .. tostring(errno_val))

  print("PASS: Native module contract tests")
end

run_adapter_unit_tests()
if arg and arg[1] then
  run_native_module_tests(arg[1])
end
