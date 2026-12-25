// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for strict JSON parser and configuration validation rules.
// Inputs/Outputs: Runs test cases and returns 0 if all pass, non-zero otherwise.
// Ownership: Test program.
// What it does NOT do: Does not test network communication or Ceph storage.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §12.1

#include "daemon/config.h"
#include "tests/test_main.h"

#include <string>

namespace rgw::tier::transition {

namespace {

const std::string kValidConfigJson = R"({
  "socket_path": "/run/rgw-tiering/transition.sock",
  "socket_mode": "0660",
  "lock_path": "/run/rgw-tiering/transition.lock",
  "worker_threads": 2,
  "accept_queue_capacity": 64,
  "request_read_timeout_ms": 5000,
  "response_write_timeout_ms": 5000,
  "shutdown_grace_ms": 60000,
  "metrics_interval_ms": 10000,
  "allowed_placement_ids": ["intelligent-tiering"],
  "allowed_storage_classes": ["STANDARD", "IntelligentTiering_HOT", "IntelligentTiering_COLD"],
  "ceph_cluster": "ceph",
  "ceph_conf": "/opt/rgw-tiering/transition/ceph.conf",
  "ceph_identity": "client.rgw-tier-transition",
  "keyring_path": "/opt/rgw-tiering/transition/ceph.keyring",
  "admin_socket_path": "/run/rgw-tiering/transition.asok",
  "debug_rgw": "1/5",
  "rgw_realm": "",
  "rgw_zonegroup": "",
  "rgw_zone": "",
  "rados_osd_op_timeout_seconds": 0,
  "rados_mon_op_timeout_seconds": 5
})";

std::string replace_field(std::string_view json, std::string_view target, std::string_view replacement) {
  std::string s(json);
  size_t pos = s.find(target);
  if (pos != std::string::npos) {
    s.replace(pos, target.size(), replacement);
  }
  return s;
}

}  // namespace

void test_valid_config() {
  Config cfg;
  std::string err;
  int r = parse_and_validate_config(kValidConfigJson, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_EQ(cfg.socket_path, "/run/rgw-tiering/transition.sock");
  ASSERT_EQ(cfg.socket_mode, "0660");
  ASSERT_EQ(cfg.parsed_socket_mode(), 0660);
  ASSERT_EQ(cfg.worker_threads, 2);
  ASSERT_EQ(cfg.accept_queue_capacity, 64);
  ASSERT_EQ(cfg.allowed_placement_ids.size(), 1);
  ASSERT_EQ(cfg.allowed_placement_ids[0], "intelligent-tiering");
  ASSERT_EQ(cfg.allowed_storage_classes.size(), 3);
  ASSERT_EQ(cfg.ceph_cluster, "ceph");
  ASSERT_EQ(cfg.ceph_identity, "client.rgw-tier-transition");
  ASSERT_EQ(cfg.debug_rgw, "1/5");
}

void test_unknown_key() {
  std::string json = replace_field(kValidConfigJson, R"("debug_rgw": "1/5")", R"("unknown_key": "val", "debug_rgw": "1/5")");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_duplicate_key() {
  std::string json = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph")", R"("ceph_cluster": "ceph", "ceph_cluster": "ceph2")");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_missing_required_key() {
  std::string json = replace_field(kValidConfigJson, R"("lock_path": "/run/rgw-tiering/transition.lock",)", "");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_trailing_data() {
  std::string json = kValidConfigJson + " extra";
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_unicode_escape_forbidden() {
  std::string json = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph")", R"("ceph_cluster": "ce\u0070h")");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_leading_zero_number() {
  std::string json = replace_field(kValidConfigJson, R"("worker_threads": 2)", R"("worker_threads": 02)");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_number_overflow() {
  std::string json = replace_field(kValidConfigJson, R"("worker_threads": 2)", R"("worker_threads": 18446744073709551616)");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_boolean_type_check() {
  std::string json = replace_field(kValidConfigJson, R"("worker_threads": 2)", R"("worker_threads": true)");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_empty_and_duplicate_arrays() {
  // Empty placement array
  std::string json = replace_field(kValidConfigJson, R"("allowed_placement_ids": ["intelligent-tiering"])", R"("allowed_placement_ids": [])");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // Duplicate placement
  json = replace_field(kValidConfigJson, R"("allowed_placement_ids": ["intelligent-tiering"])", R"("allowed_placement_ids": ["p1", "p1"])");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // Duplicate storage class
  json = replace_field(kValidConfigJson, R"("allowed_storage_classes": ["STANDARD", "IntelligentTiering_HOT", "IntelligentTiering_COLD"])",
                       R"("allowed_storage_classes": ["STANDARD", "STANDARD"])");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_placeholder_rejection() {
  // Placeholder in ceph_identity
  std::string json = replace_field(kValidConfigJson, R"("ceph_identity": "client.rgw-tier-transition")", R"("ceph_identity": "client.CHANGE-ME")");
  Config cfg;
  std::string err;
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // Placeholder in keyring_path
  json = replace_field(kValidConfigJson, R"("keyring_path": "/opt/rgw-tiering/transition/ceph.keyring")",
                       R"("keyring_path": "/opt/rgw-tiering/transition/CHANGE-ME.keyring")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);
}

void test_socket_mode_validation() {
  Config cfg;
  std::string err;

  // World-writable 0666
  std::string json = replace_field(kValidConfigJson, R"("socket_mode": "0660")", R"("socket_mode": "0666")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // World-writable 0777
  json = replace_field(kValidConfigJson, R"("socket_mode": "0660")", R"("socket_mode": "0777")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // Not 4 digits (e.g. 660)
  json = replace_field(kValidConfigJson, R"("socket_mode": "0660")", R"("socket_mode": "660")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // Valid 0600
  json = replace_field(kValidConfigJson, R"("socket_mode": "0660")", R"("socket_mode": "0600")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), 0);
}

void test_path_length_and_debug_rgw() {
  Config cfg;
  std::string err;

  // socket_path 108 bytes
  std::string long_path = "/" + std::string(107, 'a');
  std::string json = replace_field(kValidConfigJson, R"("socket_path": "/run/rgw-tiering/transition.sock")",
                                   R"("socket_path": ")" + long_path + R"(")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // debug_rgw > 20
  json = replace_field(kValidConfigJson, R"("debug_rgw": "1/5")", R"("debug_rgw": "21")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // debug_rgw non-numeric
  json = replace_field(kValidConfigJson, R"("debug_rgw": "1/5")", R"("debug_rgw": "1/x")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), -EINVAL);

  // debug_rgw valid single number
  json = replace_field(kValidConfigJson, R"("debug_rgw": "1/5")", R"("debug_rgw": "20")");
  ASSERT_EQ(parse_and_validate_config(json, &cfg, &err), 0);
}

#ifndef TRANSITIOND_SOURCE_DIR
#define TRANSITIOND_SOURCE_DIR "."
#endif

void test_load_example_and_vstart_configs() {
  Config cfg;
  std::string err;
  std::string example_path = std::string(TRANSITIOND_SOURCE_DIR) + "/config.example.json";
  int r1 = load_config_from_file(example_path, &cfg, &err);
  ASSERT_EQ(r1, 0);

  std::string vstart_path = std::string(TRANSITIOND_SOURCE_DIR) + "/config.vstart.json";
  int r2 = load_config_from_file(vstart_path, &cfg, &err);
  ASSERT_EQ(r2, 0);
}

void test_U_LK_07() {
  std::cout << "U-LK-07: index_lookup configuration options\n";
  Config cfg;
  std::string err;

  // 1. index_lookup absent -> Point
  int r = parse_and_validate_config(kValidConfigJson, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_EQ(static_cast<int>(cfg.index_lookup), static_cast<int>(IndexLookupMode::Point));

  // 2. index_lookup = "point" -> Point
  std::string j1 = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph",)",
                                 R"("ceph_cluster": "ceph", "index_lookup": "point",)");
  r = parse_and_validate_config(j1, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_EQ(static_cast<int>(cfg.index_lookup), static_cast<int>(IndexLookupMode::Point));

  // 3. index_lookup = "list" -> List
  std::string j2 = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph",)",
                                 R"("ceph_cluster": "ceph", "index_lookup": "list",)");
  r = parse_and_validate_config(j2, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_EQ(static_cast<int>(cfg.index_lookup), static_cast<int>(IndexLookupMode::List));

  // 4. index_lookup = "bogus" -> error
  std::string j3 = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph",)",
                                 R"("ceph_cluster": "ceph", "index_lookup": "bogus",)");
  r = parse_and_validate_config(j3, &cfg, &err);
  ASSERT_EQ(r, -EINVAL);
  ASSERT_EQ(err, "invalid index_lookup: must be \"point\" or \"list\"");

  // 5. index_lookup = 1 -> error
  std::string j4 = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph",)",
                                 R"("ceph_cluster": "ceph", "index_lookup": 1,)");
  r = parse_and_validate_config(j4, &cfg, &err);
  ASSERT_EQ(r, -EINVAL);
  ASSERT_EQ(err, "key 'index_lookup' must be a string");

  // 6. Old required keys still required
  std::string j5 = replace_field(kValidConfigJson, R"("socket_path": "/run/rgw-tiering/transition.sock",)", "");
  r = parse_and_validate_config(j5, &cfg, &err);
  ASSERT_EQ(r, -EINVAL);
  ASSERT_EQ(err, "missing required configuration key: socket_path");
}

void test_U_LK_08() {
  std::cout << "U-LK-08: log_discover configuration option and example config\n";
  Config cfg;
  std::string err;

  // 1. log_discover absent -> false
  int r = parse_and_validate_config(kValidConfigJson, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_FALSE(cfg.log_discover);

  // 2. log_discover = true -> true
  std::string j1 = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph",)",
                                 R"("ceph_cluster": "ceph", "log_discover": true,)");
  r = parse_and_validate_config(j1, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_TRUE(cfg.log_discover);

  // 3. log_discover = "true" -> error
  std::string j2 = replace_field(kValidConfigJson, R"("ceph_cluster": "ceph",)",
                                 R"("ceph_cluster": "ceph", "log_discover": "true",)");
  r = parse_and_validate_config(j2, &cfg, &err);
  ASSERT_EQ(r, -EINVAL);
  ASSERT_EQ(err, "key 'log_discover' must be a boolean");

  // 4. config.example.json loads and has index_lookup = Point, log_discover = false
  std::string example_path = std::string(TRANSITIOND_SOURCE_DIR) + "/config.example.json";
  r = load_config_from_file(example_path, &cfg, &err);
  ASSERT_EQ(r, 0);
  ASSERT_EQ(static_cast<int>(cfg.index_lookup), static_cast<int>(IndexLookupMode::Point));
  ASSERT_FALSE(cfg.log_discover);
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting config_test...\n";
  rgw::tier::transition::test_valid_config();
  rgw::tier::transition::test_unknown_key();
  rgw::tier::transition::test_duplicate_key();
  rgw::tier::transition::test_missing_required_key();
  rgw::tier::transition::test_trailing_data();
  rgw::tier::transition::test_unicode_escape_forbidden();
  rgw::tier::transition::test_leading_zero_number();
  rgw::tier::transition::test_number_overflow();
  rgw::tier::transition::test_boolean_type_check();
  rgw::tier::transition::test_empty_and_duplicate_arrays();
  rgw::tier::transition::test_placeholder_rejection();
  rgw::tier::transition::test_socket_mode_validation();
  rgw::tier::transition::test_path_length_and_debug_rgw();
  rgw::tier::transition::test_load_example_and_vstart_configs();
  rgw::tier::transition::test_U_LK_07();
  rgw::tier::transition::test_U_LK_08();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All config tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
