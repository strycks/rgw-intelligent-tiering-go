// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Strict flat-JSON configuration parsing, validation, and data model.
// Inputs/Outputs: File path or JSON text -> validated Config struct.
// Ownership: Configuration data model; pure POSIX/C++ without Ceph headers.
// What it does NOT do: Does not initialize Ceph, does not open sockets or create directories.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §4

#ifndef RGW_TIER_TRANSITION_DAEMON_CONFIG_H_
#define RGW_TIER_TRANSITION_DAEMON_CONFIG_H_

#include <sys/types.h>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "index_lookup.h"

namespace rgw::tier::transition {

struct Config {
  std::string socket_path;
  std::string socket_mode{"0660"};
  std::string lock_path;
  uint32_t worker_threads{2};
  uint32_t accept_queue_capacity{64};
  uint32_t request_read_timeout_ms{5000};
  uint32_t response_write_timeout_ms{5000};
  uint32_t shutdown_grace_ms{60000};
  uint32_t metrics_interval_ms{10000};
  std::vector<std::string> allowed_placement_ids;
  std::vector<std::string> allowed_storage_classes;
  std::string ceph_cluster{"ceph"};
  std::string ceph_conf;
  std::string ceph_identity;
  std::string keyring_path;
  std::string admin_socket_path;
  std::string debug_rgw{"1/5"};
  std::string rgw_realm;
  std::string rgw_zonegroup;
  std::string rgw_zone;
  uint32_t rados_osd_op_timeout_seconds{0};
  uint32_t rados_mon_op_timeout_seconds{5};
  IndexLookupMode index_lookup{IndexLookupMode::Point};
  bool log_discover{false};

  mode_t parsed_socket_mode() const noexcept;
};

// Loads, parses, and validates the configuration file at the given path.
// Returns 0 on success, or non-zero error code with error description.
int load_config_from_file(const std::string& path, Config* out_cfg, std::string* err_msg);

// Parses and validates raw configuration JSON string content.
int parse_and_validate_config(std::string_view json_str, Config* out_cfg, std::string* err_msg);

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_CONFIG_H_
