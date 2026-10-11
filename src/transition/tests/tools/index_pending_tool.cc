// Responsibility: Test-only CLI to prepare or cancel pending entries in bucket index.
// Inputs/Outputs: CLI flags -> Ceph index shard CLS operation -> JSON line on stdout.
// Intended only for use on disposable vstart test clusters.

#if defined(__CEPH__)

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/rados/librados.hpp"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_types.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_sal_rados.h"
#include "rgw_rados.h"

#include "daemon/config.h"
#include "daemon/index_lookup.h"
#include "daemon/sal_backend.h"

#define dout_subsys ceph_subsys_rgw

namespace {

void print_usage(std::ostream& os) {
  os << "Usage: rgw-tier-index-pending-tool --config <cfg> --bucket <name> --bucket-id <id> "
     << "--object <key> [--version-id <id>] --tag <tag> (prepare|cancel)\n";
}

std::string to_hex(std::string_view s) {
  static const char hex_chars[] = "0123456789abcdef";
  std::string out;
  out.reserve(s.size() * 2);
  for (unsigned char c : s) {
    out.push_back(hex_chars[c >> 4]);
    out.push_back(hex_chars[c & 0x0f]);
  }
  return out;
}

}  // namespace

int main(int argc, char** argv) {
  using namespace rgw::tier::transition;

  std::string config_path;
  std::string bucket_name;
  std::string bucket_id;
  std::string object_name;
  std::string version_id;
  std::string tag;
  std::string action;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--config" && i + 1 < argc) {
      config_path = argv[++i];
    } else if (arg.rfind("--config=", 0) == 0) {
      config_path = arg.substr(9);
    } else if (arg == "--bucket" && i + 1 < argc) {
      bucket_name = argv[++i];
    } else if (arg.rfind("--bucket=", 0) == 0) {
      bucket_name = arg.substr(9);
    } else if (arg == "--bucket-id" && i + 1 < argc) {
      bucket_id = argv[++i];
    } else if (arg.rfind("--bucket-id=", 0) == 0) {
      bucket_id = arg.substr(12);
    } else if (arg == "--object" && i + 1 < argc) {
      object_name = argv[++i];
    } else if (arg.rfind("--object=", 0) == 0) {
      object_name = arg.substr(9);
    } else if (arg == "--version-id" && i + 1 < argc) {
      version_id = argv[++i];
    } else if (arg.rfind("--version-id=", 0) == 0) {
      version_id = arg.substr(13);
    } else if (arg == "--tag" && i + 1 < argc) {
      tag = argv[++i];
    } else if (arg.rfind("--tag=", 0) == 0) {
      tag = arg.substr(6);
    } else if (arg == "prepare" || arg == "cancel") {
      action = arg;
    } else {
      std::cerr << "unknown argument: " << arg << "\n";
      print_usage(std::cerr);
      return 2;
    }
  }

  if (version_id == "null") {
    std::cerr << "error: --version-id null is rejected; omit --version-id for empty instance\n";
    return 2;
  }

  if (config_path.empty() || bucket_name.empty() || bucket_id.empty() ||
      object_name.empty() || tag.empty() || action.empty()) {
    std::cerr << "error: missing required arguments\n";
    print_usage(std::cerr);
    return 2;
  }

  Config cfg;
  std::string err_msg;
  if (!load_config_from_file(config_path, &cfg, &err_msg)) {
    std::cerr << "failed to load config: " << err_msg << "\n";
    return 2;
  }

  SalContext ctx;
  int r = init_sal(cfg, &ctx, &err_msg);
  if (r < 0) {
    std::cerr << "failed to init sal: " << err_msg << "\n";
    return 1;
  }

  const std::string prefix_str = "rgw-tier-index-pending-tool: ";
  DoutPrefix dpp(ctx.cct.get(), dout_subsys, prefix_str.c_str());

  const rgw_bucket bucket_key("", bucket_name, bucket_id);
  std::unique_ptr<rgw::sal::Bucket> bucket;
  r = ctx.driver->get_bucket(&dpp, nullptr, bucket_key, &bucket, null_yield);
  if (r < 0) {
    std::cerr << "get_bucket error: " << cpp_strerror(r) << "\n";
    shutdown_sal(&ctx);
    return 1;
  }

  RGWBucketInfo& info = bucket->get_info();
  rgw_obj_key okey(object_name, version_id);
  rgw_obj obj(bucket->get_key(), okey);
  const std::string index_name = okey.get_index_key_name();

  auto* rados_store = dynamic_cast<rgw::sal::RadosStore*>(ctx.driver);
  if (!rados_store) {
    std::cerr << "driver is not RadosStore\n";
    shutdown_sal(&ctx);
    return 1;
  }
  RGWRados* rados = rados_store->getRados();
  RGWRados::BucketShard bs(rados);
  r = bs.init(&dpp, info, obj);
  if (r < 0) {
    std::cerr << "bs.init error: " << cpp_strerror(r) << "\n";
    shutdown_sal(&ctx);
    return 1;
  }

  std::string target_key;
  if (version_id.empty()) {
    IndexKeys ik = build_index_keys(index_name, "");
    target_key = ik.plain_key;
  } else {
    IndexKeys ik = build_index_keys(index_name, version_id);
    target_key = ik.instance_key;
  }
  std::string index_key_hex = to_hex(target_key);

  librados::ObjectWriteOperation op;
  if (action == "prepare") {
    cls_rgw_bucket_prepare_op(op, CLS_RGW_OP_ADD, tag,
                              cls_rgw_obj_key(index_name, version_id), "",
                              false, 0, rgw_zone_set{});
  } else {
    cls_rgw_bucket_complete_op(op, CLS_RGW_OP_CANCEL, tag,
                               rgw_bucket_entry_ver{},
                               cls_rgw_obj_key(index_name, version_id),
                               rgw_bucket_dir_entry_meta{},
                               nullptr, false, 0, nullptr);
  }

  r = bs.bucket_obj.operate(&dpp, &op, null_yield);
  std::string shard_oid = bs.bucket_obj.get_raw_obj().oid;

  std::cout << "{\"action\":\"" << action << "\",\"shard_oid\":\"" << shard_oid
            << "\",\"index_key_hex\":\"" << index_key_hex << "\",\"rc\":" << r << "}\n";

  shutdown_sal(&ctx);
  return (r == 0) ? 0 : 1;
}

#else

int main() {
  return 0;
}

#endif
