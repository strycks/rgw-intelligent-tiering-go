// Responsibility: Ceph SAL backend implementation for discovery, native transition, and post-check.
// Inputs/Outputs: Requests -> SAL Driver calls -> Response with structured outcomes and snapshots.
// Ownership: Manages Ceph Driver lifecycle and native RGW transition calls.
// What it does NOT do: Does not bind Unix domain sockets, does not manage Worker queues.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §6, FIX_v1.md §3.6, docs/PLANS/transition-nopostcheck/PLAN_v1.md §3, §5

#include "sal_backend.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <iostream>
#include <list>
#include <memory>
#include <string>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_sal_rados.h"
#include "rgw_rados.h"
#include "cls/rgw/cls_rgw_types.h"
#include "include/rados/librados.hpp"
#include "rgw_zone.h"

#include "classify.h"
#include "index_lookup.h"
#include "protocol.h"
#include "test_hooks.h"

// Invariant: TNP2: defined by ceph-patches/0002; an unpatched Ceph build fails to link here.
extern "C" const int rgw_tier_transition_obj_reports_canceled;

#define dout_subsys ceph_subsys_rgw

namespace rgw::tier::transition {

// Static assertions ensuring classify.h mirror error codes match Ceph Reef v18.2.5 definitions.
static_assert(kErrNoSuchBucket == ERR_NO_SUCH_BUCKET,
              "ERR_NO_SUCH_BUCKET constant mismatch between classify.h and rgw_common.h");
static_assert(kErrBusyResharding == ERR_BUSY_RESHARDING,
              "ERR_BUSY_RESHARDING constant mismatch between classify.h and rgw_common.h");

static_assert(kDirEntryFlagVer == rgw_bucket_dir_entry::FLAG_VER);
static_assert(kDirEntryFlagCurrent == rgw_bucket_dir_entry::FLAG_CURRENT);
static_assert(kDirEntryFlagDeleteMarker == rgw_bucket_dir_entry::FLAG_DELETE_MARKER);
static_assert(kDirEntryFlagVerMarker == rgw_bucket_dir_entry::FLAG_VER_MARKER);

namespace {

uint64_t to_ns(ceph::real_time t) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      t.time_since_epoch()).count();
}

// Canonical storage class stored on the head (RGW_ATTR_STORAGE_CLASS; absent -> "STANDARD").
std::string head_storage_class(const RGWObjState* state) {
  if (!state) return "STANDARD";
  auto it = state->attrset.find(RGW_ATTR_STORAGE_CLASS);
  if (it != state->attrset.end()) {
    return canonical_storage_class(it->second.to_str());
  }
  return "STANDARD";
}

// True if the head carries a real (non-fake) ID tag.
bool head_id_tag_real(const RGWObjState* state) {
  if (!state) return false;
  return (state->obj_tag.length() > 0 && !state->fake_tag);
}

#ifdef TRANSITIOND_TEST_HOOKS
// Spike D7: read-only probe of the plain head without following OLH. Diagnostic only.
void probe_null_raw_head(const DoutPrefixProvider* dpp, rgw::sal::Bucket* bucket,
                         const rgw_bucket_dir_entry& entry) {
  auto obj = bucket->get_object(rgw_obj_key(entry.key));
  obj->set_atomic();
  RGWObjState* st = nullptr;
  int r = obj->get_obj_state(dpp, &st, null_yield, /*follow_olh=*/false);
  int exists = (r == 0 && st && st->exists) ? 1 : 0;
  int is_olh = (st && st->is_olh) ? 1 : 0;
  uint64_t head_mtime_ns = (st && exists) ? to_ns(st->mtime) : 0;
  uint64_t index_mtime_ns = to_ns(entry.meta.mtime);
  uint64_t head_size = (st && exists) ? st->size : 0;
  uint64_t index_size = entry.meta.size;
  std::string head_class = (st && exists) ? head_storage_class(st) : "";
  std::string index_class = canonical_storage_class(entry.meta.storage_class);
  size_t tag_len = (st && exists) ? st->obj_tag.length() : 0;
  int fake_tag = (st && exists && st->fake_tag) ? 1 : 0;

  std::cerr << "rgw-tier-transitiond: null-raw-head-probe r=" << r
            << " exists=" << exists
            << " is_olh=" << is_olh
            << " head_mtime_ns=" << head_mtime_ns
            << " index_mtime_ns=" << index_mtime_ns
            << " head_size=" << head_size
            << " index_size=" << index_size
            << " head_class=" << head_class
            << " index_class=" << index_class
            << " tag_len=" << tag_len
            << " fake_tag=" << fake_tag << "\n";
}
#endif

// Mirrors zonegroup_lc_check from rgw_lc.cc (Reef v18.2.5 lines 516-534).
// Invariant comment:
// When all zones in the zonegroup process lifecycle natively (tier_type in {"rgw", "archive", ""}),
// FLAG_LOG_OP is not needed. If any zone processes lifecycle externally or syncs to cloud,
// FLAG_LOG_OP is passed to ensure replication logs record the native transition.
bool compute_zonegroup_lc_plain(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver) {
  auto* zone = driver->get_zone();
  if (!zone) return false;
  auto& zonegroup = zone->get_zonegroup();
  std::list<std::string> ids;
  int ret = zonegroup.list_zones(ids);
  if (ret < 0) return false;

  return std::all_of(ids.begin(), ids.end(), [&](const auto& id) {
    std::unique_ptr<rgw::sal::Zone> z;
    ret = zonegroup.get_zone_by_id(id, &z);
    if (ret < 0 || !z) return false;
    const auto& tier_type = z->get_tier_type();
    ldpp_dout(dpp, 20) << "checking zone tier_type=" << tier_type << dendl;
    return (tier_type == "rgw" || tier_type == "archive" || tier_type == "");
  });
}

// Searches for an exact versioned bucket index entry.
//
// Early stopping invariant comment:
// In an ordered bucket index listing (allow_unordered = false), all entries sharing
// the prefix `object_name` are returned in strictly sorted order. Because `object_name`
// is lexicographically smaller than any sibling prefix extension (e.g. "object_name.ext"),
// all versions of `object_name` appear consecutively before any other object name.
// As soon as candidate.key.name != object_name, we are mathematically guaranteed that
// no further versions of object_name exist, allowing the listing to terminate early.
int find_exact_entry(const DoutPrefixProvider* dpp,
                     rgw::sal::Bucket* bucket,
                     const std::string& object_name,
                     const std::string& listed_instance,
                     rgw_bucket_dir_entry* out_entry) {
  rgw::sal::Bucket::ListParams params;
  params.prefix = object_name;
  params.list_versions = true;
  params.enforce_ns = true;
  params.allow_unordered = false;  // Mandatory for early stopping

  constexpr int kListPageEntries = 1000;
  bool found = false;

  do {
    rgw::sal::Bucket::ListResults results;
    int r = bucket->list(dpp, params, kListPageEntries, results, null_yield);
    if (r < 0) {
      return r;
    }

    for (const auto& candidate : results.objs) {
      const rgw_obj_key key(candidate.key);
      if (key.name != object_name) {
        // Early stop: encountered sibling object name with longer prefix
        return -ENOENT;
      }
      if (key.instance == listed_instance) {
        *out_entry = candidate;
        found = true;
        break;
      }
    }

    if (found || !results.is_truncated) {
      break;
    }
  } while (true);

  if (!found || !out_entry->exists || out_entry->is_delete_marker()) {
    return -ENOENT;
  }
  return 0;
}

// Reads the index shard of (bucket, split) once with omap_get_vals_by_keys and resolves the entry.
// Returns 0 + *out (Use), -ENOENT (NotFound), or a Resolution of kind Fallback in *res.
int point_lookup(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, rgw::sal::Bucket* bucket,
                 const SplitKey& split, rgw_bucket_dir_entry* out, Resolution* res) {
  RGWBucketInfo& info = bucket->get_info();
  if (info.layout.current_index.layout.type != rgw::BucketIndexType::Normal) {
    res->kind = Resolution::Kind::Fallback;
    res->path = LookupPath::FallbackError;
    return 0;
  }

  rgw_obj_key okey(split.object_name, split.instance);
  rgw_obj obj(bucket->get_key(), okey);
  const std::string N = okey.get_index_key_name();
  IndexKeys ik = build_index_keys(N, split.instance);
  const std::vector<std::string> keys = ik.all();
  const std::set<std::string> keys_set(keys.begin(), keys.end());

  auto* rados_store = dynamic_cast<rgw::sal::RadosStore*>(driver);
  if (!rados_store) {
    res->kind = Resolution::Kind::Fallback;
    res->path = LookupPath::FallbackError;
    return 0;
  }
  RGWRados* rados = rados_store->getRados();
  RGWRados::BucketShard bs(rados);
  int r = bs.init(dpp, info, obj);
  if (r < 0) {
    res->kind = Resolution::Kind::Fallback;
    res->path = LookupPath::FallbackError;
    return 0;
  }

  librados::ObjectReadOperation op;
  std::map<std::string, bufferlist> vals;
  int rval = 0;
  // Invariant: TLI3: one read-only omap_get_vals_by_keys on the shard chosen by BucketShard::init from this request's bucket info; no writes, no cls calls.
  op.omap_get_vals_by_keys(keys_set, &vals, &rval);
  r = bs.bucket_obj.operate(dpp, &op, nullptr, null_yield);
  if (r < 0 || rval < 0) {
    res->kind = Resolution::Kind::Fallback;
    res->path = LookupPath::FallbackError;
    return 0;
  }

  std::map<std::string, EntryView> views;
  std::map<std::string, rgw_bucket_dir_entry> decoded_entries;
  for (const auto& [k, bl] : vals) {
    EntryView view;
    rgw_bucket_dir_entry e;
    try {
      auto it = bl.cbegin();
      decode(e, it);
      view.decoded = true;
      view.key_name = e.key.name;
      view.key_instance = e.key.instance;
      view.flags = e.flags;
      view.exists = e.exists;
      view.pending = !e.pending_map.empty();
      decoded_entries[k] = e;
    } catch (const ceph::buffer::error&) {
      view.decoded = false;
    }
    views[k] = std::move(view);
  }

  *res = resolve_index_entry(N, split.instance, views);
  if (res->kind == Resolution::Kind::Use) {
    auto it = decoded_entries.find(res->key);
    if (it != decoded_entries.end()) {
      *out = it->second;
      return 0;
    }
    res->kind = Resolution::Kind::Fallback;
    res->path = LookupPath::FallbackMismatch;
    return 0;
  }
  if (res->kind == Resolution::Kind::NotFound) {
    return -ENOENT;
  }
  return 0;
}

// Mode dispatch + fallback. Same return contract as find_exact_entry (0, -ENOENT, <0).
int find_entry(const DoutPrefixProvider* dpp, SalContext* ctx, rgw::sal::Bucket* bucket,
               const SplitKey& split, rgw_bucket_dir_entry* out, LookupTrace* trace) {
  const auto t0 = std::chrono::steady_clock::now();
  if (ctx->config->index_lookup == IndexLookupMode::List) {
    int r = find_exact_entry(dpp, bucket, split.object_name, split.instance, out);
    if (trace) {
      trace->path = LookupPath::List;
      trace->lookup_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - t0).count();
    }
    return r;
  }

  Resolution res;
  int r = point_lookup(dpp, ctx->driver, bucket, split, out, &res);
  if (res.kind == Resolution::Kind::Use || res.kind == Resolution::Kind::NotFound) {
    if (trace) {
      trace->path = res.path;
      trace->lookup_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - t0).count();
    }
    return r;
  }

  // Invariant: TLI1: only Use/NotFound from the point read are returned directly; every other result falls back to find_exact_entry exactly once, without retry or sleep.
  r = find_exact_entry(dpp, bucket, split.object_name, split.instance, out);
  if (trace) {
    trace->path = res.path;
    trace->lookup_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - t0).count();
  }
  return r;
}

enum class HeadLookupStatus {
  Ok,               // head read succeeded; obj/state valid
  NullNoncurrent,   // null identity (empty instance) whose latest index entry is not current;
                    // head was NOT read because follow-OLH would resolve another version
  EntryGone,        // head missing AND the re-list confirmed the exact entry is gone
  HeadMissing,      // head missing but the re-list still finds the exact data entry
  ReadError,        // get_obj_state failed with an error other than ENOENT
  RelistError,      // the confirming re-list failed
};

struct HeadLookup {
  HeadLookupStatus status{HeadLookupStatus::ReadError};
  int error{0};                              // errno for ReadError/RelistError
  rgw_bucket_dir_entry entry;                // latest index entry observed (re-listed if relisted)
  bool relisted{false};
  std::unique_ptr<rgw::sal::Object> obj;     // valid only when status == Ok
  RGWObjState* state{nullptr};               // owned by obj; valid only when status == Ok
};

// Invariant comment:
// Head miss is not proof that the identity was deleted: for empty instance (null version),
// the head is resolved via OLH. If the current version is a delete marker, follow_olh()
// returns -ENOENT even though the null version data remains alive (rgw_rados.cc:8163).
// Only the bucket index can confirm whether the exact identity was removed.
// We re-list the index EXACTLY ONCE upon encountering a head miss; we do NOT retry in a loop
// because loops do not make the result more certain and unduly monopolize worker threads.
// find_exact_entry() returns -ENOENT for delete markers or non-existing entries;
// a null delete marker in a suspended bucket correctly confirms that the null data identity is gone.
// We never synthesize "null" as instance and never pass follow_olh=false in production paths.
HeadLookup lookup_head(const DoutPrefixProvider* dpp,
                       rgw::sal::Bucket* bucket,
                       const std::string& object_name,
                       const std::string& listed_instance,
                       const rgw_bucket_dir_entry& entry) {
  HeadLookup out;
  out.entry = entry;
  if (listed_instance.empty() && !entry.is_current()) {
    out.status = HeadLookupStatus::NullNoncurrent;
    return out;
  }

  out.obj = bucket->get_object(rgw_obj_key(entry.key));
  out.obj->set_atomic();
  int r = out.obj->get_obj_state(dpp, &out.state, null_yield);
  if (r == 0 && out.state && out.state->exists) {
    out.status = HeadLookupStatus::Ok;
    return out;
  }
  if (r < 0 && r != -ENOENT) {
    out.status = HeadLookupStatus::ReadError;
    out.error = r;
    return out;
  }

  // Head miss (r == -ENOENT, or r == 0 && (!state || !state->exists)): re-list EXACTLY ONCE
  out.obj.reset();
  out.state = nullptr;
  out.relisted = true;

  rgw_bucket_dir_entry entry2;
  // Invariant: TLI4: the re-list after a head miss stays on find_exact_entry (ordered listing).
  int r2 = find_exact_entry(dpp, bucket, object_name, listed_instance, &entry2);
  if (r2 == -ENOENT) {
    out.status = HeadLookupStatus::EntryGone;
    return out;
  }
  if (r2 < 0) {
    out.status = HeadLookupStatus::RelistError;
    out.error = r2;
    return out;
  }

  out.entry = entry2;
  if (listed_instance.empty() && !entry2.is_current()) {
    out.status = HeadLookupStatus::NullNoncurrent;
    return out;
  }

  out.status = HeadLookupStatus::HeadMissing;
  return out;
}

// Runs a post-check after transition() has returned.
//
// Invariant comment:
// A brand new rgw::sal::Object instance must be created for post-check.
// Reusing the previous object instance would read cached RGWObjState attributes
// (such as old obj_tag or old storage class) from the previous operation context.
// The two reads (bucket index entry and head state) are NOT atomic with each other.
// Creating a fresh Object instance avoids reading cached RGWObjState from previous
// calls, but does not provide an atomic snapshot across index and head.
// Consistency across generations is guaranteed by comparing index and head mtimes
// during classification (Row 4 and Row 4b), not by the order of reads.
PostCheckResult run_post_check(const DoutPrefixProvider* dpp,
                               rgw::sal::Bucket* bucket,
                               const std::string& object_name,
                               const std::string& listed_instance) {
  PostCheckResult post;
  rgw_bucket_dir_entry entry2;
  // Invariant: TLI4: post-check stays on find_exact_entry (ordered listing).
  int r = find_exact_entry(dpp, bucket, object_name, listed_instance, &entry2);
  if (r < 0) {
    if (r == -ENOENT) {
      post.found = false;
    } else {
      post.read_error = r;
    }
    return post;
  }

  // Test hook point between index read and head read (Section 5.3)
  test_hooks::postcheck_after_index_read();

  HeadLookup hl = lookup_head(dpp, bucket, object_name, listed_instance, entry2);
  if (hl.status == HeadLookupStatus::EntryGone) {
    post.found = false;
    return post;
  }
  if (hl.status == HeadLookupStatus::ReadError || hl.status == HeadLookupStatus::RelistError) {
    post.found = false;
    post.read_error = hl.error;
    return post;
  }
  if (hl.status == HeadLookupStatus::NullNoncurrent) {
    post.found = true;
    post.head_status = PostHeadStatus::NullNoncurrent;
    post.index_mtime_ns = to_ns(hl.entry.meta.mtime);
    post.head_mtime_ns = 0;
    post.olh_epoch = hl.entry.versioned_epoch;
    post.size = hl.entry.meta.size;
    post.index_class = canonical_storage_class(hl.entry.meta.storage_class);
    post.head_class = "";
    post.id_tag_real = false;
    post.is_current = hl.entry.is_current();
    return post;
  }
  if (hl.status == HeadLookupStatus::HeadMissing) {
    post.found = true;
    post.head_status = PostHeadStatus::MissingEntryPresent;
    post.index_mtime_ns = to_ns(hl.entry.meta.mtime);
    post.head_mtime_ns = 0;
    post.olh_epoch = hl.entry.versioned_epoch;
    post.size = hl.entry.meta.size;
    post.index_class = canonical_storage_class(hl.entry.meta.storage_class);
    post.head_class = "";
    post.id_tag_real = false;
    post.is_current = hl.entry.is_current();
    return post;
  }

  // HeadLookupStatus::Ok:
  post.found = true;
  post.head_status = PostHeadStatus::Read;
  post.index_mtime_ns = to_ns(hl.entry.meta.mtime);
  post.head_mtime_ns = to_ns(hl.state->mtime);
  post.olh_epoch = hl.entry.versioned_epoch;
  post.size = hl.entry.meta.size;
  post.index_class = canonical_storage_class(hl.entry.meta.storage_class);
  post.head_class = head_storage_class(hl.state);
  post.id_tag_real = head_id_tag_real(hl.state);
  post.is_current = hl.entry.is_current();
  return post;
}

}  // namespace

int init_sal(const Config& cfg, SalContext* out_ctx, std::string* err_msg) {
  out_ctx->config = &cfg;
  out_ctx->args_storage.clear();

  auto add_arg = [&](const std::string& k, const std::string& v) {
    out_ctx->args_storage.push_back("--" + k + "=" + v);
  };

  add_arg("cluster", cfg.ceph_cluster);
  add_arg("conf", cfg.ceph_conf);
  add_arg("name", cfg.ceph_identity);
  add_arg("keyring", cfg.keyring_path);
  add_arg("log_file", "");
  add_arg("log_to_file", "false");
  add_arg("log_to_stderr", "true");
  add_arg("err_to_stderr", "true");
  add_arg("admin_socket", cfg.admin_socket_path);
  add_arg("debug_rgw", cfg.debug_rgw);
  add_arg("rgw_cache_enabled", "false");
  add_arg("rados_osd_op_timeout", std::to_string(cfg.rados_osd_op_timeout_seconds));
  add_arg("rados_mon_op_timeout", std::to_string(cfg.rados_mon_op_timeout_seconds));

  if (!cfg.rgw_realm.empty()) add_arg("rgw_realm", cfg.rgw_realm);
  if (!cfg.rgw_zonegroup.empty()) add_arg("rgw_zonegroup", cfg.rgw_zonegroup);
  if (!cfg.rgw_zone.empty()) add_arg("rgw_zone", cfg.rgw_zone);

  out_ctx->args.clear();
  out_ctx->args.push_back("rgw-tier-transitiond");
  for (const auto& a : out_ctx->args_storage) {
    out_ctx->args.push_back(a.c_str());
  }

  std::vector<const char*> argv_copy = out_ctx->args;

  auto cct = rgw_global_init(nullptr, argv_copy,
                             CEPH_ENTITY_TYPE_CLIENT,
                             CODE_ENVIRONMENT_UTILITY, 0);
  if (!cct) {
    if (err_msg) *err_msg = "rgw_global_init returned null CephContext";
    return -EINVAL;
  }
  out_ctx->cct = cct;

  // Preserve Reef's radosgw-admin compatibility behavior
  if (!g_conf()->rgw_region.empty() && g_conf()->rgw_zonegroup.empty()) {
    g_conf().set_val_or_die("rgw_zonegroup", g_conf()->rgw_region.c_str());
  }
  common_init_finish(cct.get());

  // Fail startup if rgw_cache_enabled override did not take effect
  bool eff_cache = g_conf().get_val<bool>("rgw_cache_enabled");
  if (eff_cache) {
    if (err_msg) *err_msg = "effective ceph config rgw_cache_enabled is true; override failed";
    return -EINVAL;
  }

  // Print single effective ceph config line to stderr (Section 5.4)
  std::cerr << std::boolalpha
            << "rgw-tier-transitiond: effective ceph config rgw_cache_enabled="
            << eff_cache
            << " log_to_stderr=" << g_conf().get_val<bool>("log_to_stderr")
            << " err_to_stderr=" << g_conf().get_val<bool>("err_to_stderr")
            << " log_to_file=" << g_conf().get_val<bool>("log_to_file")
            << " log_file=" << g_conf().get_val<std::string>("log_file")
            << " admin_socket=" << g_conf().get_val<std::string>("admin_socket")
            << " rgw_zone=" << g_conf().get_val<std::string>("rgw_zone")
            << " rados_osd_op_timeout=" << g_conf().get_val<std::chrono::seconds>("rados_osd_op_timeout").count()
            << " rados_mon_op_timeout=" << g_conf().get_val<std::chrono::seconds>("rados_mon_op_timeout").count()
            << std::endl;

  // Invariant: TNP2: verify link-time marker symbol value before driver initialization
  if (rgw_tier_transition_obj_reports_canceled != 1) {
    if (err_msg) *err_msg = "ceph build lacks transitiond patch 0001 (transition_obj canceled reporting)";
    return -EINVAL;
  }

  // Initialize prefix provider for logging
  DoutPrefix dpp(out_ctx->cct.get(), dout_subsys, "rgw-tier-transitiond: ");

  // Initialize SAL driver per Section 16.1 and Section 5.4
  const auto sal_config = DriverManager::get_config(true, out_ctx->cct.get());
  out_ctx->driver = DriverManager::get_storage(
      &dpp,
      out_ctx->cct.get(),
      sal_config,
      /*use_gc_thread=*/false,
      /*use_lc_thread=*/false,
      /*quota_threads=*/false,
      /*run_sync_thread=*/false,
      /*run_reshard_thread=*/false,
      /*use_cache=*/g_conf()->rgw_cache_enabled,
      /*use_gc=*/true);
  if (!out_ctx->driver) {
    if (err_msg) *err_msg = "failed to initialize SAL driver 'rados'";
    out_ctx->cct.reset();
    return -EIO;
  }

  if (cfg.index_lookup == IndexLookupMode::Point) {
    if (!dynamic_cast<rgw::sal::RadosStore*>(out_ctx->driver)) {
      if (err_msg) *err_msg = "index_lookup \"point\" requires the RADOS store driver";
      DriverManager::close_storage(out_ctx->driver);
      out_ctx->driver = nullptr;
      out_ctx->cct.reset();
      return -EINVAL;
    }
  }

  // Precompute FLAG_LOG_OP per Section 8.3 and Section 16.1
  bool is_plain = compute_zonegroup_lc_plain(&dpp, out_ctx->driver);
  out_ctx->log_op_flags = is_plain ? 0 : rgw::sal::FLAG_LOG_OP;

  return 0;
}

void shutdown_sal(SalContext* ctx) {
  if (ctx && ctx->driver) {
    DriverManager::close_storage(ctx->driver);
    ctx->driver = nullptr;
  }
  if (ctx && ctx->cct) {
    ctx->cct.reset();
  }
}

DiscoverResult execute_discover(SalContext* ctx, const Request& req, int worker_id) {
  const std::string prefix_str = "rgw-tier-transitiond[w" + std::to_string(worker_id) + "]: ";
  DoutPrefix dpp(ctx->cct.get(), dout_subsys, prefix_str.c_str());
  LookupTrace trace;

  auto make_result = [&](Response resp) -> DiscoverResult {
    return {std::move(resp), trace};
  };

  SplitKey split;
  KeyParseError kerr = split_storage_key(req.storage_key_K, &split);
  if (kerr != KeyParseError::Ok) {
    Response resp;
    resp.outcome = Outcome::InvalidRequest;
    resp.job_id = req.job_id;
    resp.message = key_parse_error_to_string(kerr);
    return make_result(std::move(resp));
  }

  const rgw_bucket bucket_key(req.tenant, req.bucket_name, req.bucket_instance_id);
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int r = ctx->driver->get_bucket(&dpp, nullptr, bucket_key, &bucket, null_yield);
  if (r == -ENOENT) {
    Response resp;
    resp.outcome = Outcome::NotFound;
    resp.error_code = -kErrNoSuchBucket;
    resp.job_id = req.job_id;
    resp.message = "bucket not found";
    return make_result(std::move(resp));
  }
  if (r < 0) {
    Response resp;
    resp.outcome = map_errno(r);
    resp.error_code = r;
    resp.job_id = req.job_id;
    resp.message = "get_bucket error: " + std::string(cpp_strerror(r));
    return make_result(std::move(resp));
  }

  rgw_bucket_dir_entry entry;
  r = find_entry(&dpp, ctx, bucket.get(), split, &entry, &trace);
  if (r == -ENOENT) {
    Response resp;
    resp.outcome = Outcome::NotFound;
    resp.error_code = -ENOENT;
    resp.job_id = req.job_id;
    resp.message = "object or version not found";
    return make_result(std::move(resp));
  }
  if (r < 0) {
    Response resp;
    resp.outcome = map_errno(r);
    resp.error_code = r;
    resp.job_id = req.job_id;
    resp.message = "list bucket error: " + std::string(cpp_strerror(r));
    return make_result(std::move(resp));
  }

  test_hooks::discover_after_index_read();

  HeadLookup hl = lookup_head(&dpp, bucket.get(), split.object_name, split.instance, entry);

  auto make_resp_from_entry = [&](const rgw_bucket_dir_entry& e) {
    Response resp;
    resp.job_id = req.job_id;
    resp.mtime_ns = to_ns(e.meta.mtime);
    resp.olh_epoch = e.versioned_epoch;
    resp.size = e.meta.size;
    resp.duration_us = 0;
    resp.storage_class = canonical_storage_class(e.meta.storage_class);
    return resp;
  };

  switch (hl.status) {
    case HeadLookupStatus::NullNoncurrent: {
#ifdef TRANSITIOND_TEST_HOOKS
      if (test_hooks::null_raw_head_probe_enabled()) {
        probe_null_raw_head(&dpp, bucket.get(), hl.entry);
      }
#endif
      Response resp = make_resp_from_entry(hl.entry);
      resp.outcome = Outcome::Discovered;
      resp.snapshot_flags = kSnapshotPresent;  // NOT ID_TAG_REAL, NOT IS_CURRENT
      resp.error_code = 0;
      resp.message = "non-current null version; head not verified; TRANSITION unsupported";
      return make_result(std::move(resp));
    }
    case HeadLookupStatus::EntryGone: {
      Response resp;
      resp.outcome = Outcome::NotFound;
      resp.error_code = -ENOENT;
      resp.job_id = req.job_id;
      resp.message = "object or version not found";
      return make_result(std::move(resp));
    }
    case HeadLookupStatus::HeadMissing: {
      Response resp = make_resp_from_entry(hl.entry);
      resp.outcome = Outcome::Unknown;
      resp.error_code = -ENOENT;
      resp.snapshot_flags = kSnapshotPresent;
      if (hl.entry.is_current()) {
        resp.snapshot_flags |= kSnapshotIsCurrent;
      }
      resp.message = "head not found while index entry exists; revalidate";
      return make_result(std::move(resp));
    }
    case HeadLookupStatus::ReadError: {
      Response resp;
      resp.outcome = map_errno(hl.error);
      resp.error_code = hl.error;
      resp.job_id = req.job_id;
      resp.message = "get_obj_state error: " + std::string(cpp_strerror(hl.error));
      return make_result(std::move(resp));
    }
    case HeadLookupStatus::RelistError: {
      Response resp;
      resp.outcome = map_errno(hl.error);
      resp.error_code = hl.error;
      resp.job_id = req.job_id;
      resp.message = "list bucket error: " + std::string(cpp_strerror(hl.error));
      return make_result(std::move(resp));
    }
    case HeadLookupStatus::Ok: {
      uint64_t head_mtime_ns = to_ns(hl.state->mtime);
      uint64_t index_mtime_ns = to_ns(hl.entry.meta.mtime);

      Response resp = make_resp_from_entry(hl.entry);
      resp.outcome = Outcome::Discovered;
      resp.snapshot_flags = kSnapshotPresent;
      if (head_id_tag_real(hl.state) && head_mtime_ns == index_mtime_ns) {
        resp.snapshot_flags |= kSnapshotIdTagReal;
      }
      if (hl.entry.is_current()) {
        resp.snapshot_flags |= kSnapshotIsCurrent;
      }
      resp.error_code = 0;
      if (head_mtime_ns != index_mtime_ns) {
        resp.message = "head generation differs from index entry";
      } else {
        resp.message = "";
      }
      return make_result(std::move(resp));
    }
  }

  Response resp;
  resp.outcome = Outcome::InternalError;
  resp.error_code = -EIO;
  resp.job_id = req.job_id;
  resp.message = "unknown head lookup status";
  return make_result(std::move(resp));
}

TransitionResult execute_transition(SalContext* ctx, const Request& req, int worker_id,
                                    InflightSet& inflight, std::atomic<bool>& shutting_down) {
  const auto t0 = std::chrono::steady_clock::now();
  const std::string prefix_str = "rgw-tier-transitiond[w" + std::to_string(worker_id) + "]: ";
  DoutPrefix dpp(ctx->cct.get(), dout_subsys, prefix_str.c_str());

  LookupTrace trace;
  TransitionPhases phases;

  auto make_result = [&](Response r, std::string_view d) -> TransitionResult {
    if (phases.precheck_us == 0) {
      phases.precheck_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - t0).count();
    }
    return {std::move(r), d, trace, phases};
  };

  SplitKey split;
  KeyParseError kerr = split_storage_key(req.storage_key_K, &split);
  if (kerr != KeyParseError::Ok) {
    Response resp;
    resp.outcome = Outcome::InvalidRequest;
    resp.job_id = req.job_id;
    resp.message = key_parse_error_to_string(kerr);
    return make_result(std::move(resp), "pre_invalid_key");
  }

  // Validate target storage class against configured allowlist
  const auto& allowed_classes = ctx->config->allowed_storage_classes;
  if (std::find(allowed_classes.begin(), allowed_classes.end(), req.target_storage_class) ==
      allowed_classes.end()) {
    Response resp;
    resp.outcome = Outcome::InvalidRequest;
    resp.job_id = req.job_id;
    resp.message = "target storage class not in allowed_storage_classes: " + req.target_storage_class;
    return make_result(std::move(resp), "pre_target_not_allowed");
  }

  // Try acquire in-flight guard
  auto guard = inflight.try_acquire(req.tenant, req.bucket_instance_id, req.storage_key_K);
  if (!guard.has_value()) {
    Response resp;
    resp.outcome = Outcome::Busy;
    resp.error_code = -EBUSY;
    resp.job_id = req.job_id;
    resp.message = "identity is currently undergoing transition in this daemon";
    return make_result(std::move(resp), "pre_busy");
  }

  if (shutting_down.load(std::memory_order_relaxed)) {
    Response resp;
    resp.outcome = Outcome::ShuttingDown;
    resp.job_id = req.job_id;
    resp.message = "daemon is shutting down";
    return make_result(std::move(resp), "pre_shutting_down");
  }

  const rgw_bucket bucket_key(req.tenant, req.bucket_name, req.bucket_instance_id);
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int r = ctx->driver->get_bucket(&dpp, nullptr, bucket_key, &bucket, null_yield);
  if (r == -ENOENT) {
    Response resp;
    resp.outcome = Outcome::NotFound;
    resp.error_code = -kErrNoSuchBucket;
    resp.job_id = req.job_id;
    resp.message = "bucket not found";
    return make_result(std::move(resp), "pre_bucket_not_found");
  }
  if (r < 0) {
    Response resp;
    resp.outcome = map_errno(r);
    resp.error_code = r;
    resp.job_id = req.job_id;
    resp.message = "get_bucket error: " + std::string(cpp_strerror(r));
    return make_result(std::move(resp), "pre_bucket_error");
  }

  const std::string placement_id = bucket->get_placement_rule().name;
  const auto& allowed_placements = ctx->config->allowed_placement_ids;
  if (std::find(allowed_placements.begin(), allowed_placements.end(), placement_id) ==
      allowed_placements.end()) {
    Response resp;
    resp.outcome = Outcome::InvalidRequest;
    resp.job_id = req.job_id;
    resp.message = "bucket placement rule not in allowed_placement_ids: " + placement_id;
    return make_result(std::move(resp), "pre_placement_not_allowed");
  }

  rgw_placement_rule target;
  target.inherit_from(bucket->get_placement_rule());
  target.storage_class = req.target_storage_class;
  if (!ctx->driver->valid_placement(target)) {
    Response resp;
    resp.outcome = Outcome::InvalidRequest;
    resp.error_code = -EINVAL;
    resp.job_id = req.job_id;
    resp.message = "invalid placement target for storage class: " + req.target_storage_class;
    return make_result(std::move(resp), "pre_invalid_placement");
  }

  std::unique_ptr<rgw::sal::PlacementTier> tier;
  int tier_r = ctx->driver->get_zone()->get_zonegroup().get_placement_tier(target, &tier);
  if (tier_r == 0 && tier && tier->get_tier_type() == "cloud-s3") {
    Response resp;
    resp.outcome = Outcome::Unsupported;
    resp.error_code = -ENOTSUP;
    resp.job_id = req.job_id;
    resp.message = "cloud-s3 tier not supported";
    return make_result(std::move(resp), "pre_cloud_tier");
  }

  rgw_bucket_dir_entry entry;
  r = find_entry(&dpp, ctx, bucket.get(), split, &entry, &trace);
  if (r == -ENOENT) {
    Response resp;
    resp.outcome = Outcome::NotFound;
    resp.error_code = -ENOENT;
    resp.job_id = req.job_id;
    resp.message = "object or version not found";
    return make_result(std::move(resp), "pre_entry_not_found");
  }
  if (r < 0) {
    Response resp;
    resp.outcome = map_errno(r);
    resp.error_code = r;
    resp.job_id = req.job_id;
    resp.message = "list bucket error: " + std::string(cpp_strerror(r));
    return make_result(std::move(resp), "pre_list_error");
  }

  DiscoveredSnapshot discovered;
  discovered.mtime_ns = to_ns(entry.meta.mtime);
  discovered.olh_epoch = entry.versioned_epoch;
  discovered.size = entry.meta.size;
  discovered.storage_class = canonical_storage_class(entry.meta.storage_class);
  discovered.is_current = entry.is_current();

  auto make_discovered_response = [&](Outcome outcome, int error_code, std::string msg,
                                      const DiscoveredSnapshot& snap) {
    Response resp;
    resp.outcome = outcome;
    resp.snapshot_flags = kSnapshotPresent;
    if (snap.id_tag_real) resp.snapshot_flags |= kSnapshotIdTagReal;
    if (snap.is_current) resp.snapshot_flags |= kSnapshotIsCurrent;
    resp.error_code = error_code;
    resp.mtime_ns = snap.mtime_ns;
    resp.olh_epoch = snap.olh_epoch;
    resp.size = snap.size;
    resp.duration_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - t0).count();
    resp.storage_class = snap.storage_class;
    resp.job_id = req.job_id;
    resp.message = std::move(msg);
    return resp;
  };

  auto snapshot_from_entry = [](const rgw_bucket_dir_entry& e) {
    DiscoveredSnapshot s;
    s.mtime_ns = to_ns(e.meta.mtime);
    s.olh_epoch = e.versioned_epoch;
    s.size = e.meta.size;
    s.storage_class = canonical_storage_class(e.meta.storage_class);
    s.is_current = e.is_current();
    return s;
  };

  // Reject CloudTiered objects
  if (entry.meta.category == RGWObjCategory::CloudTiered) {
    return make_result(make_discovered_response(Outcome::Unsupported, -ENOTSUP, "object is cloud tiered", discovered),
                       "pre_cloud_tiered");
  }

  // Check expected mtime fence
  if ((req.request_flags & kReqFlagHasExpectedMtime) &&
      discovered.mtime_ns != req.expected_mtime_ns) {
    return make_result(make_discovered_response(Outcome::Stale, -ECANCELED, "expected mtime mismatch", discovered),
                       "pre_expected_mtime_mismatch");
  }

  // Test hook pause point before head read (Section 5.3)
  test_hooks::precheck_after_index_read();

  HeadLookup hl = lookup_head(&dpp, bucket.get(), split.object_name, split.instance, entry);

  // Invariant comment:
  // Non-current null version is not supported by Reef native transition (D4).
  // Even if the index reports that the object is already in the target storage class,
  // we cannot read the head of the non-current null version via Reef's SAL without
  // following OLH (which resolves to the current version). Therefore we cannot verify
  // the head storage class (D6) and must return UNSUPPORTED.
  if (hl.status == HeadLookupStatus::NullNoncurrent) {
    DiscoveredSnapshot snap = snapshot_from_entry(hl.entry);
    snap.is_current = false;
    return make_result(make_discovered_response(Outcome::Unsupported, -ENOTSUP,
                                    "non-current null version is not supported by Reef native transition",
                                    snap),
                       "pre_null_noncurrent");
  }

  if (hl.status == HeadLookupStatus::EntryGone) {
    Response resp;
    resp.outcome = Outcome::NotFound;
    resp.error_code = -ENOENT;
    resp.job_id = req.job_id;
    resp.duration_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - t0).count();
    resp.message = "object or version not found";
    return make_result(std::move(resp), "pre_state_not_found");
  }

  if (hl.status == HeadLookupStatus::HeadMissing) {
    DiscoveredSnapshot snap = snapshot_from_entry(hl.entry);
    return make_result(make_discovered_response(Outcome::Unknown, -ENOENT,
                                    "head not found while index entry exists; revalidate",
                                    snap),
                       "pre_head_missing");
  }

  if (hl.status == HeadLookupStatus::ReadError) {
    Response resp;
    resp.outcome = map_errno(hl.error);
    resp.error_code = hl.error;
    resp.job_id = req.job_id;
    resp.duration_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - t0).count();
    resp.message = "get_obj_state error: " + std::string(cpp_strerror(hl.error));
    return make_result(std::move(resp), "pre_state_error");
  }

  if (hl.status == HeadLookupStatus::RelistError) {
    Response resp;
    resp.outcome = map_errno(hl.error);
    resp.error_code = hl.error;
    resp.job_id = req.job_id;
    resp.duration_us = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - t0).count();
    resp.message = "list bucket error: " + std::string(cpp_strerror(hl.error));
    return make_result(std::move(resp), "pre_relist_error");
  }

  // HeadLookupStatus::Ok:
  const uint64_t head_mtime_ns = to_ns(hl.state->mtime);

  // Invariant comment:
  // Checking early avoids publishing with an ID tag belonging to a different generation.
  // Notice discovered.id_tag_real remains false in this response snapshot.
  // Post-check and pre-check head verification do not fence a PUT that occurs after the head read;
  // it provides safety within the daemon without distributed transactions.
  if (head_mtime_ns != discovered.mtime_ns) {
    return make_result(make_discovered_response(Outcome::Stale, -ECANCELED,
                                    "head generation differs from index entry",
                                    discovered),
                       "pre_head_generation_mismatch");
  }

  discovered.id_tag_real = head_id_tag_real(hl.state);

  std::string head_class = head_storage_class(hl.state);
  std::string target_c = canonical_storage_class(target.storage_class);

  // Invariant comment:
  // ALREADY_IN_TARGET is returned ONLY after reading the head and confirming that BOTH the bucket index
  // and the head state match the target storage class for this generation (D6).
  // A real ID tag is NOT required for ALREADY_IN_TARGET because no new publication occurs.
  if (discovered.storage_class == target_c && head_class == target_c) {
    return make_result(make_discovered_response(Outcome::AlreadyInTarget, 0,
                                    "already in target storage class",
                                    discovered),
                       "pre_already_in_target");
  }

  // Invariant comment:
  // pre_index_head_class_mismatch occurs when index and head disagree on storage class despite
  // having identical generation mtimes (e.g. asynchronous index completion lagging behind a prior transition).
  // We return UNKNOWN so the caller revalidates, avoiding re-copying data that may already reside at target.
  if (discovered.storage_class != head_class) {
    return make_result(make_discovered_response(Outcome::Unknown, 0,
                                    "index and head storage class disagree; revalidate",
                                    discovered),
                       "pre_index_head_class_mismatch");
  }

  if (!discovered.id_tag_real) {
    return make_result(make_discovered_response(Outcome::Unsupported, -ENOTSUP, "missing or fake ID tag fence", discovered),
                       "pre_missing_id_tag");
  }

  // precheck_us ends before the before_native_transition test hook, so a paused hook is not
  // counted (FIX_v1 F-D1). The hook is a no-op outside the testhooks binary.
  phases.precheck_us = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - t0).count();

  // Test hook pause point immediately before native transition (FIX_v3 §5.7)
  test_hooks::before_native_transition();

  // Execute native transition using hl.obj (do not allocate a new object between head read and transition)
  uint32_t flags = ctx->log_op_flags;
  const auto t_copy_start = std::chrono::steady_clock::now();
  r = hl.obj->transition(bucket.get(), target, entry.meta.mtime,
                         entry.versioned_epoch, &dpp, null_yield, flags);
  phases.copy_us = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - t_copy_start).count();

  // Always execute post-check regardless of transition return value
  const auto t_post_start = std::chrono::steady_clock::now();
  PostCheckResult post = run_post_check(&dpp, bucket.get(), split.object_name, split.instance);
  phases.postcheck_us = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - t_post_start).count();

  // Classify outcome using Section 9.3 decision table
  ClassificationResult cres = classify_transition(r, discovered, post, target.storage_class);

  Response resp;
  resp.outcome = cres.outcome;
  resp.error_code = cres.error_code;
  resp.job_id = req.job_id;
  resp.duration_us = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - t0).count();

  // Invariant comment: Do not set SNAPSHOT_PRESENT from post unless index fields were filled (post.found == true).
  // If post.found is false (e.g. read error or entry gone), fallback to discovered snapshot data.
  if (post.found) {
    resp.snapshot_flags = kSnapshotPresent;
    if (post.id_tag_real && post.head_mtime_ns == post.index_mtime_ns) {
      resp.snapshot_flags |= kSnapshotIdTagReal;
    }
    if (post.is_current) resp.snapshot_flags |= kSnapshotIsCurrent;
    resp.mtime_ns = post.index_mtime_ns;
    resp.olh_epoch = post.olh_epoch;
    resp.size = post.size;
    resp.storage_class = post.index_class;
  } else {
    resp.snapshot_flags = kSnapshotPresent;
    if (discovered.id_tag_real) resp.snapshot_flags |= kSnapshotIdTagReal;
    if (discovered.is_current) resp.snapshot_flags |= kSnapshotIsCurrent;
    resp.mtime_ns = discovered.mtime_ns;
    resp.olh_epoch = discovered.olh_epoch;
    resp.size = discovered.size;
    resp.storage_class = discovered.storage_class;
  }

  std::string_view decision;
  if (cres.row == "1") {
    resp.message = "generation stale or publication fenced";
    decision = "row1";
  } else if (cres.row == "2") {
    resp.message = "post-check read error: " + std::string(cpp_strerror(cres.error_code));
    decision = "row2";
  } else if (cres.row == "3") {
    resp.message = "object not found after transition";
    decision = "row3";
  } else if (cres.row == "3b") {
    resp.message = "head not found after transition while index entry exists; revalidate";
    decision = "row3b";
  } else if (cres.row == "3c") {
    resp.message = "null version became non-current; head not verified";
    decision = "row3c";
  } else if (cres.row == "4") {
    resp.message = "generation changed (index mtime differs)";
    decision = "row4";
  } else if (cres.row == "4b") {
    resp.message = "head generation differs from discovered; revalidate";
    decision = "row4b";
  } else if (cres.row == "5") {
    resp.message = "transition completed";
    decision = "row5";
  } else if (cres.row == "6") {
    resp.message = "index and head storage class disagree";
    decision = "row6";
  } else if (cres.row == "7") {
    resp.message = "transition returned 0 but post-check not in target";
    decision = "row7";
  } else if (cres.row == "8") {
    resp.message = "native transition returned ENOENT but post-check found the entry; revalidate";
    decision = "row8";
  } else if (cres.row == "9") {
    resp.message = std::string(cpp_strerror(cres.error_code));
    decision = "row9";
  } else {
    resp.message = std::string(cpp_strerror(cres.error_code));
    decision = "row10";
  }

  return make_result(std::move(resp), decision);
}

}  // namespace rgw::tier::transition
