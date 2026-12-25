// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Pure index point lookup key builder and entry resolution.
// Inputs/Outputs: Object index name and instance -> index keys; OMAP entry views -> Resolution.
// Ownership: Pure algorithm module; no Ceph headers, no network, no state mutation.
// What it does NOT do: Does not read RADOS, does not call Ceph SAL, does not execute listings.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §3

#ifndef RGW_TIER_TRANSITION_DAEMON_INDEX_LOOKUP_H_
#define RGW_TIER_TRANSITION_DAEMON_INDEX_LOOKUP_H_

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace rgw::tier::transition {

enum class IndexLookupMode { Point, List };

enum class LookupPath {
  None,              // request ended before the index lookup
  Point,             // clean entry from the point read was used
  PointNotFound,     // clean delete marker from the point read -> NOT_FOUND
  FallbackAbsent,    // required key absent -> listing
  FallbackPending,   // pending op or !exists -> listing
  FallbackMismatch,  // decode failure or key/instance mismatch -> listing
  FallbackError,     // shard read error or non-Normal layout -> listing
  List,              // mode list: listing only
};

// "none", "point", "point_not_found", "fallback_absent", "fallback_pending",
// "fallback_mismatch", "fallback_error", "list"
std::string_view lookup_path_to_string(LookupPath p) noexcept;

// Flag values of rgw_bucket_dir_entry (cls_rgw_types.h:369-375).
inline constexpr uint16_t kDirEntryFlagVer = 0x1;
inline constexpr uint16_t kDirEntryFlagCurrent = 0x2;
inline constexpr uint16_t kDirEntryFlagDeleteMarker = 0x4;
inline constexpr uint16_t kDirEntryFlagVerMarker = 0x8;

struct IndexKeys {
  std::string instance_key;  // non-empty instance only
  std::string plain_key;     // empty instance only: K1
  std::string null_data_key; // empty instance only: K2
  std::string null_dm_key;   // empty instance only: K3
  [[nodiscard]] std::vector<std::string> all() const;  // keys to request, in the order K1,K2,K3 or {instance_key}
};

// index_name is rgw_obj_key::get_index_key_name() (ns empty). instance "" means null/unversioned.
IndexKeys build_index_keys(std::string_view index_name, std::string_view instance);

struct EntryView {
  bool decoded{false};
  std::string key_name;
  std::string key_instance;
  uint16_t flags{0};
  bool exists{false};
  bool pending{false};  // !pending_map.empty()
};

struct Resolution {
  enum class Kind { Use, NotFound, Fallback } kind{Kind::Fallback};
  std::string key;      // OMAP key of the chosen entry (Use / NotFound)
  LookupPath path{LookupPath::FallbackAbsent};
};

// found: OMAP key -> view, only for keys returned by the read.
Resolution resolve_index_entry(std::string_view index_name, std::string_view instance,
                               const std::map<std::string, EntryView>& found);

struct LookupTrace {
  LookupPath path = LookupPath::None;
  uint64_t lookup_us{0};   // duration of the whole find_entry call (point read + fallback listing)
};

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_INDEX_LOOKUP_H_
