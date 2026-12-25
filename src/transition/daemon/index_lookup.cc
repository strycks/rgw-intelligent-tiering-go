// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Pure index point lookup key builder and entry resolution.
// Inputs/Outputs: Object index name and instance -> index keys; OMAP entry views -> Resolution.
// Ownership: Pure algorithm module; no Ceph headers, no network, no state mutation.
// What it does NOT do: Does not read RADOS, does not call Ceph SAL, does not execute listings.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §3

#include "daemon/index_lookup.h"

namespace rgw::tier::transition {

namespace {

constexpr std::string_view kVersionedPrefix = "\x80" "1000_";
constexpr std::string_view kInstanceTag = std::string_view("\0i", 2);
constexpr std::string_view kDeleteMarkerTag = std::string_view("\0d", 2);

}  // namespace

std::string_view lookup_path_to_string(LookupPath p) noexcept {
  switch (p) {
    case LookupPath::None:
      return "none";
    case LookupPath::Point:
      return "point";
    case LookupPath::PointNotFound:
      return "point_not_found";
    case LookupPath::FallbackAbsent:
      return "fallback_absent";
    case LookupPath::FallbackPending:
      return "fallback_pending";
    case LookupPath::FallbackMismatch:
      return "fallback_mismatch";
    case LookupPath::FallbackError:
      return "fallback_error";
    case LookupPath::List:
      return "list";
  }
  return "none";
}

std::vector<std::string> IndexKeys::all() const {
  if (!instance_key.empty()) {
    return {instance_key};
  }
  return {plain_key, null_data_key, null_dm_key};
}

IndexKeys build_index_keys(std::string_view index_name, std::string_view instance) {
  // Key encoding mirrors internal Reef v18.2.5 cls_rgw encoding (cls_rgw.cc:47-65, 317-338).
  // This is internal Ceph encoding and not an external contract.
  IndexKeys keys;
  if (!instance.empty()) {
    keys.instance_key.reserve(kVersionedPrefix.size() + index_name.size() + kInstanceTag.size() + instance.size());
    keys.instance_key.append(kVersionedPrefix);
    keys.instance_key.append(index_name);
    keys.instance_key.append(kInstanceTag);
    keys.instance_key.append(instance);
  } else {
    keys.plain_key = std::string(index_name);

    keys.null_data_key.reserve(kVersionedPrefix.size() + index_name.size() + kInstanceTag.size());
    keys.null_data_key.append(kVersionedPrefix);
    keys.null_data_key.append(index_name);
    keys.null_data_key.append(kInstanceTag);

    keys.null_dm_key.reserve(keys.null_data_key.size() + kDeleteMarkerTag.size());
    keys.null_dm_key.append(keys.null_data_key);
    keys.null_dm_key.append(kDeleteMarkerTag);
  }
  return keys;
}

Resolution resolve_index_entry(std::string_view index_name, std::string_view instance,
                               const std::map<std::string, EntryView>& found) {
  IndexKeys keys = build_index_keys(index_name, instance);

  std::string cand_key;
  EntryView cand;

  if (!instance.empty()) {
    auto it = found.find(keys.instance_key);
    if (it == found.end()) {
      return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackAbsent};
    }
    cand_key = keys.instance_key;
    cand = it->second;
  } else {
    auto it_p = found.find(keys.plain_key);
    if (it_p == found.end()) {
      return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackAbsent};
    }
    if (!it_p->second.decoded) {
      return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackMismatch};
    }
    if (it_p->second.flags & kDirEntryFlagVerMarker) {
      // Invariant: TLI5: Resolve empty instance in order K1 -> K3 -> K2 like cls_rgw read_key_entry
      auto it_dm = found.find(keys.null_dm_key);
      if (it_dm != found.end()) {
        cand_key = keys.null_dm_key;
        cand = it_dm->second;
      } else {
        auto it_data = found.find(keys.null_data_key);
        if (it_data != found.end()) {
          cand_key = keys.null_data_key;
          cand = it_data->second;
        } else {
          return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackAbsent};
        }
      }
    } else {
      cand_key = keys.plain_key;
      cand = it_p->second;
    }
  }

  // Invariant: TLI1: Point lookup result is only used directly when resolved entry has matching key name, matching instance, empty pending_map, and exists or is delete marker
  // Invariant: TLI2: Absent key never yields direct NOT_FOUND; only clean delete marker does
  if (!cand.decoded) {
    return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackMismatch};
  }
  if (cand.key_name != index_name || cand.key_instance != instance) {
    return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackMismatch};
  }
  if (cand.pending) {
    return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackPending};
  }
  if (!cand.exists && !(cand.flags & kDirEntryFlagDeleteMarker)) {
    return Resolution{Resolution::Kind::Fallback, "", LookupPath::FallbackPending};
  }
  if (cand.flags & kDirEntryFlagDeleteMarker) {
    return Resolution{Resolution::Kind::NotFound, cand_key, LookupPath::PointNotFound};
  }
  return Resolution{Resolution::Kind::Use, cand_key, LookupPath::Point};
}

}  // namespace rgw::tier::transition
