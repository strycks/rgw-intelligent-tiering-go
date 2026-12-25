// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Unit tests for pure index point lookup key builder and entry resolution.
// Inputs/Outputs: Runs unit tests U-LK-01 through U-LK-06 and returns 0 on success.
// Ownership: Test program.
// What it does NOT do: Does not make Ceph calls or network requests.
// Spec: docs/PLANS/transition-lookup/PLAN_v1.md §12.1

#include "daemon/index_lookup.h"
#include "tests/test_main.h"

#include <iostream>
#include <map>
#include <string>
#include <vector>

namespace rgw::tier::transition {

void test_U_LK_01() {
  std::cout << "U-LK-01: build_index_keys with instance\n";
  auto keys = build_index_keys("obj", "v1");
  std::string expected_key = std::string("\x80" "1000_obj") + std::string("\0i", 2) + "v1";

  ASSERT_EQ(keys.instance_key.size(), expected_key.size());
  ASSERT_EQ(keys.instance_key, expected_key);
  ASSERT_TRUE(keys.plain_key.empty());
  ASSERT_TRUE(keys.null_data_key.empty());
  ASSERT_TRUE(keys.null_dm_key.empty());

  auto all = keys.all();
  ASSERT_EQ(all.size(), 1u);
  ASSERT_EQ(all[0], expected_key);
}

void test_U_LK_02() {
  std::cout << "U-LK-02: build_index_keys with empty instance\n";
  auto keys = build_index_keys("_obj", "");
  std::string expected_plain = "_obj";
  std::string expected_null_data = std::string("\x80" "1000__obj") + std::string("\0i", 2);
  std::string expected_null_dm = expected_null_data + std::string("\0d", 2);

  ASSERT_EQ(keys.plain_key, expected_plain);
  ASSERT_EQ(keys.null_data_key, expected_null_data);
  ASSERT_EQ(keys.null_dm_key, expected_null_dm);
  ASSERT_TRUE(keys.instance_key.empty());

  auto all = keys.all();
  ASSERT_EQ(all.size(), 3u);
  ASSERT_EQ(all[0], expected_plain);
  ASSERT_EQ(all[1], expected_null_data);
  ASSERT_EQ(all[2], expected_null_dm);
}

void test_U_LK_03() {
  std::cout << "U-LK-03: resolve non-empty instance\n";
  const std::string name = "obj";
  const std::string inst = "v1";
  auto keys = build_index_keys(name, inst);

  // 1. Absent -> Fallback/FallbackAbsent
  std::map<std::string, EntryView> found;
  auto r1 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r1.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r1.path), static_cast<int>(LookupPath::FallbackAbsent));

  // 2. decoded=false -> FallbackMismatch
  EntryView ev;
  ev.decoded = false;
  ev.key_name = name;
  ev.key_instance = inst;
  ev.exists = true;
  found[keys.instance_key] = ev;
  auto r2 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r2.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r2.path), static_cast<int>(LookupPath::FallbackMismatch));

  // 3. Different key_instance -> FallbackMismatch
  ev.decoded = true;
  ev.key_instance = "v2";
  found[keys.instance_key] = ev;
  auto r3 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r3.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r3.path), static_cast<int>(LookupPath::FallbackMismatch));

  // 3b. Different key_name -> FallbackMismatch
  ev.key_instance = inst;
  ev.key_name = "other";
  found[keys.instance_key] = ev;
  auto r3b = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r3b.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r3b.path), static_cast<int>(LookupPath::FallbackMismatch));

  // 4. Pending -> FallbackPending
  ev.key_name = name;
  ev.pending = true;
  found[keys.instance_key] = ev;
  auto r4 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r4.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r4.path), static_cast<int>(LookupPath::FallbackPending));

  // 5. !exists without delete marker -> FallbackPending
  ev.pending = false;
  ev.exists = false;
  ev.flags = 0;
  found[keys.instance_key] = ev;
  auto r5 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r5.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r5.path), static_cast<int>(LookupPath::FallbackPending));

  // 6. Clean delete marker -> NotFound/PointNotFound
  ev.flags = kDirEntryFlagDeleteMarker;
  found[keys.instance_key] = ev;
  auto r6 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r6.kind), static_cast<int>(Resolution::Kind::NotFound));
  ASSERT_EQ(static_cast<int>(r6.path), static_cast<int>(LookupPath::PointNotFound));
  ASSERT_EQ(r6.key, keys.instance_key);

  // 7. Clean entry -> Use/Point with key = instance_key
  ev.exists = true;
  ev.flags = 0;
  found[keys.instance_key] = ev;
  auto r7 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r7.kind), static_cast<int>(Resolution::Kind::Use));
  ASSERT_EQ(static_cast<int>(r7.path), static_cast<int>(LookupPath::Point));
  ASSERT_EQ(r7.key, keys.instance_key);
}

void test_U_LK_04() {
  std::cout << "U-LK-04: resolve empty instance\n";
  const std::string name = "obj";
  const std::string inst = "";
  auto keys = build_index_keys(name, inst);

  // 1. K1 absent -> FallbackAbsent
  std::map<std::string, EntryView> found;
  auto r1 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r1.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r1.path), static_cast<int>(LookupPath::FallbackAbsent));

  // 2. K1 clean without marker flag -> Use(K1)
  EntryView k1;
  k1.decoded = true;
  k1.key_name = name;
  k1.key_instance = "";
  k1.exists = true;
  k1.flags = 0;
  found[keys.plain_key] = k1;
  auto r2 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r2.kind), static_cast<int>(Resolution::Kind::Use));
  ASSERT_EQ(static_cast<int>(r2.path), static_cast<int>(LookupPath::Point));
  ASSERT_EQ(r2.key, keys.plain_key);

  // 3. K1 marker + K3 + K2 -> chooses K3 (DM -> PointNotFound)
  k1.flags = kDirEntryFlagVerMarker;
  found[keys.plain_key] = k1;

  EntryView k2;
  k2.decoded = true;
  k2.key_name = name;
  k2.key_instance = "";
  k2.exists = true;
  k2.flags = 0;
  found[keys.null_data_key] = k2;

  EntryView k3;
  k3.decoded = true;
  k3.key_name = name;
  k3.key_instance = "";
  k3.exists = false;
  k3.flags = kDirEntryFlagDeleteMarker;
  found[keys.null_dm_key] = k3;

  auto r3 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r3.kind), static_cast<int>(Resolution::Kind::NotFound));
  ASSERT_EQ(static_cast<int>(r3.path), static_cast<int>(LookupPath::PointNotFound));
  ASSERT_EQ(r3.key, keys.null_dm_key);

  // 4. K1 marker + K2 only -> Use(K2)
  found.erase(keys.null_dm_key);
  auto r4 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r4.kind), static_cast<int>(Resolution::Kind::Use));
  ASSERT_EQ(static_cast<int>(r4.path), static_cast<int>(LookupPath::Point));
  ASSERT_EQ(r4.key, keys.null_data_key);

  // 5. K1 marker, neither K2 nor K3 -> FallbackAbsent
  found.erase(keys.null_data_key);
  auto r5 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r5.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r5.path), static_cast<int>(LookupPath::FallbackAbsent));

  // 6. K1 decoded=false -> FallbackMismatch
  k1.decoded = false;
  found[keys.plain_key] = k1;
  auto r6 = resolve_index_entry(name, inst, found);
  ASSERT_EQ(static_cast<int>(r6.kind), static_cast<int>(Resolution::Kind::Fallback));
  ASSERT_EQ(static_cast<int>(r6.path), static_cast<int>(LookupPath::FallbackMismatch));
}

void test_U_LK_05() {
  std::cout << "U-LK-05: resolve never returns NotFound when required key is absent\n";
  const std::string name = "obj";
  const std::string inst = "";
  auto keys = build_index_keys(name, inst);

  // Iterate all combinations of K1, K2, K3 presence (2^3 = 8)
  for (bool has_k1 : {false, true}) {
    for (bool has_k2 : {false, true}) {
      for (bool has_k3 : {false, true}) {

    for (bool k1_marker : {false, true}) {
      for (bool k1_dm : {false, true}) {
        for (bool k2_dm : {false, true}) {
          for (bool k3_dm : {false, true}) {
            std::map<std::string, EntryView> found;

            if (has_k1) {
              EntryView e1;
              e1.decoded = true;
              e1.key_name = name;
              e1.key_instance = "";
              e1.exists = !k1_dm;
              e1.flags = static_cast<uint16_t>((k1_marker ? kDirEntryFlagVerMarker : 0) |
                                               (k1_dm ? kDirEntryFlagDeleteMarker : 0));
              found[keys.plain_key] = e1;
            }

            if (has_k2) {
              EntryView e2;
              e2.decoded = true;
              e2.key_name = name;
              e2.key_instance = "";
              e2.exists = !k2_dm;
              e2.flags = static_cast<uint16_t>(k2_dm ? kDirEntryFlagDeleteMarker : 0);
              found[keys.null_data_key] = e2;
            }

            if (has_k3) {
              EntryView e3;
              e3.decoded = true;
              e3.key_name = name;
              e3.key_instance = "";
              e3.exists = !k3_dm;
              e3.flags = static_cast<uint16_t>(k3_dm ? kDirEntryFlagDeleteMarker : 0);
              found[keys.null_dm_key] = e3;
            }

            auto res = resolve_index_entry(name, inst, found);
            if (res.kind == Resolution::Kind::NotFound) {
              ASSERT_EQ(static_cast<int>(res.path), static_cast<int>(LookupPath::PointNotFound));
              ASSERT_FALSE(res.key.empty());
              auto it = found.find(res.key);
              ASSERT_TRUE(it != found.end());
              ASSERT_TRUE((it->second.flags & kDirEntryFlagDeleteMarker) != 0);
            }
          }
        }
      }
    }
  }
}
}
}

void test_U_LK_06() {
  std::cout << "U-LK-06: lookup_path_to_string for all 8 values\n";
  ASSERT_EQ(lookup_path_to_string(LookupPath::None), "none");
  ASSERT_EQ(lookup_path_to_string(LookupPath::Point), "point");
  ASSERT_EQ(lookup_path_to_string(LookupPath::PointNotFound), "point_not_found");
  ASSERT_EQ(lookup_path_to_string(LookupPath::FallbackAbsent), "fallback_absent");
  ASSERT_EQ(lookup_path_to_string(LookupPath::FallbackPending), "fallback_pending");
  ASSERT_EQ(lookup_path_to_string(LookupPath::FallbackMismatch), "fallback_mismatch");
  ASSERT_EQ(lookup_path_to_string(LookupPath::FallbackError), "fallback_error");
  ASSERT_EQ(lookup_path_to_string(LookupPath::List), "list");
}

}  // namespace rgw::tier::transition

int main() {
  std::cout << "Starting index_lookup_test...\n";
  rgw::tier::transition::test_U_LK_01();
  rgw::tier::transition::test_U_LK_02();
  rgw::tier::transition::test_U_LK_03();
  rgw::tier::transition::test_U_LK_04();
  rgw::tier::transition::test_U_LK_05();
  rgw::tier::transition::test_U_LK_06();

  if (rgw::tier::transition::test::g_failures == 0) {
    std::cout << "[  PASSED  ] All index_lookup tests passed successfully.\n";
    return 0;
  }
  std::cerr << "[  FAILED  ] " << rgw::tier::transition::test::g_failures
            << " assertion failure(s).\n";
  return 1;
}
