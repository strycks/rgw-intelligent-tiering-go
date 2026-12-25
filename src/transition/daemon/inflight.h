// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: In-flight deduplication set and RAII guard per object identity.
// Inputs/Outputs: Identity key -> engaged Guard or empty optional if already in-flight.
// Ownership: Thread-safe synchronized container; Guard cleans up on destruction.
// What it does NOT do: Does not persist state, does not communicate across processes.

#ifndef RGW_TIER_TRANSITION_DAEMON_INFLIGHT_H_
#define RGW_TIER_TRANSITION_DAEMON_INFLIGHT_H_

#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>

namespace rgw::tier::transition {

class InflightSet {
 public:
  class Guard {
   public:
    Guard() noexcept = default;
    ~Guard();

    Guard(Guard&& other) noexcept;
    Guard& operator=(Guard&& other) noexcept;

    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;

    explicit operator bool() const noexcept { return set_ != nullptr; }
    void release() noexcept;

   private:
    friend class InflightSet;
    Guard(InflightSet* set, std::string key);

    InflightSet* set_{nullptr};
    std::string key_;
  };

  InflightSet() = default;
  ~InflightSet() = default;

  InflightSet(const InflightSet&) = delete;
  InflightSet& operator=(const InflightSet&) = delete;

  // Attempts to acquire an in-flight guard for key.
  // Returns an engaged Guard if acquired, or std::nullopt if the key is already in-flight (BUSY).
  // Mutex is held briefly during insertion and released immediately.
  std::optional<Guard> try_acquire(std::string key);

  // Helper taking canonical identity components (tenant, bucket_instance_id, K)
  std::optional<Guard> try_acquire(std::string_view tenant,
                                   std::string_view bucket_instance_id,
                                   std::string_view storage_key_K);

  size_t size() const;

 private:
  void erase_key(const std::string& key);

  mutable std::mutex mu_;
  std::unordered_set<std::string> keys_;
};

}  // namespace rgw::tier::transition

#endif  // RGW_TIER_TRANSITION_DAEMON_INFLIGHT_H_
