// Responsibility: Test hook pause points for deterministic concurrency race tests.
// Inputs/Outputs: Environment variable configuration -> synchronized pause/release via marker files.
// Ownership: Test instrumentation; completely compiled out in production builds.
// Spec: docs/PLANS/transition-nopostcheck/PLAN_v1.md §5.2

#ifndef RGW_TIER_TRANSITION_DAEMON_TEST_HOOKS_H_
#define RGW_TIER_TRANSITION_DAEMON_TEST_HOOKS_H_

namespace rgw::tier::transition::test_hooks {

#ifdef TRANSITIOND_TEST_HOOKS

// True only in binaries compiled with TRANSITIOND_TEST_HOOKS and pause dir configured.
bool enabled() noexcept;

// Reads RGW_TIER_TRANSITIOND_TEST_PAUSE_DIR and RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE.
void init_from_env();

// Generic file-based pause point. `name` is a static literal.
void pause_point(const char* name);

// True when RGW_TIER_TRANSITIOND_TEST_NULL_RAW_HEAD_PROBE=1 was set at startup (spike D7).
bool null_raw_head_probe_enabled() noexcept;

#else

inline bool enabled() noexcept { return false; }
inline void init_from_env() {}
inline void pause_point(const char*) {}
inline bool null_raw_head_probe_enabled() noexcept { return false; }

#endif

// Named pause points (keep as inline wrappers so call sites stay readable).
inline void after_get_bucket() { pause_point("after_get_bucket"); }
inline void discover_after_index_read() { pause_point("discover"); }
inline void precheck_after_index_read() { pause_point("precheck"); }
inline void before_native_transition() { pause_point("pretransition"); }
inline void after_native_transition() { pause_point("post_transition"); }
inline void postcheck_after_index_read() { pause_point("postcheck"); }

}  // namespace rgw::tier::transition::test_hooks

#endif  // RGW_TIER_TRANSITION_DAEMON_TEST_HOOKS_H_
