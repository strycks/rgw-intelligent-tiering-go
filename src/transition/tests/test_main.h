// SPDX-License-Identifier: LGPL-2.1-or-later
// Responsibility: Minimal assertion macros and lightweight test harness without third-party dependencies.
// Inputs/Outputs: Standard console error logging and non-zero exit code on failure.
// Ownership: Test utility header; included by standalone test programs.
// What it does NOT do: Does not implement complex mocking or BDD DSLs.

#ifndef RGW_TIER_TRANSITION_TESTS_TEST_MAIN_H_
#define RGW_TIER_TRANSITION_TESTS_TEST_MAIN_H_

#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

namespace rgw::tier::transition::test {

inline int g_failures = 0;
inline int g_tests_run = 0;

inline void report_failure(const char* file, int line, const char* expr, const std::string& msg = "") {
  std::cerr << "[FAILED] " << file << ":" << line << ": " << expr;
  if (!msg.empty()) {
    std::cerr << " (" << msg << ")";
  }
  std::cerr << "\n";
  g_failures++;
}

}  // namespace rgw::tier::transition::test

#define TEST_CASE(name) \
  void name(); \
  struct Runner_##name { \
    Runner_##name() { \
      std::cout << "[ RUN      ] " << #name << "\n"; \
      rgw::tier::transition::test::g_tests_run++; \
      int prev_failures = rgw::tier::transition::test::g_failures; \
      name(); \
      if (rgw::tier::transition::test::g_failures == prev_failures) { \
        std::cout << "[       OK ] " << #name << "\n"; \
      } else { \
        std::cout << "[  FAILED  ] " << #name << "\n"; \
      } \
    } \
  }; \
  void name()

#define ASSERT_TRUE(cond) \
  do { \
    if (!(cond)) { \
      rgw::tier::transition::test::report_failure(__FILE__, __LINE__, #cond); \
      return; \
    } \
  } while (0)

#define ASSERT_FALSE(cond) \
  do { \
    if (cond) { \
      rgw::tier::transition::test::report_failure(__FILE__, __LINE__, "NOT (" #cond ")"); \
      return; \
    } \
  } while (0)

#define ASSERT_EQ(a, b) \
  do { \
    if (!((a) == (b))) { \
      rgw::tier::transition::test::report_failure(__FILE__, __LINE__, #a " == " #b); \
      return; \
    } \
  } while (0)

#define ASSERT_NE(a, b) \
  do { \
    if (!((a) != (b))) { \
      rgw::tier::transition::test::report_failure(__FILE__, __LINE__, #a " != " #b); \
      return; \
    } \
  } while (0)

#define ASSERT_THROW(expr, ExcType) \
  do { \
    bool threw = false; \
    try { \
      (void)(expr); \
    } catch (const ExcType&) { \
      threw = true; \
    } catch (...) { \
      rgw::tier::transition::test::report_failure(__FILE__, __LINE__, #expr " threw wrong type"); \
      return; \
    } \
    if (!threw) { \
      rgw::tier::transition::test::report_failure(__FILE__, __LINE__, #expr " did not throw " #ExcType); \
      return; \
    } \
  } while (0)

#endif  // RGW_TIER_TRANSITION_TESTS_TEST_MAIN_H_
