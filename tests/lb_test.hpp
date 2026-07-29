#pragma once

// Minimal test harness for the M0 scaffold: zero dependencies, zero CMake
// compatibility risk. Swappable for doctest/Catch2 when deps are vendored.

#include <cstdio>
#include <vector>

namespace lbtest {

struct Case {
  const char* name;
  void (*fn)();
};

inline std::vector<Case>& cases() {
  static std::vector<Case> c;
  return c;
}

inline int& failures() {
  static int f = 0;
  return f;
}

struct Registrar {
  Registrar(const char* name, void (*fn)()) { cases().push_back({name, fn}); }
};

}  // namespace lbtest

#define LB_TEST(name)                                             \
  static void lb_test_fn_##name();                                \
  static ::lbtest::Registrar lb_test_reg_##name{#name,            \
                                                &lb_test_fn_##name}; \
  static void lb_test_fn_##name()

#define LB_CHECK(expr)                                                         \
  do {                                                                         \
    if (!(expr)) {                                                             \
      ++::lbtest::failures();                                                  \
      std::printf("    FAIL %s:%d: %s\n", __FILE__, __LINE__, #expr);          \
    }                                                                          \
  } while (0)

// Same, but abandons the case. LB_CHECK deliberately continues so one test
// reports every failure it can find — which makes it the wrong tool in front of
// a dereference. `LB_CHECK(v.size() == 2)` does not stop the next line reading
// `v[1]` of an empty vector, and the segfault that follows takes the results of
// every later test with it: the binary exits 139 having reported nothing, so a
// test that correctly detected a bug looks like a broken harness. Use
// LB_REQUIRE for anything the following lines dereference, index or unwrap.
#define LB_REQUIRE(expr)                                                       \
  do {                                                                         \
    if (!(expr)) {                                                             \
      ++::lbtest::failures();                                                  \
      std::printf("    FAIL %s:%d: %s (cannot continue)\n", __FILE__, __LINE__, \
                  #expr);                                                      \
      return;                                                                  \
    }                                                                          \
  } while (0)
