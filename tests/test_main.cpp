#include "lb_test.hpp"

int main() {
  for (const auto& c : lbtest::cases()) {
    std::printf("  RUN  %s\n", c.name);
    // Flush before running, not after: if the case crashes, the buffered name
    // is what identifies it. Without this the output stops mid-word several
    // cases earlier — a segfault in one test reads as a segfault in whichever
    // one happened to fill the last buffer, which cost real time once.
    std::fflush(stdout);
    c.fn();
  }
  const int failed = lbtest::failures();
  std::printf("\n%zu tests, %d failed check(s)\n", lbtest::cases().size(), failed);
  return failed == 0 ? 0 : 1;
}
