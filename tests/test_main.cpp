#include "lb_test.hpp"

int main() {
  for (const auto& c : lbtest::cases()) {
    std::printf("  RUN  %s\n", c.name);
    c.fn();
  }
  const int failed = lbtest::failures();
  std::printf("\n%zu tests, %d failed check(s)\n", lbtest::cases().size(), failed);
  return failed == 0 ? 0 : 1;
}
