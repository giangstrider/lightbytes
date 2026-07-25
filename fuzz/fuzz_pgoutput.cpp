// libFuzzer target for the pgoutput frame classifier (and, as it grows in
// v0.1, the full zero-copy parser). The parser handles bytes from the
// network; it must never crash, over-read, or leak on any input.
//
// Build: cmake -DLB_FUZZ=ON (requires clang with -fsanitize=fuzzer; CI runs
// this on Linux — Apple clang does not ship libFuzzer).

#include <cstddef>
#include <cstdint>
#include <span>
#include <variant>

#include "lb/pgoutput/parser.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
  const std::span<const std::byte> frame{reinterpret_cast<const std::byte*>(data), size};
  const auto msg = lb::pgoutput::parse(frame);
  if (msg.has_value()) {
    // Touch the parsed value so the optimizer cannot elide the parse.
    volatile auto index = msg->index();
    (void)index;
  }
  return 0;
}
