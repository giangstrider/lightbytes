// libFuzzer target for the JSON parser.
//
// The documents it reads are responses from object stores and warehouse APIs, and
// a progress object read back from a bucket anyone with write access can touch.
// So the bytes are untrusted in the same sense pgoutput frames are: the parser
// must never crash, over-read, or recurse without bound on any input.
//
// Build: cmake -DLB_FUZZ=ON (requires clang with -fsanitize=fuzzer; CI runs this
// on Linux — Apple clang does not ship libFuzzer).

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "lb/format/json.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
  const std::string_view text(reinterpret_cast<const char*>(data), size);
  auto v = lb::format::parse(text);
  if (v.has_value()) {
    // Walk what was parsed so the optimizer cannot elide the work, and so the
    // accessors and the path walker are fuzzed too, not just the tokenizer.
    volatile auto kind = static_cast<int>(v->kind());
    (void)kind;
    if (const auto* obj = v->as_object()) {
      for (const auto& [key, member] : *obj) {
        volatile auto k = static_cast<int>(member.kind());
        (void)k;
        (void)v->at(key);
      }
    }
    if (const auto* arr = v->as_array()) {
      for (const auto& item : *arr) {
        volatile auto k = static_cast<int>(item.kind());
        (void)k;
      }
    }
    (void)v->as_u64();
    (void)v->as_string();
  }
  return 0;
}
