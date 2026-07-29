// libFuzzer target for the MySQL wire protocol parsers.
//
// These read bytes straight off a socket during the handshake, before anything is
// authenticated — so they parse input from an unauthenticated peer. The bar is the
// same as for pgoutput: never crash, never over-read, never loop away.
//
// Build: cmake -DLB_FUZZ=ON (requires clang with -fsanitize=fuzzer; CI runs this
// on Linux — Apple clang does not ship libFuzzer).

#include <cstddef>
#include <cstdint>
#include <span>

#include "lb/mysql/protocol.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
  const std::span<const std::byte> payload{reinterpret_cast<const std::byte*>(data), size};

  // Framing.
  if (const auto header = lb::mysql::parse_header(payload)) {
    volatile auto len = header->length;
    (void)len;
  }

  // The handshake is the first thing a server sends, so it is the most exposed.
  if (auto hs = lb::mysql::parse_handshake(payload)) {
    volatile auto caps = hs->capabilities;
    (void)caps;
    // Exercise the scrambles over whatever scramble bytes came out.
    (void)lb::mysql::native_password_scramble("pw", hs->auth_data);
    (void)lb::mysql::caching_sha2_scramble("pw", hs->auth_data);
    (void)lb::mysql::negotiate_capabilities(*hs, true, true);
    (void)lb::mysql::handshake_response(*hs, "u", "p", "d", false,
                                       lb::mysql::negotiate_capabilities(*hs, false, true));
  }

  // Error packets, and the classifiers that decide which parser to use.
  (void)lb::mysql::is_ok(payload);
  (void)lb::mysql::is_eof(payload);
  if (lb::mysql::is_err(payload)) {
    if (auto e = lb::mysql::parse_err(payload)) {
      volatile auto code = e->code;
      (void)code;
    }
  }

  // The primitive reader, driven by the input itself so the cursor walks the
  // buffer in ways a fixed sequence would not.
  lb::mysql::Reader r(payload);
  while (r.ok() && r.remaining() > 0) {
    switch (r.u8() % 7) {
      case 0: (void)r.u16(); break;
      case 1: (void)r.u24(); break;
      case 2: (void)r.u32(); break;
      case 3: (void)r.u64(); break;
      case 4: (void)r.lenenc_int(); break;
      case 5: (void)r.lenenc_str(); break;
      default: (void)r.cstr(); break;
    }
  }
  return 0;
}
