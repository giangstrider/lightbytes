#pragma once

#include <charconv>
#include <compare>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>
#include <string_view>

namespace lb {

// Postgres log sequence number. Wire/UI form is "XXXXXXXX/XXXXXXXX" (two hex
// halves); internally a plain uint64 byte position in the WAL. LSNs are the
// system's clock: watermarks, offset tokens, dedup keys, and file names all
// derive from them.
struct Lsn {
  std::uint64_t value = 0;

  static std::optional<Lsn> parse(std::string_view text) {
    const auto slash = text.find('/');
    if (slash == std::string_view::npos || slash == 0 || slash + 1 >= text.size()) {
      return std::nullopt;
    }
    const auto hex_u32 = [](std::string_view s) -> std::optional<std::uint32_t> {
      if (s.empty() || s.size() > 8) return std::nullopt;
      std::uint32_t out = 0;
      const auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), out, 16);
      if (ec != std::errc{} || ptr != s.data() + s.size()) return std::nullopt;
      return out;
    };
    const auto hi = hex_u32(text.substr(0, slash));
    const auto lo = hex_u32(text.substr(slash + 1));
    if (!hi || !lo) return std::nullopt;
    return Lsn{(static_cast<std::uint64_t>(*hi) << 32) | *lo};
  }

  std::string to_string() const {
    char buf[24];
    std::snprintf(buf, sizeof(buf), "%X/%X", static_cast<unsigned>(value >> 32),
                  static_cast<unsigned>(value & 0xFFFFFFFFu));
    return buf;
  }

  friend auto operator<=>(const Lsn&, const Lsn&) = default;
};

}  // namespace lb
