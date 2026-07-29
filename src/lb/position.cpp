#include "lb/position.hpp"

#include <algorithm>
#include <charconv>
#include <cstring>

namespace lb {
namespace {

void store_be64(std::array<std::byte, 16>& out, std::uint64_t v) {
  for (int i = 7; i >= 0; --i) {
    out[static_cast<std::size_t>(i)] = static_cast<std::byte>(v & 0xFF);
    v >>= 8;
  }
}

std::uint64_t load_be64(const std::array<std::byte, 16>& in) {
  std::uint64_t v = 0;
  for (std::size_t i = 0; i < 8; ++i) {
    v = (v << 8) | std::to_integer<std::uint64_t>(in[i]);
  }
  return v;
}

}  // namespace

Position Position::pg(Lsn lsn) {
  Position p;
  p.kind_ = PositionKind::pg_lsn;
  p.len_ = 8;
  store_be64(p.bytes_, lsn.value);
  return p;
}

Position Position::mysql(std::uint64_t ordinal, std::string gtid_set) {
  Position p;
  p.kind_ = PositionKind::mysql_binlog;
  p.len_ = 8;
  store_be64(p.bytes_, ordinal);
  p.detail_ = std::move(gtid_set);
  return p;
}

std::uint64_t Position::ordinal() const {
  return kind_ == PositionKind::none ? 0 : load_be64(bytes_);
}

std::optional<Position> Position::parse(PositionKind kind, std::string_view text) {
  switch (kind) {
    case PositionKind::none:
      return text.empty() ? std::optional<Position>(Position{}) : std::nullopt;
    case PositionKind::pg_lsn: {
      const auto lsn = Lsn::parse(text);
      if (!lsn) return std::nullopt;
      return Position::pg(*lsn);
    }
    case PositionKind::mysql_binlog: {
      // "<ordinal>|<gtid set>". The ordinal is decimal rather than the file/offset
      // pair so the text sorts the same way the bytes compare.
      const auto bar = text.find('|');
      if (bar == std::string_view::npos) return std::nullopt;
      const auto number = text.substr(0, bar);
      std::uint64_t ordinal = 0;
      const auto res = std::from_chars(number.data(), number.data() + number.size(), ordinal);
      if (res.ec != std::errc{} || res.ptr != number.data() + number.size()) return std::nullopt;
      return Position::mysql(ordinal, std::string(text.substr(bar + 1)));
    }
  }
  return std::nullopt;
}

std::string Position::to_string() const {
  switch (kind_) {
    case PositionKind::none: return "";
    // The Postgres "X/X" form, so the text is identical to what `pg_lsn::text`
    // produces in the destination — the two representations of a watermark can
    // then be compared directly.
    case PositionKind::pg_lsn: return Lsn{load_be64(bytes_)}.to_string();
    case PositionKind::mysql_binlog: return std::to_string(load_be64(bytes_)) + "|" + detail_;
  }
  return "";
}

Lsn Position::as_lsn() const {
  return kind_ == PositionKind::pg_lsn ? Lsn{load_be64(bytes_)} : Lsn{0};
}

std::strong_ordering operator<=>(const Position& a, const Position& b) {
  // `none` sorts before any real position, which is what makes a fresh pipeline
  // compare as "behind everything" without a magic zero.
  if (a.kind_ != b.kind_) {
    if (a.kind_ == PositionKind::none) return std::strong_ordering::less;
    if (b.kind_ == PositionKind::none) return std::strong_ordering::greater;
    // Cross-kind comparison is a programming error: one pipeline has one source.
    // Order by kind so containers stay well-formed rather than crashing here.
    return a.kind_ <=> b.kind_;
  }
  const auto n = std::min(a.len_, b.len_);
  if (const int c = std::memcmp(a.bytes_.data(), b.bytes_.data(), n); c != 0) {
    return c < 0 ? std::strong_ordering::less : std::strong_ordering::greater;
  }
  return a.len_ <=> b.len_;
}

bool operator==(const Position& a, const Position& b) {
  return (a <=> b) == std::strong_ordering::equal;
}

std::optional<std::uint64_t> Position::distance_bytes(const Position& older) const {
  if (kind_ != older.kind_) return std::nullopt;
  switch (kind_) {
    case PositionKind::none: return std::nullopt;
    case PositionKind::pg_lsn: {
      const auto a = load_be64(bytes_), b = load_be64(older.bytes_);
      return a >= b ? std::optional<std::uint64_t>(a - b) : std::nullopt;
    }
    case PositionKind::mysql_binlog:
      // The ordinal packs a file sequence above an offset, so subtracting two of them
      // is only a byte count within one file and is meaningless across a rotation.
      // Lag for this source comes from the sizes of the binlog files in between.
      return std::nullopt;
  }
  return std::nullopt;
}

}  // namespace lb
