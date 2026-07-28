#pragma once

#include <array>
#include <compare>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "lb/lsn.hpp"

namespace lb {

// Which source's position space a Position lives in.
//
// APPEND-ONLY, and the numeric values are persisted in destination metadata
// alongside the position text — the same contract as ErrorClass' exit codes.
enum class PositionKind : std::uint8_t {
  none = 0,    // nothing applied yet; sorts before every real position
  pg_lsn = 1,  // 8 bytes: a Postgres WAL LSN
  // MySQL: an 8-byte ordering ordinal (file sequence << 40 | offset) plus the GTID
  // set as text. The ordinal is what compares; the GTID set is what resumes, and it
  // cannot be an ordinal because a set is not a scalar — after a failover it names
  // several sources with gaps.
  mysql_binlog = 2,
  // Reserved, so the numbering is settled before the code exists:
  //   mssql_lsn    = 3  (10 bytes, already big-endian on the wire)
  //   oracle_scn   = 4  (8 bytes)
};

// An opaque, totally ordered source position.
//
// This is the BOUNDARY type: watermarks, resume tokens, persisted progress. It
// is deliberately not what a batch stores per row — `Lsn` stays that, so the hot
// path is untouched and only group-commit-granularity code pays for this.
//
// Bytes are stored big-endian so ordering is a memcmp and the text form sorts the
// same way, which is what lets an object-store sink name files after positions
// and get chronological listing for free. Sixteen inline bytes cover every source
// planned (SQL Server's 10-byte LSN is the widest), so there is no allocation.
//
// Ordering is defined WITHIN one kind. Two different sources' positions are not
// comparable and never need to be: one pipeline has one source.
class Position {
 public:
  Position() = default;  // kind none

  static Position pg(Lsn lsn);

  // `ordinal` orders positions within one server: file sequence << 40 | offset, which
  // is monotone because a transaction never straddles two binlog files. `gtid_set` is
  // what a resume actually uses.
  static Position mysql(std::uint64_t ordinal, std::string gtid_set);

  // Parses the text form for `kind`. Returns nullopt if the text does not match
  // that kind's codec, so a corrupt progress record is a loud failure rather
  // than a silent position of zero — which would replay all history.
  static std::optional<Position> parse(PositionKind kind, std::string_view text);

  PositionKind kind() const { return kind_; }

  // True when nothing has been applied yet. This is a distinct state rather than
  // a zero value: a source whose first real position is genuinely zero would
  // otherwise be indistinguishable from "no progress".
  bool unset() const { return kind_ == PositionKind::none; }

  std::string to_string() const;

  // The Postgres LSN. Only valid when kind() == pg_lsn; returns Lsn{0}
  // otherwise, which callers on the Postgres path never see.
  Lsn as_lsn() const;

  // The ordering ordinal, whatever the kind. This is what a batch stores per row and
  // what the replay guard compares.
  std::uint64_t ordinal() const;

  // Kind-specific detail that does not fit the inline bytes — a GTID set. Empty for
  // kinds that need none, so the Postgres path never allocates.
  const std::string& detail() const { return detail_; }

  friend std::strong_ordering operator<=>(const Position& a, const Position& b);
  friend bool operator==(const Position& a, const Position& b);

  // Distance in bytes from an older position, where the kind has byte
  // semantics (WAL and log positions do; a GTID set does not). nullopt means
  // "this source cannot express lag as bytes" — the caller then reports lag
  // some other way rather than inventing a number.
  std::optional<std::uint64_t> distance_bytes(const Position& older) const;

 private:
  PositionKind kind_ = PositionKind::none;
  std::uint8_t len_ = 0;
  std::array<std::byte, 16> bytes_{};
  // Only populated by kinds whose text form is unbounded. Ordering never consults it:
  // two positions from one source are ordered by their ordinal, and the detail is
  // carried so a resume can reconstruct what the ordinal cannot express.
  std::string detail_;
};

}  // namespace lb
