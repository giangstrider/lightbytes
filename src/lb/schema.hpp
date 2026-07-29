#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace lb {

// What a source's schema signal decays to, independent of which source produced
// it. A pgoutput Relation message is one way to obtain this; a MySQL TABLE_MAP
// event or a SQL Server capture instance are others.

// A column's type, reduced to what every source can state and every sink can
// render. Deliberately small: this exists so a sink can emit DDL for a source it
// knows nothing about, not to model any one system's type system faithfully.
//
// Same-family pairs do not go through it at all — the Postgres sink asks the
// destination to `format_type` the source's own OID, which is exact and needs no
// mapping — so widening this enum never risks the Pg→Pg path.
enum class LogicalKind : std::uint8_t {
  boolean,
  int16,
  int32,
  int64,
  float32,
  float64,
  decimal,  // precision/scale carried below; 0/0 means unconstrained
  string,   // precision = max characters, 0 = unbounded
  binary,
  date,
  time,
  timestamp,    // without time zone
  timestamptz,  // instant
  interval,
  uuid,
  json,
  // No portable mapping: extension and user-defined types, and anything a
  // source's decoder does not classify. A sink renders these as its widest text
  // type rather than guessing, which is lossless as long as the value arrives as
  // text — and every value does today.
  source_native,
};

struct LogicalType {
  LogicalKind kind = LogicalKind::source_native;
  std::int32_t precision = 0;
  std::int32_t scale = 0;
};

struct ColumnDescriptor {
  std::string name;
  LogicalType logical;
  // The source's own type identifier — a Postgres type OID, and for other
  // sources whatever they use. Sinks in the same family as the source may read
  // it directly (the Postgres sink asks the destination to `format_type` it,
  // which is exact and needs no mapping); cross-family sinks must not.
  std::uint32_t source_type_id = 0;
  std::int32_t source_type_mod = -1;  // Postgres typmod
  bool is_key = false;               // part of the replica identity
};

// Which capture mechanism produced a descriptor. Append-only: it is compared
// against, and a sink may key its fast paths on it.
enum class SourceKind : std::uint8_t {
  postgres = 0,
  mysql = 1,
  // sqlserver, oracle as they land.
};

struct RelationDescriptor {
  SourceKind source = SourceKind::postgres;
  // Source-scoped stable relation id: a Postgres relation OID today.
  std::uint32_t rel_id = 0;
  std::string ns;  // "" means pg_catalog
  std::string name;
  char replident = 'd';  // d/f/i/n
  std::vector<ColumnDescriptor> columns;
};

}  // namespace lb
