#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "lb/error.hpp"
#include "lb/lsn.hpp"

namespace lb::pgoutput {

// Zero-copy pgoutput v1 message parser (non-streamed transactions; protocol
// v2+ streamed variants land in v0.2). Variable-length payloads — cell values,
// message content — are spans/views INTO THE FRAME BUFFER: they are valid only
// while the receive buffer that produced the frame is pinned. Relation/Type
// metadata is materialized (it outlives frames in the relation cache).

// One column value inside a TupleData. Four states — the third state
// (unchanged TOAST) is first-class per DESIGN §5.2: it must never be
// conflated with NULL or an empty value.
enum class CellKind : std::uint8_t {
  null,             // 'n'
  unchanged_toast,  // 'u' — value not sent; sink must preserve existing value
  text,             // 't' — text-format bytes
  binary,           // 'b' — PG binary send() format bytes
};

struct Cell {
  CellKind kind = CellKind::null;
  std::span<const std::byte> data;  // empty for null/unchanged_toast
};

struct TupleData {
  std::vector<Cell> cells;
};

// Which old-row image an Update/Delete carries, per REPLICA IDENTITY.
enum class OldImage : std::uint8_t {
  none,  // no old tuple (Update without K/O)
  key,   // 'K' — replica identity columns only
  full,  // 'O' — entire old row (REPLICA IDENTITY FULL)
};

struct BeginMsg {
  Lsn final_lsn;
  std::int64_t commit_ts_us;  // µs since 2000-01-01 UTC
  std::uint32_t xid;
};

struct CommitMsg {
  std::uint8_t flags;
  Lsn commit_lsn;
  Lsn end_lsn;
  std::int64_t commit_ts_us;
};

struct OriginMsg {
  Lsn commit_lsn;
  std::string_view name;
};

struct RelationColumn {
  std::string name;
  std::uint32_t type_oid = 0;
  std::int32_t typmod = -1;
  bool is_key = false;
};

struct RelationMsg {
  std::uint32_t rel_oid = 0;
  std::string ns;    // "" means pg_catalog
  std::string name;
  char replident = 'd';  // d/f/i/n
  std::vector<RelationColumn> columns;
};

struct TypeMsg {
  std::uint32_t type_oid = 0;
  std::string_view ns;
  std::string_view name;
};

struct InsertMsg {
  std::uint32_t rel_oid = 0;
  TupleData new_tuple;
};

struct UpdateMsg {
  std::uint32_t rel_oid = 0;
  OldImage old_image = OldImage::none;
  std::optional<TupleData> old_tuple;
  TupleData new_tuple;
};

struct DeleteMsg {
  std::uint32_t rel_oid = 0;
  OldImage old_image = OldImage::key;
  TupleData old_tuple;
};

struct TruncateMsg {
  std::uint8_t options = 0;  // 1 = CASCADE, 2 = RESTART IDENTITY
  std::vector<std::uint32_t> rel_oids;
};

struct LogicalMsg {  // pg_logical_emit_message, tag 'M'
  std::uint8_t flags = 0;  // 1 = transactional
  Lsn lsn;
  std::string_view prefix;
  std::span<const std::byte> content;
};

using Msg = std::variant<BeginMsg, CommitMsg, OriginMsg, RelationMsg, TypeMsg, InsertMsg,
                         UpdateMsg, DeleteMsg, TruncateMsg, LogicalMsg>;

// Parse one pgoutput message (the payload of an XLogData frame). The frame
// must stay alive as long as any span-carrying result is used.
std::expected<Msg, Error> parse(std::span<const std::byte> frame);

}  // namespace lb::pgoutput
