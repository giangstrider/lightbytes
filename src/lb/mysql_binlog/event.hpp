#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"

namespace lb::mysql_binlog {

// Binlog event decoding, format version 4 (MySQL 5.0 onwards).
//
// Zero-copy in the same sense as the pgoutput parser: variable-length payloads are
// spans into the caller's buffer and are valid only while it is pinned. Metadata
// that outlives a single event — a table map — is materialised.

// Event type codes. Only the ones this source acts on are named; the rest are
// skipped by code, which is why the enum is not exhaustive.
enum class EventType : std::uint8_t {
  unknown = 0,
  query = 2,
  stop = 3,
  rotate = 4,
  format_description = 15,
  xid = 16,
  table_map = 19,
  write_rows = 30,   // v2, MySQL 5.6+
  update_rows = 31,
  delete_rows = 32,
  gtid = 33,
  anonymous_gtid = 34,
  previous_gtids = 35,
  heartbeat = 27,
  incident = 26,
  rows_query = 29,
  transaction_payload = 40,  // compressed transaction, 8.0.20+
  // Pre-5.6 row events. Rejected rather than parsed: the layouts differ and the
  // version floor is 8.0.
  write_rows_v1 = 23,
  update_rows_v1 = 24,
  delete_rows_v1 = 25,
};

// The 19-byte common header every v4 event starts with.
inline constexpr std::size_t kHeaderSize = 19;

struct EventHeader {
  std::uint32_t timestamp = 0;
  EventType type = EventType::unknown;
  std::uint32_t server_id = 0;
  // Total event length INCLUDING this header and any checksum.
  std::uint32_t event_length = 0;
  // Offset of the next event in the current binlog file. Zero in an artificial
  // event, which is how a synthetic ROTATE at stream start is recognised.
  std::uint32_t next_position = 0;
  std::uint16_t flags = 0;
};

// How each event's trailing checksum is handled. The algorithm is announced once,
// in the FORMAT_DESCRIPTION event, and applies to every event after it.
enum class Checksum : std::uint8_t { none = 0, crc32 = 1 };

// Everything a parse needs to know that is not in the event itself.
struct StreamContext {
  Checksum checksum = Checksum::none;
  // Post-header lengths from FORMAT_DESCRIPTION, indexed by event type. MySQL's own
  // parser trusts these rather than hard-coded sizes, because they are how the
  // format announces its own layout.
  std::vector<std::uint8_t> post_header_lengths;

  std::uint8_t post_header_length(EventType type) const;
};

struct FormatDescriptionEvent {
  std::uint16_t binlog_version = 0;
  std::string server_version;
  std::uint32_t create_timestamp = 0;
  std::uint8_t header_length = 0;
  std::vector<std::uint8_t> post_header_lengths;
  Checksum checksum = Checksum::none;
};

struct RotateEvent {
  std::uint64_t position = 0;
  std::string next_file;
};

struct GtidEvent {
  std::string uuid;          // lowercase, hyphenated
  std::uint64_t number = 0;  // the transaction's sequence number for that uuid
  bool may_have_sbr = false;
};

struct XidEvent {
  std::uint64_t xid = 0;
};

struct QueryEvent {
  std::uint32_t thread_id = 0;
  std::string database;
  std::string_view sql;  // spans the caller's buffer
};

struct TableMapEvent {
  std::uint64_t table_id = 0;
  std::string database;
  std::string table;
  // MySQL type codes, one per column.
  std::vector<std::uint8_t> column_types;
  // Per-type metadata, already split per column: length for VARCHAR, precision and
  // scale for NEWDECIMAL, fractional-second precision for temporal types.
  std::vector<std::uint16_t> column_metadata;
  std::vector<bool> nullable;
  // From the optional metadata. Only integer columns appear in MySQL's signedness
  // bitmap, and an unsigned column decodes to a different value from the same bytes
  // — so a missing entry here silently turns 4294967295 into -1.
  std::vector<bool> unsigned_flag;
  // Present only with binlog_row_metadata=FULL, which is why that setting is
  // required: without it a row event carries no column names and the only
  // alternative is querying information_schema, which races the position being
  // decoded.
  std::vector<std::string> column_names;
  // Column indices forming the primary key, from the optional metadata. Empty means
  // the table has none, which this source refuses rather than guessing a key.
  std::vector<std::uint32_t> primary_key;
  bool has_column_names() const { return !column_names.empty(); }
};

struct HeartbeatEvent {
  std::string log_file;
  std::uint64_t position = 0;
};

// One decoded event. `header` is always valid; the body is present only for the
// types this source acts on.
struct Event {
  EventHeader header;
  std::optional<FormatDescriptionEvent> format_description;
  std::optional<RotateEvent> rotate;
  std::optional<GtidEvent> gtid;
  std::optional<XidEvent> xid;
  std::optional<QueryEvent> query;
  std::optional<TableMapEvent> table_map;
  std::optional<HeartbeatEvent> heartbeat;
  // Row events, kept as the raw payload after the common header: decoding them needs
  // the table map, so the caller resolves that and then decodes.
  std::span<const std::byte> rows_payload;
};

// Parses the common header. Does not consume the body.
std::expected<EventHeader, Error> parse_header(std::span<const std::byte> bytes);

// Parses a whole event. `ctx` supplies the checksum algorithm and post-header
// lengths from the FORMAT_DESCRIPTION event; for that event itself, pass a default
// context — it announces its own layout.
std::expected<Event, Error> parse_event(std::span<const std::byte> bytes,
                                        const StreamContext& ctx);

// Verifies and strips the trailing checksum, returning the body without it. A
// mismatch is an error: a corrupted event must never be decoded as if it were fine.
std::expected<std::span<const std::byte>, Error> strip_checksum(
    std::span<const std::byte> event, Checksum algorithm);

// CRC32 as MySQL computes it (the zlib polynomial, reflected).
std::uint32_t crc32(std::span<const std::byte> data);

// Formats 16 raw bytes as a hyphenated lowercase UUID.
std::string format_uuid(std::span<const std::byte> raw);

std::string_view to_string(EventType type);

}  // namespace lb::mysql_binlog
