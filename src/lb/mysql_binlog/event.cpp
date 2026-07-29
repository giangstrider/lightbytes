#include "lb/mysql_binlog/event.hpp"

#include <array>
#include <cstring>

#include "lb/mysql/protocol.hpp"

namespace lb::mysql_binlog {
namespace {

using mysql::Reader;

std::unexpected<Error> malformed(const char* what) {
  return std::unexpected(
      Error{ErrorClass::decode, std::string("malformed binlog event: ") + what});
}

// MySQL type codes, only those whose metadata layout differs.
enum MysqlType : std::uint8_t {
  kDecimal = 0,
  kTiny = 1,
  kShort = 2,
  kLong = 3,
  kFloat = 4,
  kDouble = 5,
  kNull = 6,
  kTimestamp = 7,
  kLongLong = 8,
  kInt24 = 9,
  kDate = 10,
  kTime = 11,
  kDatetime = 12,
  kYear = 13,
  kVarchar = 15,
  kBit = 16,
  kTimestamp2 = 17,
  kDatetime2 = 18,
  kTime2 = 19,
  kJson = 245,
  kNewDecimal = 246,
  kEnum = 247,
  kSet = 248,
  kTinyBlob = 249,
  kMediumBlob = 250,
  kLongBlob = 251,
  kBlob = 252,
  kVarString = 253,
  kString = 254,
  kGeometry = 255,
};

// How many metadata bytes each type contributes, per MySQL's own table_map
// definition. Getting one wrong desynchronises every following column.
int metadata_size(std::uint8_t type) {
  switch (type) {
    case kFloat:
    case kDouble:
    case kBlob:
    case kTinyBlob:
    case kMediumBlob:
    case kLongBlob:
    case kGeometry:
    case kJson:
    case kTime2:
    case kDatetime2:
    case kTimestamp2:
      return 1;
    case kVarchar:
    case kVarString:
    case kBit:
    case kNewDecimal:
    case kDecimal:
    case kEnum:
    case kSet:
    case kString:
      return 2;
    default:
      return 0;
  }
}

// Optional-metadata field types from binlog_row_metadata=FULL.
enum OptionalMetadataType : std::uint8_t {
  kSignedness = 1,
  kDefaultCharset = 2,
  kColumnCharset = 3,
  kColumnName = 4,
  kSetStrValue = 5,
  kEnumStrValue = 6,
  kGeometryType = 7,
  kSimplePrimaryKey = 8,
  kPrimaryKeyWithPrefix = 9,
  kEnumAndSetDefaultCharset = 10,
  kEnumAndSetColumnCharset = 11,
  kColumnVisibility = 12,
};

}  // namespace

std::string_view to_string(EventType type) {
  switch (type) {
    case EventType::query: return "QUERY";
    case EventType::stop: return "STOP";
    case EventType::rotate: return "ROTATE";
    case EventType::format_description: return "FORMAT_DESCRIPTION";
    case EventType::xid: return "XID";
    case EventType::table_map: return "TABLE_MAP";
    case EventType::write_rows: return "WRITE_ROWS";
    case EventType::update_rows: return "UPDATE_ROWS";
    case EventType::delete_rows: return "DELETE_ROWS";
    case EventType::gtid: return "GTID";
    case EventType::anonymous_gtid: return "ANONYMOUS_GTID";
    case EventType::previous_gtids: return "PREVIOUS_GTIDS";
    case EventType::heartbeat: return "HEARTBEAT";
    case EventType::incident: return "INCIDENT";
    case EventType::rows_query: return "ROWS_QUERY";
    case EventType::transaction_payload: return "TRANSACTION_PAYLOAD";
    case EventType::write_rows_v1: return "WRITE_ROWS_V1";
    case EventType::update_rows_v1: return "UPDATE_ROWS_V1";
    case EventType::delete_rows_v1: return "DELETE_ROWS_V1";
    case EventType::unknown: break;
  }
  return "OTHER";
}

std::uint8_t StreamContext::post_header_length(EventType type) const {
  const auto index = static_cast<std::size_t>(type);
  if (index == 0 || index > post_header_lengths.size()) return 0;
  return post_header_lengths[index - 1];
}

std::uint32_t crc32(std::span<const std::byte> data) {
  // Table-free reflected CRC-32 (zlib polynomial), which is what MySQL writes when
  // binlog_checksum=CRC32.
  std::uint32_t crc = 0xFFFFFFFFu;
  for (const auto b : data) {
    crc ^= std::to_integer<std::uint32_t>(b);
    for (int i = 0; i < 8; ++i) {
      crc = (crc >> 1) ^ (0xEDB88320u & (~(crc & 1u) + 1u));
    }
  }
  return ~crc;
}

std::string format_uuid(std::span<const std::byte> raw) {
  static const char* kHex = "0123456789abcdef";
  std::string out;
  out.reserve(36);
  for (std::size_t i = 0; i < 16 && i < raw.size(); ++i) {
    if (i == 4 || i == 6 || i == 8 || i == 10) out.push_back('-');
    const auto v = std::to_integer<std::uint8_t>(raw[i]);
    out.push_back(kHex[v >> 4]);
    out.push_back(kHex[v & 0x0F]);
  }
  return out;
}

std::expected<EventHeader, Error> parse_header(std::span<const std::byte> bytes) {
  if (bytes.size() < kHeaderSize) return malformed("short common header");
  Reader r(bytes);
  EventHeader h;
  h.timestamp = r.u32();
  h.type = static_cast<EventType>(r.u8());
  h.server_id = r.u32();
  h.event_length = r.u32();
  h.next_position = r.u32();
  h.flags = r.u16();
  if (!r.ok()) return malformed("common header");
  if (h.event_length < kHeaderSize) return malformed("event length below the header size");
  return h;
}

std::expected<std::span<const std::byte>, Error> strip_checksum(
    std::span<const std::byte> event, Checksum algorithm) {
  if (algorithm == Checksum::none) return event;
  if (event.size() < kHeaderSize + 4) return malformed("event too short to hold a checksum");
  const auto body = event.first(event.size() - 4);
  const auto trailer = event.last(4);
  std::uint32_t stored = 0;
  for (int i = 0; i < 4; ++i) {
    stored |= std::to_integer<std::uint32_t>(trailer[static_cast<std::size_t>(i)]) << (8 * i);
  }
  const auto computed = crc32(body);
  if (stored != computed) {
    // A corrupted event must never be decoded as if it were intact: whatever comes
    // out would be plausible and wrong.
    return std::unexpected(Error{ErrorClass::decode,
                                 "binlog event checksum mismatch (stored " +
                                     std::to_string(stored) + ", computed " +
                                     std::to_string(computed) + ")"});
  }
  return body;
}

namespace {

std::expected<FormatDescriptionEvent, Error> parse_format_description(
    std::span<const std::byte> body) {
  // This event announces the format, so its own layout is fixed: 2 + 50 + 4 + 1,
  // then one post-header length per event type, then optionally a checksum
  // algorithm byte.
  Reader r(body);
  FormatDescriptionEvent f;
  f.binlog_version = r.u16();
  const auto version = r.fixed_str(50);
  f.create_timestamp = r.u32();
  f.header_length = r.u8();
  if (!r.ok()) return malformed("FORMAT_DESCRIPTION header");
  // The version string is NUL-padded to 50 bytes.
  f.server_version = std::string(version.substr(0, version.find('\0')));

  auto rest = r.rest();
  // With CRC32 the event carries: post-header lengths, one algorithm byte, then the
  // 4-byte checksum. The algorithm byte is inside the event body, so it has to be
  // peeled off before the lengths array is read — otherwise the last entry is
  // garbage and every later post-header length is off by one.
  if (rest.size() >= 5) {
    const auto algo = std::to_integer<std::uint8_t>(rest[rest.size() - 5]);
    if (algo <= 1) {
      f.checksum = static_cast<Checksum>(algo);
      rest = rest.first(rest.size() - 5);
    }
  }
  f.post_header_lengths.reserve(rest.size());
  for (const auto b : rest) f.post_header_lengths.push_back(std::to_integer<std::uint8_t>(b));
  if (f.binlog_version != 4) {
    return std::unexpected(Error{ErrorClass::decode,
                                 "binlog format version " + std::to_string(f.binlog_version) +
                                     " is not supported (4 required)"});
  }
  return f;
}

std::expected<RotateEvent, Error> parse_rotate(std::span<const std::byte> body) {
  Reader r(body);
  RotateEvent e;
  e.position = r.u64();
  if (!r.ok()) return malformed("ROTATE header");
  const auto rest = r.rest();
  e.next_file = std::string(reinterpret_cast<const char*>(rest.data()), rest.size());
  return e;
}

std::expected<GtidEvent, Error> parse_gtid(std::span<const std::byte> body) {
  Reader r(body);
  GtidEvent e;
  e.may_have_sbr = r.u8() != 0;
  const auto sid = r.bytes_span(16);
  e.number = r.u64();
  if (!r.ok()) return malformed("GTID event");
  e.uuid = format_uuid(sid);
  return e;
}

std::expected<XidEvent, Error> parse_xid(std::span<const std::byte> body) {
  Reader r(body);
  XidEvent e;
  e.xid = r.u64();
  if (!r.ok()) return malformed("XID event");
  return e;
}

std::expected<QueryEvent, Error> parse_query(std::span<const std::byte> body) {
  Reader r(body);
  QueryEvent e;
  e.thread_id = r.u32();
  (void)r.u32();  // execution time
  const auto db_len = r.u8();
  (void)r.u16();  // error code
  const auto status_len = r.u16();
  if (!r.ok()) return malformed("QUERY header");
  r.skip(status_len);
  e.database = std::string(r.fixed_str(db_len));
  r.skip(1);  // the NUL after the database name
  if (!r.ok()) return malformed("QUERY body");
  const auto rest = r.rest();
  e.sql = std::string_view(reinterpret_cast<const char*>(rest.data()), rest.size());
  return e;
}

std::expected<TableMapEvent, Error> parse_table_map(std::span<const std::byte> body,
                                                    std::uint8_t post_header_len) {
  Reader r(body);
  TableMapEvent e;
  // A post-header length of exactly 6 means a pre-5.1.4 server with a 4-byte table
  // id; every modern server says 8 and uses 6 bytes. Reading this the wrong way
  // round consumes two bytes too few and desynchronises the entire event, which is
  // what it did until a live server disagreed.
  e.table_id = post_header_len == 6
                   ? r.u32()
                   : (static_cast<std::uint64_t>(r.u32()) |
                      (static_cast<std::uint64_t>(r.u16()) << 32));
  (void)r.u16();  // flags
  const auto db_len = r.u8();
  e.database = std::string(r.fixed_str(db_len));
  r.skip(1);
  const auto table_len = r.u8();
  e.table = std::string(r.fixed_str(table_len));
  r.skip(1);
  const auto column_count = r.lenenc_int();
  if (!r.ok()) return malformed("TABLE_MAP header");

  e.column_types.reserve(column_count);
  for (std::uint64_t i = 0; i < column_count; ++i) {
    e.column_types.push_back(r.u8());
  }
  const auto metadata_len = r.lenenc_int();
  const auto metadata = r.bytes_span(metadata_len);
  if (!r.ok()) return malformed("TABLE_MAP metadata");

  // Split the metadata blob per column: each type contributes a fixed number of
  // bytes, and a wrong size here desynchronises every column after it.
  {
    Reader m(metadata);
    e.column_metadata.reserve(column_count);
    for (const auto type : e.column_types) {
      switch (metadata_size(type)) {
        case 0: e.column_metadata.push_back(0); break;
        case 1: e.column_metadata.push_back(m.u8()); break;
        default: {
          // Two bytes, but which order depends on the type: VARCHAR stores a
          // little-endian length, while STRING and NEWDECIMAL store two separate
          // bytes (real type/length, precision/scale).
          const auto a = m.u8();
          const auto b = m.u8();
          if (type == kVarchar || type == kVarString) {
            e.column_metadata.push_back(static_cast<std::uint16_t>(a | (b << 8)));
          } else {
            e.column_metadata.push_back(static_cast<std::uint16_t>((a << 8) | b));
          }
          break;
        }
      }
    }
    if (!m.ok()) return malformed("TABLE_MAP per-column metadata");
  }

  // NULL bitmap, one bit per column.
  const auto null_bytes = (column_count + 7) / 8;
  const auto null_bitmap = r.bytes_span(null_bytes);
  if (!r.ok()) return malformed("TABLE_MAP null bitmap");
  e.nullable.reserve(column_count);
  for (std::uint64_t i = 0; i < column_count; ++i) {
    const auto byte = std::to_integer<std::uint8_t>(null_bitmap[i / 8]);
    e.nullable.push_back((byte & (1u << (i % 8))) != 0);
  }

  // Optional metadata (binlog_row_metadata=FULL): a sequence of type/length/value
  // fields. Only column names are read; the rest are skipped by length, which is
  // what makes an unknown field harmless.
  while (r.ok() && r.remaining() > 0) {
    const auto field_type = r.u8();
    const auto field_len = r.lenenc_int();
    if (!r.ok()) break;
    const auto value = r.bytes_span(field_len);
    if (!r.ok()) break;
    if (field_type == kSignedness) {
      // One bit per NUMERIC column, most significant bit first, covering only the
      // numeric columns in order — not every column. Mapping it onto the full column
      // list is the fiddly part, and getting it wrong misreads every unsigned value.
      e.unsigned_flag.assign(column_count, false);
      std::size_t numeric_index = 0;
      for (std::size_t c = 0; c < e.column_types.size(); ++c) {
        const auto type = e.column_types[c];
        const bool numeric = type == kTiny || type == kShort || type == kInt24 ||
                             type == kLong || type == kLongLong || type == kNewDecimal ||
                             type == kFloat || type == kDouble || type == kDecimal;
        if (!numeric) continue;
        const auto byte_index = numeric_index / 8;
        if (byte_index < value.size()) {
          const auto byte = std::to_integer<std::uint8_t>(value[byte_index]);
          e.unsigned_flag[c] = (byte & (0x80u >> (numeric_index % 8))) != 0;
        }
        ++numeric_index;
      }
    }
    if (field_type == kSimplePrimaryKey) {
      // A list of column indices. The prefix variant carries a length per column too,
      // which is why they are separate field types.
      Reader k(value);
      while (k.ok() && k.remaining() > 0) {
        const auto index = k.lenenc_int();
        if (!k.ok()) break;
        e.primary_key.push_back(static_cast<std::uint32_t>(index));
      }
    }
    if (field_type == kPrimaryKeyWithPrefix) {
      Reader k(value);
      while (k.ok() && k.remaining() > 0) {
        const auto index = k.lenenc_int();
        (void)k.lenenc_int();  // prefix length, not needed to identify the column
        if (!k.ok()) break;
        e.primary_key.push_back(static_cast<std::uint32_t>(index));
      }
    }
    if (field_type == kColumnName) {
      Reader n(value);
      while (n.ok() && n.remaining() > 0) {
        const auto len = n.lenenc_int();
        if (!n.ok()) break;
        e.column_names.emplace_back(n.fixed_str(len));
      }
      if (e.column_names.size() != column_count) {
        // Better to have no names than a misaligned list: the caller requires
        // binlog_row_metadata=FULL and can say so clearly.
        e.column_names.clear();
      }
    }
  }
  return e;
}

std::expected<HeartbeatEvent, Error> parse_heartbeat(std::span<const std::byte> body,
                                                     const EventHeader& header) {
  HeartbeatEvent e;
  e.position = header.next_position;
  e.log_file = std::string(reinterpret_cast<const char*>(body.data()), body.size());
  return e;
}

}  // namespace

std::expected<Event, Error> parse_event(std::span<const std::byte> bytes,
                                        const StreamContext& ctx) {
  auto header = parse_header(bytes);
  if (!header) return std::unexpected(header.error());

  // A FORMAT_DESCRIPTION event always carries a checksum when the server writes
  // them, but the algorithm is only known after parsing it — so it is parsed from
  // the whole event and validates itself.
  const bool is_fde = header->type == EventType::format_description;
  auto stripped = strip_checksum(bytes, is_fde ? Checksum::none : ctx.checksum);
  if (!stripped) return std::unexpected(stripped.error());
  const auto body = stripped->subspan(kHeaderSize);

  Event out;
  out.header = *header;

  switch (header->type) {
    case EventType::format_description: {
      auto f = parse_format_description(body);
      if (!f) return std::unexpected(f.error());
      out.format_description = std::move(*f);
      break;
    }
    case EventType::rotate: {
      auto e = parse_rotate(body);
      if (!e) return std::unexpected(e.error());
      out.rotate = std::move(*e);
      break;
    }
    case EventType::gtid: {
      auto e = parse_gtid(body);
      if (!e) return std::unexpected(e.error());
      out.gtid = std::move(*e);
      break;
    }
    case EventType::xid: {
      auto e = parse_xid(body);
      if (!e) return std::unexpected(e.error());
      out.xid = std::move(*e);
      break;
    }
    case EventType::query: {
      auto e = parse_query(body);
      if (!e) return std::unexpected(e.error());
      out.query = std::move(*e);
      break;
    }
    case EventType::table_map: {
      auto e = parse_table_map(body, ctx.post_header_length(EventType::table_map));
      if (!e) return std::unexpected(e.error());
      out.table_map = std::move(*e);
      break;
    }
    case EventType::heartbeat: {
      auto e = parse_heartbeat(body, *header);
      if (!e) return std::unexpected(e.error());
      out.heartbeat = std::move(*e);
      break;
    }
    case EventType::write_rows:
    case EventType::update_rows:
    case EventType::delete_rows:
      // Decoding needs the table map, which the caller holds.
      out.rows_payload = body;
      break;
    case EventType::write_rows_v1:
    case EventType::update_rows_v1:
    case EventType::delete_rows_v1:
      return std::unexpected(Error{
          ErrorClass::decode,
          "this server writes pre-5.6 row events, which this source does not decode; "
          "MySQL 8.0 or newer is required"});
    case EventType::incident:
      // The server is telling us it lost events. Continuing would silently skip
      // data.
      return std::unexpected(Error{ErrorClass::decode,
                                   "the server reported an INCIDENT event: the binlog is "
                                   "missing events, so this position cannot be trusted"});
    case EventType::transaction_payload:
      return std::unexpected(Error{
          ErrorClass::config,
          "this server uses binlog transaction compression, which this source does not "
          "decode yet; set binlog_transaction_compression = OFF"});
    default:
      break;  // skipped by design
  }
  return out;
}

}  // namespace lb::mysql_binlog
