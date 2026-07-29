#include "lb/mysql_binlog/rows.hpp"

#include "lb/mysql/protocol.hpp"
#include "lb/mysql_binlog/types.hpp"

namespace lb::mysql_binlog {
namespace {

using mysql::Reader;

std::unexpected<Error> malformed(const char* what) {
  return std::unexpected(Error{ErrorClass::decode, std::string("malformed row event: ") + what});
}

// A bitmap of `bits` bits, least significant bit of each byte first.
std::vector<bool> read_bitmap(Reader& r, std::size_t bits) {
  const auto bytes = (bits + 7) / 8;
  const auto raw = r.bytes_span(bytes);
  std::vector<bool> out(bits, false);
  if (raw.size() < bytes) return out;
  for (std::size_t i = 0; i < bits; ++i) {
    out[i] = (std::to_integer<std::uint8_t>(raw[i / 8]) & (1u << (i % 8))) != 0;
  }
  return out;
}

std::size_t count_true(const std::vector<bool>& bits) {
  std::size_t n = 0;
  for (const bool b : bits) {
    if (b) ++n;
  }
  return n;
}

// One image: a null bitmap over the present columns, then the non-null values.
std::expected<Row, Error> read_image(Reader& r, const TableMapEvent& table,
                                     const std::vector<bool>& present) {
  const auto present_count = count_true(present);
  const auto nulls = read_bitmap(r, present_count);
  if (!r.ok()) return malformed("null bitmap");

  Row row(table.column_types.size());
  // The null bitmap is indexed by position among the PRESENT columns, not by column
  // index — mixing those up misreads every column after the first absent one.
  std::size_t present_index = 0;
  const auto rest = r.rest();
  std::size_t offset = 0;
  for (std::size_t c = 0; c < table.column_types.size(); ++c) {
    if (!present[c]) continue;
    const bool is_null = present_index < nulls.size() && nulls[present_index];
    ++present_index;
    if (is_null) {
      row[c] = std::nullopt;
      continue;
    }
    const auto is_unsigned = c < table.unsigned_flag.size() && table.unsigned_flag[c];
    auto value = decode_value(rest, offset, table.column_types[c], table.column_metadata[c],
                              is_unsigned);
    if (!value) {
      // Name the column and where we were. A bare "truncated string body" is
      // indistinguishable between a genuinely short event and a misalignment caused by
      // the preceding column consuming the wrong width — which is the likelier cause
      // and needs the offset to diagnose.
      auto err = value.error();
      const std::string col =
          c < table.column_names.size() && !table.column_names[c].empty()
              ? table.column_names[c]
              : "column " + std::to_string(c);
      err.message += " (table " + table.database + "." + table.table + ", " + col + " " +
                     std::string(type_name(table.column_types[c])) + ", metadata " +
                     std::to_string(table.column_metadata[c]) + ", at offset " +
                     std::to_string(offset) + " of " + std::to_string(rest.size()) + ")";
      return std::unexpected(err);
    }
    row[c] = std::move(*value);
  }
  // Hand the cursor back: `rest()` consumed everything, so rewind to just past what
  // this image actually used.
  r = Reader(rest.subspan(offset));
  return row;
}

}  // namespace

std::expected<RowsEvent, Error> decode_rows(std::span<const std::byte> payload, EventType type,
                                            const TableMapEvent& table,
                                            std::uint8_t post_header_length) {
  Reader r(payload);
  RowsEvent out;
  out.table_id = post_header_length == 6
                     ? r.u32()
                     : (static_cast<std::uint64_t>(r.u32()) |
                        (static_cast<std::uint64_t>(r.u16()) << 32));
  (void)r.u16();  // flags
  // v2 row events carry an extra-data block whose length includes its own two bytes.
  const auto extra_len = r.u16();
  if (extra_len >= 2) r.skip(extra_len - 2);
  const auto column_count = r.lenenc_int();
  if (!r.ok()) return malformed("header");
  if (column_count != table.column_types.size()) {
    // The table map and the row event disagree about the table's shape, which means
    // they are not describing the same table.
    return malformed("column count does not match the table map");
  }

  const bool has_before = type == EventType::update_rows || type == EventType::delete_rows;
  const bool has_after = type == EventType::update_rows || type == EventType::write_rows;

  out.present_before = has_before ? read_bitmap(r, column_count) : std::vector<bool>{};
  if (type == EventType::update_rows) {
    out.present_after = read_bitmap(r, column_count);
  } else if (has_after) {
    out.present_after = read_bitmap(r, column_count);
  }
  if (!r.ok()) return malformed("present-column bitmaps");

  while (r.ok() && r.remaining() > 0) {
    RowChange change;
    if (has_before) {
      auto before = read_image(r, table, out.present_before);
      if (!before) return std::unexpected(before.error());
      change.before = std::move(*before);
    }
    if (has_after) {
      auto after = read_image(r, table, out.present_after);
      if (!after) return std::unexpected(after.error());
      change.after = std::move(*after);
    }
    out.rows.push_back(std::move(change));
    if (!r.ok()) return malformed("row image");
  }
  return out;
}

}  // namespace lb::mysql_binlog
