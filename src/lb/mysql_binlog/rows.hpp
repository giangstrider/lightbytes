#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/mysql_binlog/event.hpp"

namespace lb::mysql_binlog {

// One row's cells, already text. `nullopt` is NULL — distinct from an empty string,
// which is a value the source really sent.
using Row = std::vector<std::optional<std::string>>;

struct RowChange {
  // For an UPDATE both are present; for INSERT only `after`, for DELETE only `before`.
  std::optional<Row> before;
  std::optional<Row> after;
};

struct RowsEvent {
  std::uint64_t table_id = 0;
  // Which columns each image carries. With binlog_row_image=FULL these are all set,
  // and this source requires that — MINIMAL omits unchanged columns, which would map
  // onto unchanged-TOAST semantics but needs the sink-side dedup to merge cell state
  // (which it now does, so MINIMAL is a future option rather than an impossibility).
  std::vector<bool> present_before;
  std::vector<bool> present_after;
  std::vector<RowChange> rows;
};

// Decodes a row event payload against the table map it refers to.
//
// `type` selects which images are present. The layout is: table id, flags, extra
// data, column count, the present-column bitmap(s), then per row a null bitmap
// covering only the present columns, then the values of the non-null present ones.
std::expected<RowsEvent, Error> decode_rows(std::span<const std::byte> payload, EventType type,
                                            const TableMapEvent& table,
                                            std::uint8_t post_header_length);

}  // namespace lb::mysql_binlog
