#pragma once

#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"

namespace lb::format {

// Minimal Parquet v1 writer.
//
// Flat schema, one row group, PLAIN-encoded, optional zstd. Two modes:
//
//   * **All-string** (the original): every column optional BYTE_ARRAY (UTF8). This is what
//     the CDC journal needs — pgoutput hands us text and the warehouses cast on load — and
//     it avoids a per-type encoder matrix whose bugs would be silent data corruption.
//   * **Typed** (for Iceberg): per-column physical types with logical annotations and
//     Parquet field-ids. Iceberg declares its own schema and maps columns by field-id, and a
//     table whose every column is a string cannot be usefully queried — no predicate
//     pushdown on dates or numbers, and every consumer casts.
//
// The typed path takes the same TEXT input, because that is what the pipeline carries, and
// parses per column type. A value that does not parse is an **error**, never a zero: writing
// 0 for an unparseable number is exactly the silent corruption this writer's narrow scope was
// meant to avoid. That is why `append_row` is fallible in typed mode.
//
// Why Parquet at all rather than the simpler CSV: Snowflake bills serverless
// ingest on UNCOMPRESSED bytes for text formats but on observed size for
// binary ones, and CSV additionally inflates binary values ~1.5-2x into ASCII.
// The format choice is a standing multiple on the customer's bill.
//
// Output is verified against pyarrow in the test suite, so the bytes are known
// to be a valid Parquet file rather than merely plausible — and every typed column is
// checked value-by-value, because a wrong physical encoding produces a plausible number
// rather than a broken file.

// Physical + logical type of one column. The names are the Iceberg primitives this maps
// onto, not Parquet's, because that is the vocabulary the caller has.
enum class ColumnType : std::uint8_t {
  utf8,                // BYTE_ARRAY, String
  boolean,             // BOOLEAN — bit-packed in PLAIN, unlike everything else here
  int32,               // INT32
  int64,               // INT64
  float32,             // FLOAT
  float64,             // DOUBLE
  date,                // INT32, days since 1970-01-01
  time_micros,         // INT64, microseconds since midnight
  timestamp_micros,    // INT64, microseconds since epoch
  decimal,             // BYTE_ARRAY, big-endian two's-complement unscaled value
  binary,              // BYTE_ARRAY, no logical annotation
};

struct ColumnSpec {
  std::string name;
  ColumnType type = ColumnType::utf8;
  // Decimal only. Parquet requires both on the schema element.
  std::int32_t precision = 0;
  std::int32_t scale = 0;
  // Iceberg maps columns by field-id and requires them present. 0 means "do not emit",
  // which is what the all-string journal path wants.
  std::int32_t field_id = 0;
};

class ParquetWriter {
 public:
  enum class Compression { none, zstd };

  // All-string convenience: every column optional BYTE_ARRAY (UTF8), no field-ids. The
  // journal path uses this and is unaffected by the typed work.
  ParquetWriter(std::vector<std::string> column_names, Compression compression);
  // Typed.
  ParquetWriter(std::vector<ColumnSpec> columns, Compression compression);

  // Appends one row. `values[i] == nullptr` writes a NULL for column i.
  // Values are UTF-8 text whatever the column type; the caller owns them only for this call.
  // Fails when a value cannot be parsed as its column's type, naming the column and the
  // value — silently writing a zero there is the corruption this exists to prevent.
  std::expected<void, Error> append_row(const std::vector<const std::string*>& values);

  std::size_t rows() const { return rows_; }
  std::size_t columns() const { return columns_.size(); }

  // Serializes the complete file. Callable once; the writer is spent after.
  std::string finish();

 private:
  struct Column {
    ColumnSpec spec;
    std::string values;                    // PLAIN-encoded, per type
    std::vector<std::uint8_t> def_levels;  // 1 = present, 0 = null
    // BOOLEAN is bit-packed, so its bits accumulate separately and are flushed at finish.
    std::vector<bool> bits;
    std::size_t uncompressed_values = 0;
  };

  std::expected<void, Error> encode_value(Column& col, const std::string& text);

  std::vector<Column> columns_;
  Compression compression_;
  std::size_t rows_ = 0;
};

// RLE/bit-packing-hybrid encoding of definition levels at bit width 1, the
// form Parquet expects for a flat optional column.
std::string encode_rle_levels(const std::vector<std::uint8_t>& levels);

// zstd wrapper (level 1 — the throughput/ratio point the design budgets for).
std::string zstd_compress(std::string_view input);

}  // namespace lb::format
