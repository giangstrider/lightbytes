#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace lb::format {

// Minimal Parquet v1 writer.
//
// Scope is deliberately narrow: a flat schema of optional BYTE_ARRAY (UTF8)
// columns, PLAIN-encoded, one row group, optional zstd compression. That is
// exactly what the Snowflake CDC journal needs — pgoutput hands us text, and
// Snowflake casts on load — and it avoids a per-type encoder matrix whose bugs
// would be silent data corruption.
//
// Why Parquet at all rather than the simpler CSV: Snowflake bills serverless
// ingest on UNCOMPRESSED bytes for text formats but on observed size for
// binary ones, and CSV additionally inflates binary values ~1.5-2x into ASCII.
// The format choice is a standing multiple on the customer's bill.
//
// Output is verified against pyarrow in the test suite, so the bytes are known
// to be a valid Parquet file rather than merely plausible.
class ParquetWriter {
 public:
  enum class Compression { none, zstd };

  ParquetWriter(std::vector<std::string> column_names, Compression compression);

  // Appends one row. `values[i] == nullptr` writes a NULL for column i.
  // Values must be UTF-8 text; the caller owns them only for this call.
  void append_row(const std::vector<const std::string*>& values);

  std::size_t rows() const { return rows_; }
  std::size_t columns() const { return columns_.size(); }

  // Serializes the complete file. Callable once; the writer is spent after.
  std::string finish();

 private:
  struct Column {
    std::string name;
    std::string values;                 // PLAIN-encoded: len(LE32) + bytes
    std::vector<std::uint8_t> def_levels;  // 1 = present, 0 = null
    std::size_t uncompressed_values = 0;
  };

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
