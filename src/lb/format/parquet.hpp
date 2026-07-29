#pragma once

#include <cstdint>
#include <expected>
#include <optional>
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
  // FIXED_LEN_BYTE_ARRAY, big-endian two's-complement unscaled value, sign-extended to the
  // width its precision requires. Fixed rather than variable length because Iceberg's
  // vectorized reader only handles the fixed form.
  decimal,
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
  // Required columns carry NO definition levels and are declared `required` in the schema.
  //
  // This has to agree with whatever higher layer declares the column's nullability. Iceberg
  // builds its reader from ITS schema, so an Iceberg field marked `required` against a Parquet
  // column marked `optional` makes the reader expect no levels, compute a definition bit width
  // of 0, and fail with `bitWidth invalid: 0` — after having read the file's own schema quite
  // happily. The two must not be allowed to disagree.
  bool required = false;
  // TIMESTAMP only, and READ-ONLY: `TimestampType.isAdjustedToUTC`. The writer always emits
  // false (see the note at the timestamp case in `finish`), so this exists for the reader's
  // benefit — `timestamp_micros` alone cannot tell an instant from a wall clock, and a consumer
  // that compares schemas has to know which one the file holds.
  bool utc_adjusted = false;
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

// Bytes a two's-complement unscaled decimal of this precision needs, per the Parquet spec's
// formula. Exposed because a wrong width makes every decimal in a file unreadable.
std::int32_t decimal_required_bytes(std::int32_t precision);

// The text parsers the writer uses, exposed so nothing else has to reimplement them.
//
// This is not convenience. Iceberg's manifest bounds are computed from the same text that goes
// into the data file, and a second parser that read "2026-07-28" as a different day would produce
// a bound that excludes its own row — a file pruned away while holding the key. One parser per
// text form is the only way that cannot happen.
std::optional<std::int64_t> timestamp_micros_from_text(std::string_view s);
std::optional<std::int64_t> time_micros_from_text(std::string_view s);
// Days since 1970-01-01, floored — a date-only string and a timestamp must agree about which day
// they name, so this goes through the timestamp parser rather than having its own.
std::optional<std::int64_t> days_from_text(std::string_view s);
// The unscaled value, two's complement, big-endian, in the MINIMUM number of bytes. Callers that
// need a fixed width sign-extend it themselves.
std::optional<std::string> decimal_bytes_from_text(std::string_view s, std::int32_t scale);

// The renderers the reader uses to turn a decoded value back into text, exposed for the same
// reason as the parsers above: an Iceberg manifest bound has to render to the same text its own
// rows do, and a second renderer would let a bound and the file it describes disagree.
//
// Fractional seconds are rendered without trailing zeros (Postgres's form), and floats at float
// precision rather than double — `3.4e+38`, not `3.4028234663852886e+38`.
std::string render_date_days(std::int32_t days);
std::string render_timestamp_micros(std::int64_t micros);
std::string render_time_micros(std::int64_t micros);
std::string render_double_value(double v);
std::string render_float_value(float v);
// `be` is the unscaled value, two's complement, big-endian, at any width.
std::string render_decimal_bytes(std::string_view be, std::int32_t scale);

// zstd wrapper (level 1 — the throughput/ratio point the design budgets for).
std::string zstd_compress(std::string_view input);
// The inverse. Fallible, unlike compression: a corrupt frame or a declared size larger than any
// sane page must be an error, not a guess.
std::expected<std::string, Error> zstd_decompress(std::string_view input,
                                                  std::size_t expected_size);

// Reads Parquet files back.
//
// Written because two things need it and neither can be done without it: resolving an
// unchanged-TOAST placeholder against the value already in a table, and the `position` and
// `copy-on-write` delete modes, which have to know where an existing row physically lives.
//
// Scope is the mirror of the writer's, deliberately: flat schemas, one or more row groups, PLAIN
// encoding, uncompressed or zstd. It does NOT handle dictionary encoding, RLE-encoded values,
// data page v2, nested types or the other codecs — a file using any of those is refused **by
// name**, because a reader that guessed would return plausible wrong values, and this reader's
// output decides whether real data gets overwritten.
//
// Values come back as text, the same form the writer takes. That is what makes a round trip
// meaningful and what lets a resolved placeholder go straight back into a batch.
class ParquetReader {
 public:
  static std::expected<ParquetReader, Error> open(std::string bytes);

  const std::vector<ColumnSpec>& columns() const { return columns_; }
  std::int64_t rows() const { return rows_; }

  // Every row, in schema column order. `nullopt` is NULL — distinct from the empty string, which
  // is the distinction the whole three-cell-state discipline rests on.
  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> read_all();

  // The same rows, one row group at a time. `read_all` is the convenient form and the one the
  // Iceberg sink wants, because it is resolving a handful of rows; a reconciliation scan over a
  // whole file wants the decoded values bounded by a row group rather than by the file, so it
  // pulls groups and hands each one straight to the spilling sort.
  std::size_t row_group_count() const { return row_groups_.size(); }
  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> read_row_group(
      std::size_t index);

 private:
  struct Chunk {
    std::int64_t offset = 0;
    std::int64_t compressed = 0;
    std::int64_t uncompressed = 0;
    std::int64_t values = 0;
    std::int32_t codec = 0;
  };

  // What the file's own schema says about a column's physical storage. Kept separately from
  // `ColumnSpec` because decoding follows the PHYSICAL type while rendering follows the logical
  // one, and the two are not in bijection: FIXED_LEN_BYTE_ARRAY is a decimal or an opaque blob
  // depending on its annotation, and reading one as the length-prefixed form would consume the
  // wrong number of bytes and shift every value after it.
  struct Layout {
    std::int32_t physical = 0;
    std::int32_t type_length = 0;  // FIXED_LEN_BYTE_ARRAY only
  };

  explicit ParquetReader(std::string bytes) : bytes_(std::move(bytes)) {}
  std::expected<void, Error> parse_footer();
  std::expected<std::vector<std::optional<std::string>>, Error> read_column(
      const ColumnSpec& spec, const Layout& layout, const Chunk& chunk);

  std::string bytes_;
  std::vector<ColumnSpec> columns_;
  std::vector<Layout> layout_;
  std::int64_t rows_ = 0;
  // One vector of chunks per row group.
  std::vector<std::vector<Chunk>> row_groups_;
};

// Decodes RLE/bit-packing-hybrid definition levels at bit width 1 — the inverse of
// `encode_rle_levels`. Exposed because it is the one place a reader can silently desynchronise
// from the values that follow it.
std::expected<std::vector<std::uint8_t>, Error> decode_rle_levels(std::string_view in,
                                                                  std::size_t count);

}  // namespace lb::format
