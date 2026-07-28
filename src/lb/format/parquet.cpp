#include "lb/format/parquet.hpp"

#include <zstd.h>

#include <cstring>

#include <algorithm>
#include <cstring>
#include <cmath>
#include <cstdlib>
#include <optional>

#include "lb/format/thrift.hpp"

namespace lb::format {

namespace {

// parquet.thrift enum values.
constexpr std::int32_t kTypeBoolean = 0;
constexpr std::int32_t kTypeInt32 = 1;
constexpr std::int32_t kTypeInt64 = 2;
constexpr std::int32_t kTypeFloat = 4;
constexpr std::int32_t kTypeDouble = 5;
constexpr std::int32_t kTypeByteArray = 6;
constexpr std::int32_t kRepetitionOptional = 1;
// ConvertedType — the legacy annotation. Emitted alongside the modern LogicalType because
// readers in the wild honour one or the other, and pyarrow cross-checks both.
constexpr std::int32_t kConvertedTypeUtf8 = 0;
constexpr std::int32_t kConvertedTypeDecimal = 5;
constexpr std::int32_t kConvertedTypeDate = 6;
constexpr std::int32_t kConvertedTypeTimeMicros = 8;
constexpr std::int32_t kConvertedTypeTimestampMicros = 10;
constexpr std::int32_t kEncodingPlain = 0;
constexpr std::int32_t kEncodingRle = 3;
constexpr std::int32_t kCodecUncompressed = 0;
constexpr std::int32_t kCodecZstd = 6;
constexpr std::int32_t kPageTypeData = 0;

// The physical Parquet type each column type is stored as.
std::int32_t physical_type(ColumnType t) {
  switch (t) {
    case ColumnType::boolean: return kTypeBoolean;
    case ColumnType::int32:
    case ColumnType::date: return kTypeInt32;
    case ColumnType::int64:
    case ColumnType::time_micros:
    case ColumnType::timestamp_micros: return kTypeInt64;
    case ColumnType::float32: return kTypeFloat;
    case ColumnType::float64: return kTypeDouble;
    case ColumnType::utf8:
    case ColumnType::decimal:
    case ColumnType::binary: return kTypeByteArray;
  }
  return kTypeByteArray;
}

// -1 means "no legacy annotation for this type".
std::int32_t converted_type(ColumnType t) {
  switch (t) {
    case ColumnType::utf8: return kConvertedTypeUtf8;
    case ColumnType::date: return kConvertedTypeDate;
    case ColumnType::time_micros: return kConvertedTypeTimeMicros;
    case ColumnType::timestamp_micros: return kConvertedTypeTimestampMicros;
    case ColumnType::decimal: return kConvertedTypeDecimal;
    default: return -1;
  }
}

void put_le64(std::string& out, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

// Days since 1970-01-01 from "YYYY-MM-DD". Howard Hinnant's days_from_civil: exact for the
// proleptic Gregorian calendar, which is what both Postgres and Parquet use, and correct for
// dates before the epoch — where a naive struct-tm round trip is not.
std::optional<std::int32_t> days_from_civil(int y, unsigned m, unsigned d) {
  if (m < 1 || m > 12 || d < 1 || d > 31) return std::nullopt;
  y -= m <= 2;
  const int era = (y >= 0 ? y : y - 399) / 400;
  const unsigned yoe = static_cast<unsigned>(y - era * 400);
  const unsigned doy = (153u * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
  const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return static_cast<std::int32_t>(era * 146097 + static_cast<int>(doe) - 719468);
}

// Parses a leading signed integer, returning the value and how many characters it used.
struct Scanned {
  std::int64_t value = 0;
  std::size_t used = 0;
  bool negative = false;
};
std::optional<Scanned> scan_int(std::string_view s, std::size_t at, std::size_t max_digits) {
  Scanned out;
  std::size_t i = at;
  if (i < s.size() && (s[i] == '-' || s[i] == '+')) {
    out.negative = s[i] == '-';
    ++i;
  }
  const std::size_t first_digit = i;
  std::int64_t v = 0;
  while (i < s.size() && s[i] >= '0' && s[i] <= '9' && (i - first_digit) < max_digits) {
    v = v * 10 + (s[i] - '0');
    ++i;
  }
  if (i == first_digit) return std::nullopt;
  out.value = out.negative ? -v : v;
  out.used = i - at;
  return out;
}

// "YYYY-MM-DD[ HH:MM:SS[.ffffff]]" -> microseconds since epoch. Text is what the pipeline
// carries, so this is where a timestamp becomes a number, and it is the one place a
// mis-parse would silently shift every row in time.
std::optional<std::int64_t> timestamp_micros_from_text(std::string_view s) {
  auto y = scan_int(s, 0, 6);
  if (!y || y->used + 1 >= s.size() || s[y->used] != '-') return std::nullopt;
  std::size_t i = y->used + 1;
  auto mo = scan_int(s, i, 2);
  if (!mo || i + mo->used >= s.size() || s[i + mo->used] != '-') return std::nullopt;
  i += mo->used + 1;
  auto d = scan_int(s, i, 2);
  if (!d) return std::nullopt;
  i += d->used;
  const auto days = days_from_civil(static_cast<int>(y->value),
                                    static_cast<unsigned>(mo->value),
                                    static_cast<unsigned>(d->value));
  if (!days) return std::nullopt;
  std::int64_t micros = static_cast<std::int64_t>(*days) * 86400LL * 1000000LL;
  if (i >= s.size()) return micros;  // date only
  if (s[i] != ' ' && s[i] != 'T') return std::nullopt;
  ++i;
  auto h = scan_int(s, i, 2);
  if (!h || i + h->used >= s.size() || s[i + h->used] != ':') return std::nullopt;
  i += h->used + 1;
  auto mi = scan_int(s, i, 2);
  if (!mi) return std::nullopt;
  i += mi->used;
  std::int64_t sec = 0;
  if (i < s.size() && s[i] == ':') {
    ++i;
    auto se = scan_int(s, i, 2);
    if (!se) return std::nullopt;
    sec = se->value;
    i += se->used;
  }
  micros += (h->value * 3600LL + mi->value * 60LL + sec) * 1000000LL;
  if (i < s.size() && s[i] == '.') {
    ++i;
    std::int64_t frac = 0;
    int digits = 0;
    while (i < s.size() && s[i] >= '0' && s[i] <= '9' && digits < 6) {
      frac = frac * 10 + (s[i] - '0');
      ++digits;
      ++i;
    }
    // Left-aligned: ".5" is 500000 microseconds, not 5.
    for (; digits < 6; ++digits) frac *= 10;
    // Extra precision is dropped rather than rounded, and any remaining digits are skipped
    // so a nanosecond timestamp does not fail to parse.
    while (i < s.size() && s[i] >= '0' && s[i] <= '9') ++i;
    micros += frac;
  }
  // A trailing zone offset is tolerated only when it is UTC: applying a real offset here
  // would silently shift the value, and the sinks all render UTC on purpose.
  if (i < s.size()) {
    const auto rest = s.substr(i);
    if (rest != "Z" && rest != "+00" && rest != "+00:00" && rest != "+0000") return std::nullopt;
  }
  return micros;
}

// "[-]HH:MM:SS[.ffffff]" -> microseconds since midnight.
std::optional<std::int64_t> time_micros_from_text(std::string_view s) {
  auto h = scan_int(s, 0, 3);
  if (!h || h->used >= s.size() || s[h->used] != ':') return std::nullopt;
  std::size_t i = h->used + 1;
  auto mi = scan_int(s, i, 2);
  if (!mi) return std::nullopt;
  i += mi->used;
  std::int64_t sec = 0;
  if (i < s.size() && s[i] == ':') {
    ++i;
    auto se = scan_int(s, i, 2);
    if (!se) return std::nullopt;
    sec = se->value;
    i += se->used;
  }
  std::int64_t frac = 0;
  if (i < s.size() && s[i] == '.') {
    ++i;
    int digits = 0;
    while (i < s.size() && s[i] >= '0' && s[i] <= '9' && digits < 6) {
      frac = frac * 10 + (s[i] - '0');
      ++digits;
      ++i;
    }
    for (; digits < 6; ++digits) frac *= 10;
    while (i < s.size() && s[i] >= '0' && s[i] <= '9') ++i;
  }
  if (i != s.size()) return std::nullopt;
  const std::int64_t magnitude =
      (std::llabs(h->value) * 3600LL + mi->value * 60LL + sec) * 1000000LL + frac;
  return h->negative ? -magnitude : magnitude;
}

// A decimal string -> big-endian two's-complement unscaled bytes at the declared scale.
// Parquet stores DECIMAL as the unscaled integer, so "12.34" at scale 2 is 1234.
std::optional<std::string> decimal_bytes_from_text(std::string_view s, std::int32_t scale) {
  bool negative = false;
  std::size_t i = 0;
  if (i < s.size() && (s[i] == '-' || s[i] == '+')) {
    negative = s[i] == '-';
    ++i;
  }
  std::string digits;
  int seen_scale = -1;
  for (; i < s.size(); ++i) {
    if (s[i] == '.') {
      if (seen_scale >= 0) return std::nullopt;  // two decimal points
      seen_scale = 0;
      continue;
    }
    if (s[i] < '0' || s[i] > '9') return std::nullopt;
    digits.push_back(s[i]);
    if (seen_scale >= 0) ++seen_scale;
  }
  if (digits.empty()) return std::nullopt;
  if (seen_scale < 0) seen_scale = 0;
  // Rescale to the column's declared scale. Truncating would silently lose value, so a
  // value with more fractional digits than the column holds is refused.
  if (seen_scale > scale) return std::nullopt;
  for (int k = seen_scale; k < scale; ++k) digits.push_back('0');

  // Decimal digits -> big-endian magnitude. Long division in base 10 producing base-256
  // limbs, least significant first: 38 digits is Parquet's maximum precision and does not
  // fit any built-in integer, so there is no shortcut here.
  std::vector<std::uint8_t> be;
  std::vector<int> num;
  num.reserve(digits.size());
  for (const char c : digits) num.push_back(c - '0');
  for (;;) {
    bool all_zero = true;
    for (const int d : num) {
      if (d != 0) {
        all_zero = false;
        break;
      }
    }
    if (all_zero) break;
    int rem = 0;
    for (std::size_t k = 0; k < num.size(); ++k) {
      const int acc = rem * 10 + num[k];
      num[k] = acc / 256;
      rem = acc % 256;
    }
    be.push_back(static_cast<std::uint8_t>(rem));
  }
  if (be.empty()) be.push_back(0);
  std::reverse(be.begin(), be.end());
  // Two's complement needs a sign bit, so a leading 0x00 is prepended when the top bit of
  // the magnitude is set — otherwise a positive value would read as negative.
  if ((be.front() & 0x80) != 0) be.insert(be.begin(), 0);
  if (negative) {
    for (auto& b : be) b = static_cast<std::uint8_t>(~b);
    for (std::size_t k = be.size(); k-- > 0;) {
      if (++be[k] != 0) break;
    }
  }
  return std::string(reinterpret_cast<const char*>(be.data()), be.size());
}

void put_le32(std::string& out, std::uint32_t v) {
  out.push_back(static_cast<char>(v & 0xFF));
  out.push_back(static_cast<char>((v >> 8) & 0xFF));
  out.push_back(static_cast<char>((v >> 16) & 0xFF));
  out.push_back(static_cast<char>((v >> 24) & 0xFF));
}

void put_varint(std::string& out, std::uint64_t v) {
  while (v > 0x7F) {
    out.push_back(static_cast<char>((v & 0x7F) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(v & 0x7F));
}

}  // namespace

std::string encode_rle_levels(const std::vector<std::uint8_t>& levels) {
  // Bit width 1, so an RLE run is: varint header (run_length << 1) followed by
  // one byte holding the repeated value. Runs of equal levels are the common
  // case by far (all-present or all-null stretches).
  std::string out;
  std::size_t i = 0;
  while (i < levels.size()) {
    const std::uint8_t value = levels[i];
    std::size_t run = 1;
    while (i + run < levels.size() && levels[i + run] == value) ++run;
    put_varint(out, run << 1);  // low bit 0 = RLE run
    out.push_back(static_cast<char>(value));
    i += run;
  }
  return out;
}

std::string zstd_compress(std::string_view input) {
  const std::size_t bound = ZSTD_compressBound(input.size());
  std::string out(bound, '\0');
  const std::size_t n = ZSTD_compress(out.data(), bound, input.data(), input.size(), 1);
  if (ZSTD_isError(n) != 0u) return std::string(input);  // fall back to raw
  out.resize(n);
  return out;
}

ParquetWriter::ParquetWriter(std::vector<std::string> column_names, Compression compression)
    : compression_(compression) {
  columns_.reserve(column_names.size());
  for (auto& name : column_names) {
    Column c;
    c.spec.name = std::move(name);
    c.spec.type = ColumnType::utf8;
    columns_.push_back(std::move(c));
  }
}

ParquetWriter::ParquetWriter(std::vector<ColumnSpec> columns, Compression compression)
    : compression_(compression) {
  columns_.reserve(columns.size());
  for (auto& spec : columns) {
    Column c;
    c.spec = std::move(spec);
    columns_.push_back(std::move(c));
  }
}

std::expected<void, Error> ParquetWriter::encode_value(Column& col, const std::string& text) {
  const auto bad = [&](const char* what) {
    return std::unexpected(Error{ErrorClass::data_quality,
                                 std::string("cannot encode '") + text + "' as " + what +
                                     " for Parquet column '" + col.spec.name +
                                     "'. Writing a zero here would corrupt the value "
                                     "silently, so it is refused"});
  };
  switch (col.spec.type) {
    case ColumnType::utf8:
    case ColumnType::binary:
      put_le32(col.values, static_cast<std::uint32_t>(text.size()));
      col.values.append(text);
      return {};
    case ColumnType::boolean: {
      // Accepts what the sources actually emit: pgoutput writes t/f, MySQL writes 1/0.
      if (text == "t" || text == "true" || text == "1" || text == "TRUE") {
        col.bits.push_back(true);
      } else if (text == "f" || text == "false" || text == "0" || text == "FALSE") {
        col.bits.push_back(false);
      } else {
        return bad("a boolean");
      }
      return {};
    }
    case ColumnType::int32: {
      char* end = nullptr;
      const long long v = std::strtoll(text.c_str(), &end, 10);
      if (end != text.c_str() + text.size() || text.empty()) return bad("an int32");
      if (v < -2147483648LL || v > 2147483647LL) return bad("an int32 (out of range)");
      put_le32(col.values, static_cast<std::uint32_t>(static_cast<std::int32_t>(v)));
      return {};
    }
    case ColumnType::int64: {
      char* end = nullptr;
      const long long v = std::strtoll(text.c_str(), &end, 10);
      if (end != text.c_str() + text.size() || text.empty()) return bad("an int64");
      put_le64(col.values, static_cast<std::uint64_t>(v));
      return {};
    }
    case ColumnType::float32: {
      char* end = nullptr;
      const float v = std::strtof(text.c_str(), &end);
      if (end != text.c_str() + text.size() || text.empty()) return bad("a float");
      std::uint32_t bits = 0;
      std::memcpy(&bits, &v, sizeof(bits));
      put_le32(col.values, bits);
      return {};
    }
    case ColumnType::float64: {
      char* end = nullptr;
      const double v = std::strtod(text.c_str(), &end);
      if (end != text.c_str() + text.size() || text.empty()) return bad("a double");
      std::uint64_t bits = 0;
      std::memcpy(&bits, &v, sizeof(bits));
      put_le64(col.values, bits);
      return {};
    }
    case ColumnType::date: {
      // Reuses the timestamp parser and divides, so a date and a timestamp can never
      // disagree about what "1000-01-01" means.
      const auto micros = timestamp_micros_from_text(text);
      if (!micros) return bad("a date");
      // Floor division, not truncation: a pre-epoch date is negative and truncating
      // toward zero would land a day late.
      const std::int64_t day = *micros >= 0 ? *micros / 86400000000LL
                                            : -((-*micros + 86399999999LL) / 86400000000LL);
      put_le32(col.values, static_cast<std::uint32_t>(static_cast<std::int32_t>(day)));
      return {};
    }
    case ColumnType::time_micros: {
      const auto micros = time_micros_from_text(text);
      if (!micros) return bad("a time");
      put_le64(col.values, static_cast<std::uint64_t>(*micros));
      return {};
    }
    case ColumnType::timestamp_micros: {
      const auto micros = timestamp_micros_from_text(text);
      if (!micros) return bad("a timestamp");
      put_le64(col.values, static_cast<std::uint64_t>(*micros));
      return {};
    }
    case ColumnType::decimal: {
      auto bytes = decimal_bytes_from_text(text, col.spec.scale);
      if (!bytes) return bad("a decimal at this column's scale");
      put_le32(col.values, static_cast<std::uint32_t>(bytes->size()));
      col.values.append(*bytes);
      return {};
    }
  }
  return bad("an unknown type");
}

std::expected<void, Error> ParquetWriter::append_row(
    const std::vector<const std::string*>& values) {
  for (std::size_t i = 0; i < columns_.size(); ++i) {
    Column& col = columns_[i];
    const std::string* v = i < values.size() ? values[i] : nullptr;
    if (v == nullptr) {
      col.def_levels.push_back(0);
      continue;
    }
    if (auto r = encode_value(col, *v); !r) return std::unexpected(r.error());
    col.def_levels.push_back(1);
  }
  ++rows_;
  return {};
}

std::string ParquetWriter::finish() {
  std::string file = "PAR1";

  struct ChunkMeta {
    std::int64_t data_page_offset = 0;
    std::int64_t total_compressed = 0;
    std::int64_t total_uncompressed = 0;
    std::int64_t num_values = 0;
  };
  std::vector<ChunkMeta> chunks(columns_.size());

  for (std::size_t i = 0; i < columns_.size(); ++i) {
    Column& col = columns_[i];

    // BOOLEAN is the odd one out in PLAIN: bits packed LSB-first, not one byte each. Doing
    // it here rather than per row keeps the packing in one place.
    if (col.spec.type == ColumnType::boolean) {
      std::uint8_t acc = 0;
      int filled = 0;
      for (const bool bit : col.bits) {
        if (bit) acc |= static_cast<std::uint8_t>(1u << filled);
        if (++filled == 8) {
          col.values.push_back(static_cast<char>(acc));
          acc = 0;
          filled = 0;
        }
      }
      if (filled > 0) col.values.push_back(static_cast<char>(acc));
    }

    // Data page v1 body: def levels (RLE, length-prefixed) then PLAIN values.
    std::string body;
    const std::string levels = encode_rle_levels(col.def_levels);
    put_le32(body, static_cast<std::uint32_t>(levels.size()));
    body += levels;
    body += col.values;

    const std::size_t uncompressed = body.size();
    std::string payload =
        compression_ == Compression::zstd ? zstd_compress(body) : std::move(body);

    ThriftWriter header;
    header.struct_begin();
    header.field_i32(1, kPageTypeData);
    header.field_i32(2, static_cast<std::int32_t>(uncompressed));
    header.field_i32(3, static_cast<std::int32_t>(payload.size()));
    header.field_struct_begin(5);  // DataPageHeader
    header.field_i32(1, static_cast<std::int32_t>(rows_));
    header.field_i32(2, kEncodingPlain);            // values
    header.field_i32(3, kEncodingRle);              // definition levels
    header.field_i32(4, kEncodingRle);              // repetition levels
    header.struct_end();
    header.struct_end();

    chunks[i].data_page_offset = static_cast<std::int64_t>(file.size());
    file += header.bytes();
    file += payload;
    chunks[i].total_compressed =
        static_cast<std::int64_t>(header.size() + payload.size());
    chunks[i].total_uncompressed = static_cast<std::int64_t>(header.size() + uncompressed);
    chunks[i].num_values = static_cast<std::int64_t>(rows_);
  }

  const auto row_group_end = static_cast<std::int64_t>(file.size());

  // --- FileMetaData ---
  ThriftWriter md;
  md.struct_begin();
  md.field_i32(1, 1);  // version

  // schema: a root element with num_children, then one element per column.
  md.field_list_begin(2, ThriftWriter::kStruct, columns_.size() + 1);
  {
    md.struct_begin();
    md.field_binary(4, "lightbytes");
    md.field_i32(5, static_cast<std::int32_t>(columns_.size()));
    md.struct_end();
  }
  for (const auto& col : columns_) {
    md.struct_begin();
    md.field_i32(1, physical_type(col.spec.type));
    md.field_i32(3, kRepetitionOptional);
    md.field_binary(4, col.spec.name);
    // Field ids 6-9 are in ascending order because Thrift compact encoding uses field-id
    // deltas: emitting them out of order produces a document a reader silently misreads.
    if (const auto ct = converted_type(col.spec.type); ct >= 0) md.field_i32(6, ct);
    if (col.spec.type == ColumnType::decimal) {
      md.field_i32(7, col.spec.scale);
      md.field_i32(8, col.spec.precision);
    }
    // Iceberg maps columns by field-id and requires them present; the journal path leaves
    // them at 0 and emits nothing.
    if (col.spec.field_id != 0) md.field_i32(9, col.spec.field_id);
    // The modern LogicalType union, alongside the legacy ConvertedType. Emitted for the
    // types where the legacy annotation is ambiguous or absent — a TIMESTAMP's UTC
    // adjustment cannot be expressed by ConvertedType at all.
    switch (col.spec.type) {
      case ColumnType::utf8:
        md.field_struct_begin(10);
        md.field_struct_begin(1);  // StringType
        md.struct_end();
        md.struct_end();
        break;
      case ColumnType::date:
        md.field_struct_begin(10);
        md.field_struct_begin(6);  // DateType
        md.struct_end();
        md.struct_end();
        break;
      case ColumnType::time_micros:
        md.field_struct_begin(10);
        md.field_struct_begin(7);  // TimeType
        md.field_bool(1, false);   // isAdjustedToUTC
        md.field_struct_begin(2);  // TimeUnit
        md.field_struct_begin(2);  // MICROS
        md.struct_end();
        md.struct_end();
        md.struct_end();
        md.struct_end();
        break;
      case ColumnType::timestamp_micros:
        md.field_struct_begin(10);
        md.field_struct_begin(8);  // TimestampType
        // false: these are wall-clock microseconds. Every sink renders UTC on purpose, but
        // claiming UTC-adjusted here would let a reader apply a second conversion.
        md.field_bool(1, false);
        md.field_struct_begin(2);  // TimeUnit
        md.field_struct_begin(2);  // MICROS
        md.struct_end();
        md.struct_end();
        md.struct_end();
        md.struct_end();
        break;
      case ColumnType::decimal:
        md.field_struct_begin(10);
        md.field_struct_begin(5);  // DecimalType
        md.field_i32(1, col.spec.scale);
        md.field_i32(2, col.spec.precision);
        md.struct_end();
        md.struct_end();
        break;
      default: break;  // the numeric types need no annotation
    }
    md.struct_end();
  }

  md.field_i64(3, static_cast<std::int64_t>(rows_));

  md.field_list_begin(4, ThriftWriter::kStruct, 1);  // one row group
  {
    md.struct_begin();
    md.field_list_begin(1, ThriftWriter::kStruct, columns_.size());
    for (std::size_t i = 0; i < columns_.size(); ++i) {
      md.struct_begin();
      md.field_i64(2, chunks[i].data_page_offset);  // file_offset
      md.field_struct_begin(3);                     // ColumnMetaData
      md.field_i32(1, physical_type(columns_[i].spec.type));
      md.field_list_begin(2, ThriftWriter::kI32, 2);
      md.list_i32(kEncodingPlain);
      md.list_i32(kEncodingRle);
      md.field_list_begin(3, ThriftWriter::kBinary, 1);  // path_in_schema
      md.list_binary(columns_[i].spec.name);
      md.field_i32(4, compression_ == Compression::zstd ? kCodecZstd : kCodecUncompressed);
      md.field_i64(5, chunks[i].num_values);
      md.field_i64(6, chunks[i].total_uncompressed);
      md.field_i64(7, chunks[i].total_compressed);
      md.field_i64(9, chunks[i].data_page_offset);
      md.struct_end();  // ColumnMetaData
      md.struct_end();  // ColumnChunk
    }
    std::int64_t total = 0;
    for (const auto& c : chunks) total += c.total_compressed;
    md.field_i64(2, total);                                 // total_byte_size
    md.field_i64(3, static_cast<std::int64_t>(rows_));      // num_rows
    md.struct_end();  // RowGroup
  }
  (void)row_group_end;

  md.field_binary(6, "lightbytes");  // created_by
  md.struct_end();

  file += md.bytes();
  put_le32(file, static_cast<std::uint32_t>(md.size()));
  file += "PAR1";

  columns_.clear();
  rows_ = 0;
  return file;
}

}  // namespace lb::format
