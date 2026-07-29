#include "lb/format/parquet.hpp"

#include <zstd.h>

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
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
constexpr std::int32_t kTypeFixedLenByteArray = 7;
constexpr std::int32_t kRepetitionRequired = 0;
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
    // DECIMAL is FIXED_LEN_BYTE_ARRAY, not BYTE_ARRAY. Parquet permits either, but Iceberg's
    // vectorized Arrow reader only handles the fixed-width form: given a variable-length one it
    // computes a width of 0 and dies with `bitWidth invalid: 0` inside allocateFieldVector,
    // before reading a single page. The non-vectorized path reads it fine, which is the kind of
    // half-working that is worse than a clean failure. Fixed width is also what parquet-mr and
    // Spark write, so it is the compatible choice.
    case ColumnType::decimal: return kTypeFixedLenByteArray;
    case ColumnType::utf8:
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
}  // namespace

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

std::optional<std::int64_t> days_from_text(std::string_view s) {
  const auto micros = timestamp_micros_from_text(s);
  if (!micros) return std::nullopt;
  // Floor division, not truncation: a pre-epoch value is negative and truncating toward zero would
  // land a day late. The same arithmetic the writer's date column uses, in one place.
  return *micros >= 0 ? *micros / 86400000000LL
                      : -((-*micros + 86399999999LL) / 86400000000LL);
}

namespace {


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

std::int32_t decimal_required_bytes(std::int32_t precision) {
  if (precision <= 0) return 1;
  // The Parquet spec's formula: enough bits for 10^p - 1, plus one for the sign, rounded up to a
  // byte. log2(10) = 3.321928...
  const double bits = static_cast<double>(precision) * 3.321928094887362 + 1.0;
  auto bytes = static_cast<std::int32_t>(std::ceil(bits / 8.0));
  // Iceberg caps decimal at precision 38, which is 16 bytes (Decimal128).
  return bytes < 1 ? 1 : (bytes > 16 ? 16 : bytes);
}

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
      // Via `days_from_text`, which reuses the timestamp parser and floors — so a date column, a
      // timestamp column and an Iceberg manifest bound can never disagree about what
      // "1000-01-01" means.
      const auto day = days_from_text(text);
      if (!day) return bad("a date");
      put_le32(col.values, static_cast<std::uint32_t>(static_cast<std::int32_t>(*day)));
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
      const auto width = static_cast<std::size_t>(decimal_required_bytes(col.spec.precision));
      if (bytes->size() > width) {
        // More bytes than the declared precision allows means the value does not fit the column.
        // Truncating the high bytes would change the number outright.
        return bad("a decimal within this column's precision");
      }
      // FIXED_LEN_BYTE_ARRAY carries no length prefix: every value is exactly `width` bytes,
      // padded by SIGN EXTENSION — 0x00 for a positive value, 0xFF for a negative one.
      // Zero-padding a negative would silently turn it into a large positive.
      const char pad = (static_cast<unsigned char>(bytes->front()) & 0x80) != 0
                           ? static_cast<char>(0xFF)
                           : static_cast<char>(0x00);
      col.values.append(width - bytes->size(), pad);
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
      if (col.spec.required) {
        return std::unexpected(Error{
            ErrorClass::data_quality,
            "column '" + col.spec.name +
                "' is declared required but was given a NULL. A required column carries no "
                "definition levels, so there is no way to represent one"});
      }
      col.def_levels.push_back(0);
      continue;
    }
    if (auto r = encode_value(col, *v); !r) return std::unexpected(r.error());
    if (!col.spec.required) col.def_levels.push_back(1);
  }
  ++rows_;
  return {};
}

std::string ParquetWriter::finish() {
  // A footer declaring zero columns is a valid Parquet file that some readers accept and others
  // die on — pyarrow reports `columns: 0, rows: N` without complaint, while parquet-mr's split
  // filter throws `Index 0 out of bounds for length 0` deep inside a reader. It is never what a
  // caller meant, so it is refused here rather than written and discovered downstream.
  if (columns_.empty()) return {};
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

    // Data page v1 body: definition levels (RLE, length-prefixed) then PLAIN values — except
    // for a required column, whose maximum definition level is 0 and which therefore carries no
    // level section at all. Emitting an empty one anyway is what produced `bitWidth invalid: 0`.
    std::string body;
    if (!col.spec.required) {
      const std::string levels = encode_rle_levels(col.def_levels);
      put_le32(body, static_cast<std::uint32_t>(levels.size()));
      body += levels;
    }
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
  md.field_list_begin(2, WireType::kStruct, columns_.size() + 1);
  {
    md.struct_begin();
    md.field_binary(4, "lightbytes");
    md.field_i32(5, static_cast<std::int32_t>(columns_.size()));
    md.struct_end();
  }
  for (const auto& col : columns_) {
    md.struct_begin();
    md.field_i32(1, physical_type(col.spec.type));
    // type_length is field 2, meaningful only for FIXED_LEN_BYTE_ARRAY. Emitted before field 3
    // because Thrift compact encodes field ids as ascending deltas.
    if (col.spec.type == ColumnType::decimal) {
      md.field_i32(2, decimal_required_bytes(col.spec.precision));
    }
    md.field_i32(3, col.spec.required ? kRepetitionRequired : kRepetitionOptional);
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

  md.field_list_begin(4, WireType::kStruct, 1);  // one row group
  {
    md.struct_begin();
    md.field_list_begin(1, WireType::kStruct, columns_.size());
    for (std::size_t i = 0; i < columns_.size(); ++i) {
      md.struct_begin();
      md.field_i64(2, chunks[i].data_page_offset);  // file_offset
      md.field_struct_begin(3);                     // ColumnMetaData
      md.field_i32(1, physical_type(columns_[i].spec.type));
      md.field_list_begin(2, WireType::kI32, 2);
      md.list_i32(kEncodingPlain);
      md.list_i32(kEncodingRle);
      md.field_list_begin(3, WireType::kBinary, 1);  // path_in_schema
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

// ------------------------------------------------------------------- reader -----

namespace {

std::unexpected<Error> bad_file(std::string what) {
  return std::unexpected(Error{ErrorClass::decode, "cannot read Parquet: " + std::move(what)});
}

std::uint32_t get_le32(std::string_view in, std::size_t at) {
  return static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[at])) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[at + 1])) << 8) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[at + 2])) << 16) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[at + 3])) << 24);
}

std::uint64_t get_le64(std::string_view in, std::size_t at) {
  std::uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(in[at + i])) << (8 * i);
  }
  return v;
}

// What a schema element says about a column's meaning. Parquet carries TWO annotation systems
// — the legacy `ConvertedType` and the modern `LogicalType` union — and a file may have either,
// both, or neither. Both are read, because neither can be relied on alone: our own writer emits
// both, but a timezone-naive timestamp from parquet-cpp can arrive with only the LogicalType, and
// a column read as a bare INT64 renders as a plausible integer rather than failing.
struct Annotation {
  bool has_converted = false;
  std::int32_t converted = 0;
  std::int32_t logical = -1;   // LogicalType union member id; -1 means absent
  std::int32_t time_unit = 0;  // TimeUnit union member id: 1 millis, 2 micros, 3 nanos
  bool int_signed = true;
  bool utc_adjusted = false;   // TimestampType.isAdjustedToUTC: instant, not wall clock
};

// ConvertedType values this reader cannot render faithfully, by name. Refusing is the whole
// point: a TIMESTAMP_MILLIS read as micros is off by a factor of 1000 and looks like a date in
// 1970, and a UINT_64 read as signed is a large negative number. Both are plausible.
const char* unrenderable_converted(std::int32_t converted) {
  switch (converted) {
    case 1: case 2: return "MAP";
    case 3: return "LIST";
    case 7: return "TIME_MILLIS";
    case 9: return "TIMESTAMP_MILLIS";
    case 11: return "UINT_8";
    case 12: return "UINT_16";
    case 13: return "UINT_32";
    case 14: return "UINT_64";
    case 21: return "INTERVAL";
    default: return nullptr;
  }
}

const char* unrenderable_logical(std::int32_t logical) {
  switch (logical) {
    case 2: return "MAP";
    case 3: return "LIST";
    case 11: return "UNKNOWN";
    case 14: return "UUID";
    case 15: return "FLOAT16";
    default: return nullptr;
  }
}

std::unexpected<Error> refuse_annotation(const char* name) {
  return std::unexpected(Error{ErrorClass::decode,
                               std::string("cannot read Parquet: a column is annotated ") + name +
                                   ", which this reader does not render. Reading it as its "
                                   "physical type would produce a plausible wrong value"});
}

// The inverse of the type mapping the writer emits, so a file this project wrote reads back with
// the same column types it was given. Anything it cannot render faithfully is refused by name.
std::expected<ColumnType, Error> column_type_from(std::int32_t physical, const Annotation& ann) {
  if (ann.has_converted) {
    if (const char* name = unrenderable_converted(ann.converted); name != nullptr) {
      return refuse_annotation(name);
    }
  }
  if (ann.logical >= 0) {
    if (const char* name = unrenderable_logical(ann.logical); name != nullptr) {
      return refuse_annotation(name);
    }
    // TIME and TIMESTAMP carry their unit separately from their identity, and only micros is
    // rendered here. Nanos in particular has no legacy annotation at all, so a reader ignoring
    // the LogicalType would silently treat it as an integer.
    if ((ann.logical == 7 || ann.logical == 8) && ann.time_unit != 2) {
      return refuse_annotation(ann.time_unit == 1 ? "a MILLIS time/timestamp"
                                                  : "a NANOS time/timestamp");
    }
    if (ann.logical == 10 && !ann.int_signed) return refuse_annotation("an unsigned integer");
  }

  // Both systems, where present, must say the same thing. A file where they disagree is one
  // where the answer depends on which one a reader trusts, and this reader's answer decides
  // whether real data gets overwritten.
  const auto from_converted = [&]() -> std::optional<ColumnType> {
    if (!ann.has_converted) return std::nullopt;
    switch (ann.converted) {
      case 0: case 4: case 19: return ColumnType::utf8;  // UTF8, ENUM, JSON
      case 5: return ColumnType::decimal;
      case 6: return ColumnType::date;
      case 8: return ColumnType::time_micros;
      case 10: return ColumnType::timestamp_micros;
      case 20: return ColumnType::binary;  // BSON
      default: return std::nullopt;        // INT_8..INT_64: the physical type is enough
    }
  }();
  const auto from_logical = [&]() -> std::optional<ColumnType> {
    switch (ann.logical) {
      case 1: case 4: case 12: return ColumnType::utf8;  // STRING, ENUM, JSON
      case 5: return ColumnType::decimal;
      case 6: return ColumnType::date;
      case 7: return ColumnType::time_micros;
      case 8: return ColumnType::timestamp_micros;
      case 13: return ColumnType::binary;  // BSON
      default: return std::nullopt;
    }
  }();
  // Where both are present, the modern one wins — v2 makes LogicalType authoritative and
  // ConvertedType a compatibility shim derived from it. What matters for safety is that the
  // by-name refusals above are applied to BOTH, so a file whose legacy annotation says
  // TIMESTAMP_MILLIS is refused whatever its LogicalType claims.
  const auto annotated = from_logical ? from_logical : from_converted;

  switch (physical) {
    case kTypeBoolean: return ColumnType::boolean;
    case kTypeInt32:
      if (annotated == ColumnType::date) return ColumnType::date;
      if (annotated) break;  // an annotation that makes no sense on an INT32
      return ColumnType::int32;
    case kTypeInt64:
      if (annotated == ColumnType::timestamp_micros) return ColumnType::timestamp_micros;
      if (annotated == ColumnType::time_micros) return ColumnType::time_micros;
      if (annotated) break;
      return ColumnType::int64;
    case kTypeFloat: return ColumnType::float32;
    case kTypeDouble: return ColumnType::float64;
    case kTypeFixedLenByteArray:
      if (annotated == ColumnType::decimal) return ColumnType::decimal;
      if (annotated) break;
      return ColumnType::binary;
    case kTypeByteArray:
      if (annotated == ColumnType::utf8) return ColumnType::utf8;
      if (annotated == ColumnType::binary || !annotated) return ColumnType::binary;
      if (annotated == ColumnType::decimal) {
        // Legal Parquet, and the writer deliberately stopped producing it because Iceberg's
        // vectorized reader cannot handle it. Refused rather than half-supported.
        return std::unexpected(Error{ErrorClass::decode,
                                     "cannot read Parquet: a column stores DECIMAL as "
                                     "variable-length BYTE_ARRAY, which is not decoded here"});
      }
      break;
    default:
      return std::unexpected(Error{ErrorClass::decode,
                                   "cannot read Parquet: unsupported physical type " +
                                       std::to_string(physical)});
  }
  return std::unexpected(Error{ErrorClass::decode,
                               "cannot read Parquet: a column's annotation does not match its "
                               "physical type " + std::to_string(physical)});
}

// Renders a decoded value as the text the writer would have accepted, so a round trip is
// lossless and a resolved value can go straight back into a batch.
std::string render_int(std::int64_t v) { return std::to_string(v); }

}  // namespace

std::string render_double_value(double v) {
  // Shortest round-trip, matching how the sources render floats.
  char buf[40];
  std::snprintf(buf, sizeof(buf), "%.17g", v);
  // Trim to the shortest form that still round-trips, which is what every source prints.
  for (int p = 1; p <= 17; ++p) {
    char cand[40];
    std::snprintf(cand, sizeof(cand), "%.*g", p, v);
    if (std::strtod(cand, nullptr) == v) return cand;
  }
  return buf;
}

std::string render_date_days(std::int32_t days) {
  // Inverse of days_from_civil, again Hinnant's: correct before the epoch, where a naive
  // struct-tm round trip is not.
  std::int64_t z = days + 719468;
  const std::int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  const auto doe = static_cast<std::uint64_t>(z - era * 146097);
  const std::uint64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  const std::int64_t y = static_cast<std::int64_t>(yoe) + era * 400;
  const std::uint64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const std::uint64_t mp = (5 * doy + 2) / 153;
  const std::uint64_t d = doy - (153 * mp + 2) / 5 + 1;
  const std::uint64_t m = mp + (mp < 10 ? 3 : -9);
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%04lld-%02llu-%02llu",
                static_cast<long long>(y + (m <= 2 ? 1 : 0)),
                static_cast<unsigned long long>(m), static_cast<unsigned long long>(d));
  return buf;
}

// Trailing zeros in a fractional second are dropped, which is how Postgres renders and what
// makes a round trip through the writer literal for `.456`. MySQL pads to the column's declared
// precision instead, and this reader cannot know that precision — so the canonical form is the
// one that loses nothing.
std::string trim_fraction(std::string frac) {
  while (!frac.empty() && frac.back() == '0') frac.pop_back();
  return frac;
}

std::string render_timestamp_micros(std::int64_t micros) {
  // Floor division, so a pre-epoch timestamp lands on the right day rather than one late.
  std::int64_t days = micros / 86400000000LL;
  std::int64_t rem = micros % 86400000000LL;
  if (rem < 0) {
    --days;
    rem += 86400000000LL;
  }
  const auto date = render_date_days(static_cast<std::int32_t>(days));
  const auto secs = rem / 1000000LL;
  const auto frac = rem % 1000000LL;
  char buf[48];
  std::snprintf(buf, sizeof(buf), "%s %02lld:%02lld:%02lld", date.c_str(),
                static_cast<long long>(secs / 3600), static_cast<long long>((secs / 60) % 60),
                static_cast<long long>(secs % 60));
  std::string out = buf;
  if (frac != 0) {
    char fbuf[16];
    std::snprintf(fbuf, sizeof(fbuf), "%06lld", static_cast<long long>(frac));
    out += "." + trim_fraction(fbuf);
  }
  return out;
}

std::string render_time_micros(std::int64_t micros) {
  const bool negative = micros < 0;
  const auto mag = negative ? -micros : micros;
  const auto secs = mag / 1000000LL;
  const auto frac = mag % 1000000LL;
  char buf[48];
  std::snprintf(buf, sizeof(buf), "%s%02lld:%02lld:%02lld", negative ? "-" : "",
                static_cast<long long>(secs / 3600), static_cast<long long>((secs / 60) % 60),
                static_cast<long long>(secs % 60));
  std::string out = buf;
  if (frac != 0) {
    char fbuf[16];
    std::snprintf(fbuf, sizeof(fbuf), "%06lld", static_cast<long long>(frac));
    out += "." + trim_fraction(fbuf);
  }
  return out;
}

// Big-endian two's complement -> a decimal string at `scale`. The inverse of
// decimal_bytes_from_text, and it needs the same digit-at-a-time arithmetic because 38 digits
// does not fit any built-in integer.
std::string render_decimal_bytes(std::string_view be, std::int32_t scale) {
  if (be.empty()) return "0";
  std::vector<std::uint8_t> mag(be.size());
  const bool negative = (static_cast<std::uint8_t>(be.front()) & 0x80) != 0;
  for (std::size_t i = 0; i < be.size(); ++i) mag[i] = static_cast<std::uint8_t>(be[i]);
  if (negative) {
    for (auto& b : mag) b = static_cast<std::uint8_t>(~b);
    for (std::size_t i = mag.size(); i-- > 0;) {
      if (++mag[i] != 0) break;
    }
  }
  // base-256 limbs -> decimal digits, most significant first.
  std::vector<int> digits;
  for (const auto limb : mag) {
    int carry = limb;
    for (std::size_t i = digits.size(); i-- > 0;) {
      const int acc = digits[i] * 256 + carry;
      digits[i] = acc % 10;
      carry = acc / 10;
    }
    while (carry > 0) {
      digits.insert(digits.begin(), carry % 10);
      carry /= 10;
    }
  }
  std::string s;
  for (const auto d : digits) s.push_back(static_cast<char>('0' + d));
  if (s.empty()) s = "0";
  if (scale > 0) {
    while (static_cast<std::int32_t>(s.size()) <= scale) s.insert(s.begin(), '0');
    s.insert(s.end() - scale, '.');
  }
  // A negative zero is still zero; emitting "-0.00" would not match what a source prints.
  bool all_zero = true;
  for (const char c : s) {
    if (c >= '1' && c <= '9') {
      all_zero = false;
      break;
    }
  }
  return (negative && !all_zero) ? "-" + s : s;
}

namespace {

}  // namespace

std::expected<std::string, Error> zstd_decompress(std::string_view input,
                                                  std::size_t expected_size) {
  // The declared size comes from the file, so it is not trusted as an allocation. 256 MiB is far
  // above any page this project writes and far below anything that would exhaust memory.
  constexpr std::size_t kMaxPage = 256u << 20;
  if (expected_size > kMaxPage) {
    return std::unexpected(Error{ErrorClass::decode,
                                 "a Parquet page declares " + std::to_string(expected_size) +
                                     " uncompressed bytes, which is not plausible"});
  }
  std::string out(expected_size, '\0');
  const auto n = ZSTD_decompress(out.data(), out.size(), input.data(), input.size());
  if (ZSTD_isError(n) != 0u) {
    return std::unexpected(Error{ErrorClass::decode,
                                 std::string("zstd could not decompress a Parquet page: ") +
                                     ZSTD_getErrorName(n)});
  }
  out.resize(n);
  return out;
}

std::expected<std::vector<std::uint8_t>, Error> decode_rle_levels(std::string_view in,
                                                                  std::size_t count) {
  // Bit width 1. Two run kinds: RLE (low bit 0, a repeated value) and bit-packed (low bit 1,
  // groups of 8). The writer only emits RLE, but a file from parquet-mr uses both — and reading
  // only our own dialect would validate a private format rather than Parquet.
  std::vector<std::uint8_t> out;
  out.reserve(count);
  std::size_t at = 0;
  while (out.size() < count) {
    if (at >= in.size()) {
      return std::unexpected(Error{ErrorClass::decode,
                                   "definition levels ended after " +
                                       std::to_string(out.size()) + " of " +
                                       std::to_string(count) + " values"});
    }
    std::uint64_t header = 0;
    int shift = 0;
    bool ok = false;
    while (at < in.size()) {
      const auto byte = static_cast<std::uint8_t>(in[at++]);
      header |= static_cast<std::uint64_t>(byte & 0x7F) << shift;
      if ((byte & 0x80) == 0) {
        ok = true;
        break;
      }
      shift += 7;
      if (shift > 63) break;
    }
    if (!ok) {
      return std::unexpected(Error{ErrorClass::decode, "a level run header never terminated"});
    }
    if ((header & 1) == 0) {
      const auto run = static_cast<std::size_t>(header >> 1);
      if (at >= in.size()) {
        return std::unexpected(Error{ErrorClass::decode, "an RLE level run has no value byte"});
      }
      const auto value = static_cast<std::uint8_t>(in[at++]) & 0x01;
      for (std::size_t i = 0; i < run && out.size() < count; ++i) {
        out.push_back(static_cast<std::uint8_t>(value));
      }
    } else {
      // Bit-packed: (header >> 1) groups of 8 values, LSB first within each byte.
      const auto groups = static_cast<std::size_t>(header >> 1);
      for (std::size_t g = 0; g < groups && out.size() < count; ++g) {
        if (at >= in.size()) {
          return std::unexpected(Error{ErrorClass::decode, "a bit-packed level run is short"});
        }
        const auto byte = static_cast<std::uint8_t>(in[at++]);
        for (int b = 0; b < 8 && out.size() < count; ++b) {
          out.push_back(static_cast<std::uint8_t>((byte >> b) & 1));
        }
      }
    }
  }
  return out;
}


namespace {

// Encodings that are legal Parquet and that this reader does not decode. Named individually so
// the error says which one, because "unsupported encoding 8" sends the reader to the spec.
const char* unsupported_encoding_name(std::int32_t encoding) {
  switch (encoding) {
    case 2: return "PLAIN_DICTIONARY";
    case 3: return nullptr;  // RLE — used for definition levels, which is fine
    case 4: return "BIT_PACKED";
    case 5: return "DELTA_BINARY_PACKED";
    case 6: return "DELTA_LENGTH_BYTE_ARRAY";
    case 7: return "DELTA_BYTE_ARRAY";
    case 8: return "RLE_DICTIONARY";
    case 9: return "BYTE_STREAM_SPLIT";
    case 0: return nullptr;  // PLAIN
    default: return "an encoding this version does not know";
  }
}

// Shortest text that reads back as the same float. `render_double_value`'s round-trip check is against
// `strtod`, and a float widened to double needs more digits to satisfy that than to satisfy
// `strtof` — so a float rendered through it comes back as 3.4028234663852886e38 rather than the
// 3.4e38 the writer was handed.
}  // namespace

std::string render_float_value(float v) {
  for (int p = 1; p <= 9; ++p) {
    char cand[40];
    std::snprintf(cand, sizeof(cand), "%.*g", p, static_cast<double>(v));
    if (std::strtof(cand, nullptr) == v) return cand;
  }
  char buf[40];
  std::snprintf(buf, sizeof(buf), "%.9g", static_cast<double>(v));
  return buf;
}

namespace {

}  // namespace

std::expected<ParquetReader, Error> ParquetReader::open(std::string bytes) {
  ParquetReader reader(std::move(bytes));
  if (auto ok = reader.parse_footer(); !ok) return std::unexpected(ok.error());
  return reader;
}

std::expected<void, Error> ParquetReader::parse_footer() {
  const std::string_view all = bytes_;
  // 4 magic + 4 footer length + 4 magic is the smallest conceivable file, and a file that does
  // not carry both magics is not Parquet — saying so is more useful than a Thrift error from
  // somewhere in the middle.
  if (all.size() < 12 || all.substr(0, 4) != "PAR1" || all.substr(all.size() - 4) != "PAR1") {
    return bad_file("it does not carry the PAR1 magic at both ends");
  }
  const auto footer_len = static_cast<std::size_t>(get_le32(all, all.size() - 8));
  if (footer_len == 0 || footer_len > all.size() - 12) {
    return bad_file("its footer length of " + std::to_string(footer_len) +
                    " does not fit the file");
  }
  const auto footer = all.substr(all.size() - 8 - footer_len, footer_len);

  // Schema elements arrive flat and depth-first, the root first with its child count. This
  // reader is flat-only, so anything with children below the root is refused rather than
  // flattened — a nested column read as a flat one desynchronises from the values.
  struct Element {
    std::int32_t physical = -1;
    std::int32_t type_length = 0;
    std::int32_t repetition = kRepetitionOptional;
    std::string name;
    std::int32_t num_children = 0;
    bool has_num_children = false;
    Annotation ann;
    std::int32_t scale = 0;
    std::int32_t precision = 0;
    std::int32_t field_id = 0;
  };
  std::vector<Element> elements;

  ThriftReader r(footer);
  r.struct_begin();
  for (;;) {
    auto f = r.next_field();
    if (!f) return std::unexpected(f.error());
    if (f->type == WireType::kStop) break;
    switch (f->id) {
      case 2: {  // schema
        auto head = r.read_list_header();
        if (!head) return std::unexpected(head.error());
        if (head->elem_type != WireType::kStruct) {
          return bad_file("its schema list does not hold structs");
        }
        for (std::size_t i = 0; i < head->count; ++i) {
          Element el;
          r.struct_begin();
          for (;;) {
            auto sf = r.next_field();
            if (!sf) return std::unexpected(sf.error());
            if (sf->type == WireType::kStop) break;
            switch (sf->id) {
              case 1: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.physical = *v;
                break;
              }
              case 2: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.type_length = *v;
                break;
              }
              case 3: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.repetition = *v;
                break;
              }
              case 4: {
                auto v = r.read_binary();
                if (!v) return std::unexpected(v.error());
                el.name.assign(*v);
                break;
              }
              case 5: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.num_children = *v;
                el.has_num_children = true;
                break;
              }
              case 6: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.ann.converted = *v;
                el.ann.has_converted = true;
                break;
              }
              case 7: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.scale = *v;
                break;
              }
              case 8: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.precision = *v;
                break;
              }
              case 9: {
                auto v = r.read_i32();
                if (!v) return std::unexpected(v.error());
                el.field_id = *v;
                break;
              }
              case 10: {  // the modern LogicalType union
                if (sf->type != WireType::kStruct) {
                  if (auto ok = r.skip(sf->type); !ok) return ok;
                  break;
                }
                r.struct_begin();
                auto member = r.next_field();
                if (!member) return std::unexpected(member.error());
                if (member->type != WireType::kStop) {
                  el.ann.logical = member->id;
                  // TIME, TIMESTAMP and INTEGER carry the part that decides how to decode them
                  // INSIDE the union member, so those three are parsed rather than skipped.
                  if (member->id == 7 || member->id == 8 || member->id == 10) {
                    r.struct_begin();
                    for (;;) {
                      auto tf = r.next_field();
                      if (!tf) return std::unexpected(tf.error());
                      if (tf->type == WireType::kStop) break;
                      if (member->id == 10 && tf->id == 2) {
                        // IntType.isSigned. A boolean's value lives in its field header, so
                        // reading the type IS reading the value.
                        auto b = r.read_bool(tf->type);
                        if (!b) return std::unexpected(b.error());
                        el.ann.int_signed = *b;
                      } else if (member->id == 8 && tf->id == 1) {
                        // TimestampType.isAdjustedToUTC — the only thing that distinguishes an
                        // instant from a wall clock, and it is not in `ColumnType` because the
                        // writer emits one shape. A reader that drops it makes a naive
                        // timestamp and a `timestamptz` look like the same column, which is a
                        // difference reconciliation exists to report rather than absorb.
                        auto b = r.read_bool(tf->type);
                        if (!b) return std::unexpected(b.error());
                        el.ann.utc_adjusted = *b;
                      } else if (member->id != 10 && tf->id == 2) {
                        // TimeUnit, itself a union whose member id is the unit.
                        if (tf->type != WireType::kStruct) {
                          if (auto ok = r.skip(tf->type); !ok) return ok;
                          continue;
                        }
                        r.struct_begin();
                        auto unit = r.next_field();
                        if (!unit) return std::unexpected(unit.error());
                        if (unit->type != WireType::kStop) {
                          el.ann.time_unit = unit->id;
                          if (auto ok = r.skip(unit->type); !ok) return ok;
                          auto stop = r.next_field();
                          if (!stop) return std::unexpected(stop.error());
                        }
                        r.struct_end();
                      } else if (auto ok = r.skip(tf->type); !ok) {
                        return ok;
                      }
                    }
                    r.struct_end();
                  } else if (auto ok = r.skip(member->type); !ok) {
                    return ok;
                  }
                  // The union's own STOP.
                  auto stop = r.next_field();
                  if (!stop) return std::unexpected(stop.error());
                }
                r.struct_end();
                break;
              }
              default:
                if (auto ok = r.skip(sf->type); !ok) return ok;
                break;
            }
          }
          r.struct_end();
          elements.push_back(std::move(el));
        }
        break;
      }
      case 3: {  // num_rows
        auto v = r.read_i64();
        if (!v) return std::unexpected(v.error());
        rows_ = *v;
        break;
      }
      case 4: {  // row_groups
        auto head = r.read_list_header();
        if (!head) return std::unexpected(head.error());
        if (head->elem_type != WireType::kStruct) {
          return bad_file("its row-group list does not hold structs");
        }
        for (std::size_t g = 0; g < head->count; ++g) {
          std::vector<Chunk> chunks;
          r.struct_begin();
          for (;;) {
            auto gf = r.next_field();
            if (!gf) return std::unexpected(gf.error());
            if (gf->type == WireType::kStop) break;
            if (gf->id != 1) {
              if (auto ok = r.skip(gf->type); !ok) return ok;
              continue;
            }
            auto cols = r.read_list_header();
            if (!cols) return std::unexpected(cols.error());
            for (std::size_t c = 0; c < cols->count; ++c) {
              Chunk chunk;
              r.struct_begin();
              for (;;) {
                auto cf = r.next_field();
                if (!cf) return std::unexpected(cf.error());
                if (cf->type == WireType::kStop) break;
                if (cf->id != 3) {  // ColumnMetaData
                  if (auto ok = r.skip(cf->type); !ok) return ok;
                  continue;
                }
                r.struct_begin();
                for (;;) {
                  auto mf = r.next_field();
                  if (!mf) return std::unexpected(mf.error());
                  if (mf->type == WireType::kStop) break;
                  switch (mf->id) {
                    case 2: {  // encodings
                      auto encs = r.read_list_header();
                      if (!encs) return std::unexpected(encs.error());
                      for (std::size_t e = 0; e < encs->count; ++e) {
                        auto v = r.read_i32();
                        if (!v) return std::unexpected(v.error());
                        if (const char* name = unsupported_encoding_name(*v); name != nullptr) {
                          return bad_file(std::string("a column uses ") + name +
                                          ", and only PLAIN is decoded here. Rewriting the file "
                                          "without dictionary encoding is the remedy");
                        }
                      }
                      break;
                    }
                    case 4: {  // codec
                      auto v = r.read_i32();
                      if (!v) return std::unexpected(v.error());
                      chunk.codec = *v;
                      // Checked here rather than on first read, so a caller holding a
                      // ParquetReader has genuinely been told the file is readable.
                      if (*v != kCodecUncompressed && *v != kCodecZstd) {
                        static const char* kNames[] = {"UNCOMPRESSED", "SNAPPY", "GZIP", "LZO",
                                                       "BROTLI",       "LZ4",    "ZSTD",
                                                       "LZ4_RAW"};
                        const char* name =
                            (*v >= 0 && *v < 8) ? kNames[*v] : "an unknown codec";
                        return bad_file(std::string("a column is compressed with ") + name +
                                        ", and only uncompressed and zstd are decoded here");
                      }
                      break;
                    }
                    case 5: {  // num_values
                      auto v = r.read_i64();
                      if (!v) return std::unexpected(v.error());
                      chunk.values = *v;
                      break;
                    }
                    case 6: {
                      auto v = r.read_i64();
                      if (!v) return std::unexpected(v.error());
                      chunk.uncompressed = *v;
                      break;
                    }
                    case 7: {
                      auto v = r.read_i64();
                      if (!v) return std::unexpected(v.error());
                      chunk.compressed = *v;
                      break;
                    }
                    case 9: {  // data_page_offset
                      auto v = r.read_i64();
                      if (!v) return std::unexpected(v.error());
                      chunk.offset = *v;
                      break;
                    }
                    case 11: {  // dictionary_page_offset
                      auto v = r.read_i64();
                      if (!v) return std::unexpected(v.error());
                      // Defence in depth. Every dictionary-encoded file tested here is caught
                      // by the encodings list above (field 2, so it is read first), which makes
                      // this branch unreachable from any file we can produce — it is kept
                      // because a column whose encodings list omitted its dictionary encoding
                      // would otherwise decode indices as values.
                      if (*v > 0) {
                        return bad_file("a column carries a dictionary page, and only PLAIN is "
                                        "decoded here");
                      }
                      break;
                    }
                    default:
                      if (auto ok = r.skip(mf->type); !ok) return ok;
                      break;
                  }
                }
                r.struct_end();
              }
              r.struct_end();
              chunks.push_back(chunk);
            }
          }
          r.struct_end();
          row_groups_.push_back(std::move(chunks));
        }
        break;
      }
      default:
        if (auto ok = r.skip(f->type); !ok) return ok;
        break;
    }
  }
  r.struct_end();

  if (elements.empty()) return bad_file("its schema is empty");
  // elements[0] is the root, which carries no type. Everything after it is a leaf here, so any
  // child count below the root means a nested schema.
  for (std::size_t i = 1; i < elements.size(); ++i) {
    if (elements[i].has_num_children && elements[i].num_children != 0) {
      return bad_file("column '" + elements[i].name +
                      "' is a nested group, and only flat schemas are decoded here");
    }
    if (elements[i].repetition == 2) {  // REPEATED
      return bad_file("column '" + elements[i].name + "' is repeated, which is not flat");
    }
  }

  for (std::size_t i = 1; i < elements.size(); ++i) {
    const auto& el = elements[i];
    auto type = column_type_from(el.physical, el.ann);
    if (!type) return std::unexpected(type.error());
    ColumnSpec spec;
    spec.name = el.name;
    spec.type = *type;
    spec.precision = el.precision;
    spec.scale = el.scale;
    spec.field_id = el.field_id;
    spec.required = el.repetition == kRepetitionRequired;
    spec.utc_adjusted = el.ann.utc_adjusted;
    columns_.push_back(std::move(spec));
    layout_.push_back(Layout{.physical = el.physical, .type_length = el.type_length});
  }

  // A count taken out of the footer is not an allocation budget. Every vector below is sized from
  // one of these, so they are bounded HERE — before anything is allocated — rather than trusted.
  //
  // The cap is a constant and not derived from the file size, because it cannot be: definition
  // levels are RLE-encoded, so a page declaring a billion NULLs is a dozen legal bytes. Any reader
  // must therefore refuse a count it will not honour, and refusing is the only safe answer — a
  // reserve() from that number is an out-of-memory abort, not an error a caller can handle.
  constexpr std::int64_t kMaxRows = 100000000;
  if (rows_ < 0 || rows_ > kMaxRows) {
    return bad_file("its footer declares " + std::to_string(rows_) +
                    " rows, which is not a count this reader will allocate for");
  }
  for (const auto& group : row_groups_) {
    for (const auto& chunk : group) {
      if (chunk.values < 0 || chunk.values > rows_) {
        return bad_file("a column chunk declares " + std::to_string(chunk.values) +
                        " values in a file of " + std::to_string(rows_) + " rows");
      }
      if (chunk.offset < 0 || static_cast<std::size_t>(chunk.offset) >= bytes_.size()) {
        return bad_file("a column chunk's page offset is outside the file");
      }
    }
    if (group.size() != columns_.size()) {
      return bad_file("a row group lists " + std::to_string(group.size()) +
                      " column chunks for " + std::to_string(columns_.size()) + " columns");
    }
  }
  return {};
}

std::expected<std::vector<std::optional<std::string>>, Error> ParquetReader::read_column(
    const ColumnSpec& spec, const Layout& layout, const Chunk& chunk) {
  const std::string_view all = bytes_;
  // Deliberately not reserved from `chunk.values`: it is bounded at footer time, but growing the
  // vector as values actually arrive means a page that lies about its count costs one push_back,
  // not a pre-allocation.
  std::vector<std::optional<std::string>> out;

  auto at = static_cast<std::size_t>(chunk.offset);
  // A chunk may hold several pages — our writer emits one, but pyarrow splits at ~1 MB, and a
  // reader that assumed one page would silently return only the first page's rows.
  while (static_cast<std::int64_t>(out.size()) < chunk.values) {
    if (at >= all.size()) {
      return bad_file("column '" + spec.name + "' has a page offset past the end of the file");
    }
    ThriftReader header(all.substr(at));
    std::int32_t page_type = -1;
    std::int32_t uncompressed = 0;
    std::int32_t compressed = 0;
    std::int32_t num_values = 0;
    std::int32_t value_encoding = kEncodingPlain;
    bool have_v1 = false;
    header.struct_begin();
    for (;;) {
      auto f = header.next_field();
      if (!f) return std::unexpected(f.error());
      if (f->type == WireType::kStop) break;
      switch (f->id) {
        case 1: {
          auto v = header.read_i32();
          if (!v) return std::unexpected(v.error());
          page_type = *v;
          break;
        }
        case 2: {
          auto v = header.read_i32();
          if (!v) return std::unexpected(v.error());
          uncompressed = *v;
          break;
        }
        case 3: {
          auto v = header.read_i32();
          if (!v) return std::unexpected(v.error());
          compressed = *v;
          break;
        }
        case 5: {  // DataPageHeader (v1)
          have_v1 = true;
          header.struct_begin();
          for (;;) {
            auto df = header.next_field();
            if (!df) return std::unexpected(df.error());
            if (df->type == WireType::kStop) break;
            switch (df->id) {
              case 1: {
                auto v = header.read_i32();
                if (!v) return std::unexpected(v.error());
                num_values = *v;
                break;
              }
              case 2: {
                auto v = header.read_i32();
                if (!v) return std::unexpected(v.error());
                value_encoding = *v;
                break;
              }
              case 3: {
                auto v = header.read_i32();
                if (!v) return std::unexpected(v.error());
                // Definition levels at bit width 1 are RLE in v1. BIT_PACKED is the deprecated
                // alternative and decodes differently, so it is refused rather than assumed.
                if (*v != kEncodingRle) {
                  return bad_file("column '" + spec.name +
                                  "' encodes its definition levels with something other than "
                                  "RLE, which is not decoded here");
                }
                break;
              }
              default:
                if (auto ok = header.skip(df->type); !ok) return std::unexpected(ok.error());
                break;
            }
          }
          header.struct_end();
          break;
        }
        default:
          if (auto ok = header.skip(f->type); !ok) return std::unexpected(ok.error());
          break;
      }
    }
    header.struct_end();

    // A page cannot hold more values than the chunk has left. Checked before the level section is
    // decoded, because that decode allocates one entry per declared value and a page header is
    // free to claim two billion.
    if (num_values <= 0 ||
        static_cast<std::int64_t>(out.size()) + num_values > chunk.values) {
      return bad_file("column '" + spec.name + "' has a page declaring " +
                      std::to_string(num_values) + " values with " +
                      std::to_string(chunk.values - static_cast<std::int64_t>(out.size())) +
                      " left in the chunk");
    }
    if (page_type == 2) {
      return bad_file("column '" + spec.name +
                      "' has a dictionary page, and only PLAIN is decoded here");
    }
    if (!have_v1 || page_type != kPageTypeData) {
      return bad_file("column '" + spec.name +
                      "' uses a data page format other than v1, which is not decoded here");
    }
    if (value_encoding != kEncodingPlain) {
      const char* name = unsupported_encoding_name(value_encoding);
      return bad_file("column '" + spec.name + "' encodes its values with " +
                      (name != nullptr ? name : "a non-PLAIN encoding") +
                      ", and only PLAIN is decoded here");
    }

    const std::size_t body_at = at + header.offset();
    if (compressed < 0 || body_at + static_cast<std::size_t>(compressed) > all.size()) {
      return bad_file("column '" + spec.name + "' has a page that runs past the end of the file");
    }
    const auto raw = all.substr(body_at, static_cast<std::size_t>(compressed));
    std::string inflated;
    std::string_view body = raw;
    if (chunk.codec == kCodecZstd) {
      auto plain = zstd_decompress(raw, static_cast<std::size_t>(uncompressed));
      if (!plain) return std::unexpected(plain.error());
      inflated = std::move(*plain);
      body = inflated;
    } else if (chunk.codec != kCodecUncompressed) {
      return bad_file("column '" + spec.name + "' uses compression codec " +
                      std::to_string(chunk.codec) +
                      ", and only uncompressed and zstd are decoded here");
    }

    // Definition levels, then values — except for a required column, which carries no level
    // section at all. Reading four bytes of length there would eat the first value.
    std::vector<std::uint8_t> present;
    std::size_t vat = 0;
    if (spec.required) {
      present.assign(static_cast<std::size_t>(num_values), 1);
    } else {
      if (body.size() < 4) return bad_file("column '" + spec.name + "' has no level section");
      const auto levels_len = static_cast<std::size_t>(get_le32(body, 0));
      if (4 + levels_len > body.size()) {
        return bad_file("column '" + spec.name + "' declares a level section longer than its page");
      }
      auto levels = decode_rle_levels(body.substr(4, levels_len),
                                      static_cast<std::size_t>(num_values));
      if (!levels) return std::unexpected(levels.error());
      present = std::move(*levels);
      vat = 4 + levels_len;
    }

    std::size_t bit = 0;  // boolean values are packed, so they advance by bits not bytes
    const auto need = [&](std::size_t n) -> bool { return vat + n <= body.size(); };
    for (std::size_t i = 0; i < present.size(); ++i) {
      if (present[i] == 0) {
        out.emplace_back(std::nullopt);
        continue;
      }
      switch (layout.physical) {
        case kTypeBoolean: {
          const std::size_t byte = bit / 8;
          if (vat + byte >= body.size() + (byte == 0 ? 1 : 0) && vat + byte >= body.size()) {
            return bad_file("column '" + spec.name + "' ran out of boolean bits");
          }
          const auto packed = static_cast<std::uint8_t>(body[vat + byte]);
          const bool value = ((packed >> (bit % 8)) & 1) != 0;
          ++bit;
          out.emplace_back(value ? "t" : "f");
          break;
        }
        case kTypeInt32: {
          if (!need(4)) return bad_file("column '" + spec.name + "' ran out of int32 values");
          const auto v = static_cast<std::int32_t>(get_le32(body, vat));
          vat += 4;
          out.emplace_back(spec.type == ColumnType::date ? render_date_days(v) : render_int(v));
          break;
        }
        case kTypeInt64: {
          if (!need(8)) return bad_file("column '" + spec.name + "' ran out of int64 values");
          const auto v = static_cast<std::int64_t>(get_le64(body, vat));
          vat += 8;
          if (spec.type == ColumnType::timestamp_micros) {
            out.emplace_back(render_timestamp_micros(v));
          } else if (spec.type == ColumnType::time_micros) {
            out.emplace_back(render_time_micros(v));
          } else {
            out.emplace_back(render_int(v));
          }
          break;
        }
        case kTypeFloat: {
          if (!need(4)) return bad_file("column '" + spec.name + "' ran out of float values");
          const auto bits = get_le32(body, vat);
          vat += 4;
          float v = 0;
          std::memcpy(&v, &bits, sizeof(v));
          out.emplace_back(render_float_value(v));
          break;
        }
        case kTypeDouble: {
          if (!need(8)) return bad_file("column '" + spec.name + "' ran out of double values");
          const auto bits = get_le64(body, vat);
          vat += 8;
          double v = 0;
          std::memcpy(&v, &bits, sizeof(v));
          out.emplace_back(render_double_value(v));
          break;
        }
        case kTypeByteArray: {
          if (!need(4)) return bad_file("column '" + spec.name + "' ran out of value lengths");
          const auto len = static_cast<std::size_t>(get_le32(body, vat));
          vat += 4;
          if (!need(len)) {
            return bad_file("column '" + spec.name + "' declares a value longer than its page");
          }
          out.emplace_back(std::string(body.substr(vat, len)));
          vat += len;
          break;
        }
        case kTypeFixedLenByteArray: {
          const auto width = static_cast<std::size_t>(layout.type_length);
          if (width == 0) return bad_file("column '" + spec.name + "' declares no type_length");
          if (!need(width)) {
            return bad_file("column '" + spec.name + "' ran out of fixed-width values");
          }
          const auto raw_value = body.substr(vat, width);
          vat += width;
          out.emplace_back(spec.type == ColumnType::decimal
                               ? render_decimal_bytes(raw_value, spec.scale)
                               : std::string(raw_value));
          break;
        }
        default:
          return bad_file("column '" + spec.name + "' has physical type " +
                          std::to_string(layout.physical) + ", which is not decoded here");
      }
    }

    at = body_at + static_cast<std::size_t>(compressed);
  }
  return out;
}

std::expected<std::vector<std::vector<std::optional<std::string>>>, Error>
ParquetReader::read_row_group(std::size_t index) {
  if (index >= row_groups_.size()) {
    return bad_file("row group " + std::to_string(index) + " was asked for in a file with " +
                    std::to_string(row_groups_.size()));
  }
  const auto& group = row_groups_[index];
  std::vector<std::vector<std::optional<std::string>>> cols;
  cols.reserve(columns_.size());
  for (std::size_t c = 0; c < columns_.size(); ++c) {
    auto values = read_column(columns_[c], layout_[c], group[c]);
    if (!values) return std::unexpected(values.error());
    cols.push_back(std::move(*values));
  }
  // Every column in a row group must carry the same number of values. They can only differ if
  // a level section desynchronised from its values, which is exactly the failure that
  // otherwise reads as shifted data.
  for (std::size_t c = 1; c < cols.size(); ++c) {
    if (cols[c].size() != cols[0].size()) {
      return bad_file("columns in one row group disagree about the row count: '" +
                      columns_[0].name + "' has " + std::to_string(cols[0].size()) + ", '" +
                      columns_[c].name + "' has " + std::to_string(cols[c].size()));
    }
  }
  std::vector<std::vector<std::optional<std::string>>> rows;
  for (std::size_t i = 0; i < (cols.empty() ? 0 : cols[0].size()); ++i) {
    std::vector<std::optional<std::string>> row;
    row.reserve(cols.size());
    for (const auto& col : cols) row.push_back(col[i]);
    rows.push_back(std::move(row));
  }
  return rows;
}

std::expected<std::vector<std::vector<std::optional<std::string>>>, Error>
ParquetReader::read_all() {
  std::vector<std::vector<std::optional<std::string>>> rows;
  for (std::size_t g = 0; g < row_groups_.size(); ++g) {
    auto group = read_row_group(g);
    if (!group) return std::unexpected(group.error());
    rows.insert(rows.end(), std::make_move_iterator(group->begin()),
                std::make_move_iterator(group->end()));
  }
  // The whole-file check stays here rather than moving down: one row group's count is not
  // knowable from the footer's total, so only the caller that read every group can make it.
  if (static_cast<std::int64_t>(rows.size()) != rows_) {
    return bad_file("its footer declares " + std::to_string(rows_) + " rows but the pages hold " +
                    std::to_string(rows.size()));
  }
  return rows;
}

}  // namespace lb::format
