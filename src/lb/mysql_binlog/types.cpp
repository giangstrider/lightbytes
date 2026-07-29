#include "lb/mysql_binlog/types.hpp"

#include <cmath>
#include <ctime>
#include <cstdio>
#include <cstring>

namespace lb::mysql_binlog {
namespace {

enum MysqlType : std::uint8_t {
  kDecimal = 0, kTiny = 1, kShort = 2, kLong = 3, kFloat = 4, kDouble = 5, kNull = 6,
  kTimestamp = 7, kLongLong = 8, kInt24 = 9, kDate = 10, kTime = 11, kDatetime = 12,
  kYear = 13, kVarchar = 15, kBit = 16, kTimestamp2 = 17, kDatetime2 = 18, kTime2 = 19,
  kJson = 245, kNewDecimal = 246, kEnum = 247, kSet = 248, kTinyBlob = 249,
  kMediumBlob = 250, kLongBlob = 251, kBlob = 252, kVarString = 253, kString = 254,
  kGeometry = 255,
};

std::unexpected<Error> truncated(const char* what) {
  return std::unexpected(
      Error{ErrorClass::decode, std::string("truncated binlog value: ") + what});
}

bool have(std::span<const std::byte> data, std::size_t offset, std::size_t n) {
  return offset + n <= data.size();
}

std::uint64_t load_le(std::span<const std::byte> data, std::size_t offset, std::size_t n) {
  std::uint64_t v = 0;
  for (std::size_t i = 0; i < n; ++i) {
    v |= std::to_integer<std::uint64_t>(data[offset + i]) << (8 * i);
  }
  return v;
}

// Big-endian, which several temporal types and NEWDECIMAL use even though the rest
// of the protocol is little-endian.
std::uint64_t load_be(std::span<const std::byte> data, std::size_t offset, std::size_t n) {
  std::uint64_t v = 0;
  for (std::size_t i = 0; i < n; ++i) {
    v = (v << 8) | std::to_integer<std::uint64_t>(data[offset + i]);
  }
  return v;
}

// Sign-extends an n-byte value.
std::int64_t sign_extend(std::uint64_t v, std::size_t bytes) {
  const auto bits = bytes * 8;
  if (bits >= 64) return static_cast<std::int64_t>(v);
  const std::uint64_t sign_bit = 1ULL << (bits - 1);
  if ((v & sign_bit) != 0) v |= ~((1ULL << bits) - 1);
  return static_cast<std::int64_t>(v);
}

std::string integer_text(std::span<const std::byte> data, std::size_t& offset, std::size_t bytes,
                         bool is_unsigned) {
  const auto raw = load_le(data, offset, bytes);
  offset += bytes;
  if (is_unsigned) return std::to_string(raw);
  return std::to_string(sign_extend(raw, bytes));
}

// Shortest representation that round-trips, rendered the way MySQL prints it.
//
// `single` matters: a FLOAT widened to double and printed at double precision comes
// out as 3.3999999521443642e38 where the server says 3.4e38 — the extra digits are the
// double's exact view of a value that only ever had single precision. And MySQL writes
// no '+' in the exponent.
std::string float_text(double value, bool single) {
  if (std::isnan(value)) return "NaN";
  if (std::isinf(value)) return value > 0 ? "Inf" : "-Inf";
  char buf[64];
  const int limit = single ? 9 : 17;
  for (int precision = 1; precision <= limit; ++precision) {
    std::snprintf(buf, sizeof(buf), "%.*g", precision, value);
    if (single) {
      float back = 0;
      std::sscanf(buf, "%f", &back);
      if (static_cast<double>(back) == value) break;
    } else {
      double back = 0;
      std::sscanf(buf, "%lf", &back);
      if (back == value) break;
    }
  }
  std::string out(buf);
  const auto e = out.find_first_of("eE");
  if (e != std::string::npos && e + 1 < out.size() && out[e + 1] == '+') {
    out.erase(e + 1, 1);
  }
  return out;
}

// NEWDECIMAL: packed binary-coded decimal, nine digits per four bytes, big-endian,
// with the sign carried in the top bit of the first byte (inverted when negative).
std::expected<std::string, Error> decode_newdecimal(std::span<const std::byte> data,
                                                    std::size_t& offset,
                                                    std::uint16_t metadata) {
  const int precision = (metadata >> 8) & 0xFF;
  const int scale = metadata & 0xFF;
  const int integer_digits = precision - scale;

  constexpr int kDigitsPerWord = 9;
  // Bytes needed for a partial group of digits.
  static const int kBytesForDigits[] = {0, 1, 1, 2, 2, 3, 3, 4, 4, 4};

  const int int_words = integer_digits / kDigitsPerWord;
  const int int_partial = integer_digits % kDigitsPerWord;
  const int frac_words = scale / kDigitsPerWord;
  const int frac_partial = scale % kDigitsPerWord;
  const std::size_t total = static_cast<std::size_t>(int_words * 4 + kBytesForDigits[int_partial] +
                                                     frac_words * 4 + kBytesForDigits[frac_partial]);
  if (!have(data, offset, total)) return truncated("NEWDECIMAL");

  // Copy so the sign bit can be normalised without touching the caller's buffer.
  std::string buf(reinterpret_cast<const char*>(data.data()) + offset, total);
  offset += total;
  const bool negative = (static_cast<unsigned char>(buf[0]) & 0x80) == 0;
  buf[0] = static_cast<char>(static_cast<unsigned char>(buf[0]) ^ 0x80);
  if (negative) {
    // A negative value is stored as the ones' complement.
    for (auto& c : buf) c = static_cast<char>(~static_cast<unsigned char>(c));
  }

  const auto span = std::span<const std::byte>(reinterpret_cast<const std::byte*>(buf.data()),
                                               buf.size());
  std::string integer_part;
  std::size_t p = 0;
  if (int_partial > 0) {
    const auto bytes = static_cast<std::size_t>(kBytesForDigits[int_partial]);
    integer_part += std::to_string(load_be(span, p, bytes));
    p += bytes;
  }
  for (int i = 0; i < int_words; ++i) {
    const auto word = load_be(span, p, 4);
    p += 4;
    char nine[16];
    // Every word after the first is zero-padded to nine digits, or 1.000000001 would
    // come out as 1.11.
    std::snprintf(nine, sizeof(nine), integer_part.empty() ? "%llu" : "%09llu",
                  static_cast<unsigned long long>(word));
    integer_part += nine;
  }
  // Words after the first are zero-padded to nine digits, which leaves the whole
  // integer part padded to the column's precision — DECIMAL(12,2) rendered -12.34 as
  // -0000000012.34. Strip back to significant digits, keeping one.
  {
    std::size_t first = integer_part.find_first_not_of('0');
    integer_part = first == std::string::npos ? "0" : integer_part.substr(first);
  }
  if (integer_part.empty()) integer_part = "0";

  std::string frac_part;
  for (int i = 0; i < frac_words; ++i) {
    const auto word = load_be(span, p, 4);
    p += 4;
    char nine[16];
    std::snprintf(nine, sizeof(nine), "%09llu", static_cast<unsigned long long>(word));
    frac_part += nine;
  }
  if (frac_partial > 0) {
    const auto bytes = static_cast<std::size_t>(kBytesForDigits[frac_partial]);
    const auto word = load_be(span, p, bytes);
    char partial[16];
    std::snprintf(partial, sizeof(partial), "%0*llu", frac_partial,
                  static_cast<unsigned long long>(word));
    frac_part += partial;
  }

  std::string out;
  if (negative) out.push_back('-');
  out += integer_part;
  if (scale > 0) {
    out.push_back('.');
    frac_part.resize(static_cast<std::size_t>(scale), '0');
    out += frac_part;
  }
  return out;
}

std::string two(int v) {
  char b[8];
  std::snprintf(b, sizeof(b), "%02d", v);
  return b;
}

// The fractional-seconds tail shared by TIME2/DATETIME2/TIMESTAMP2: big-endian, one
// byte per two digits of precision.
std::expected<std::string, Error> read_fraction(std::span<const std::byte> data,
                                                std::size_t& offset, int fsp) {
  if (fsp <= 0) return std::string{};
  const std::size_t bytes = static_cast<std::size_t>((fsp + 1) / 2);
  if (!have(data, offset, bytes)) return truncated("fractional seconds");
  auto value = load_be(data, offset, bytes);
  offset += bytes;
  // Stored left-aligned within its digits, so an odd precision has a spare digit.
  if (fsp % 2 == 1) value /= 10;
  char buf[16];
  std::snprintf(buf, sizeof(buf), ".%0*llu", fsp, static_cast<unsigned long long>(value));
  return std::string(buf);
}

std::expected<std::string, Error> decode_datetime2(std::span<const std::byte> data,
                                                   std::size_t& offset, int fsp) {
  if (!have(data, offset, 5)) return truncated("DATETIME2");
  // 5 bytes big-endian, biased: 1 bit sign, 17 bits year*13+month, 5 day, 5 hour,
  // 6 minute, 6 second.
  const auto packed = load_be(data, offset, 5) - 0x8000000000ULL;
  offset += 5;
  // 40 bits: sign, then year*13+month (17), day (5), hour (5), minute (6), second (6).
  // The split is ymd = packed >> 17 and hms = packed & 0x1FFFF — shifting by 22 and
  // masking 21 bits, as this did at first, produces a plausible date in the wrong
  // century with an hour above 24.
  const auto ymd = packed >> 17;
  const auto hms = packed & 0x1FFFF;
  const auto year_month = ymd >> 5;
  const int year = static_cast<int>(year_month / 13);
  const int month = static_cast<int>(year_month % 13);
  const int day = static_cast<int>(ymd & 0x1F);
  const int hour = static_cast<int>((hms >> 12) & 0x1F);
  const int minute = static_cast<int>((hms >> 6) & 0x3F);
  const int second = static_cast<int>(hms & 0x3F);
  auto fraction = read_fraction(data, offset, fsp);
  if (!fraction) return std::unexpected(fraction.error());
  char date[32];
  std::snprintf(date, sizeof(date), "%04d-%02d-%02d %02d:%02d:%02d", year, month, day, hour,
                minute, second);
  return std::string(date) + *fraction;
}

std::expected<std::string, Error> decode_timestamp2(std::span<const std::byte> data,
                                                    std::size_t& offset, int fsp) {
  if (!have(data, offset, 4)) return truncated("TIMESTAMP2");
  const std::time_t seconds = static_cast<std::time_t>(load_be(data, offset, 4));
  offset += 4;
  auto fraction = read_fraction(data, offset, fsp);
  if (!fraction) return std::unexpected(fraction.error());
  // A TIMESTAMP is stored as UTC seconds; rendering it in UTC is what makes the
  // value unambiguous. The session time zone is deliberately not applied — it would
  // make the same row decode differently depending on who read it.
  std::tm tm{};
  gmtime_r(&seconds, &tm);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm);
  return std::string(buf) + *fraction;
}

std::expected<std::string, Error> decode_time2(std::span<const std::byte> data,
                                               std::size_t& offset, int fsp) {
  if (!have(data, offset, 3)) return truncated("TIME2");
  // A negative TIME is stored as the complement of the WHOLE value, fraction
  // included. Reading the integer part and the fraction independently gives
  // -12:34:57.178 for -12:34:56.78 — the borrow between them is lost.
  std::int64_t intpart = static_cast<std::int64_t>(load_be(data, offset, 3)) - 0x800000;
  offset += 3;

  const std::size_t frac_bytes = fsp <= 0 ? 0 : static_cast<std::size_t>((fsp + 1) / 2);
  std::int64_t frac = 0;
  if (frac_bytes > 0) {
    if (!have(data, offset, frac_bytes)) return truncated("TIME2 fraction");
    frac = static_cast<std::int64_t>(load_be(data, offset, frac_bytes));
    offset += frac_bytes;
    // The fraction is signed within its own width, and when the whole value is
    // negative it carries a borrow into the integer part.
    if (intpart < 0 && frac != 0) {
      ++intpart;
      frac -= static_cast<std::int64_t>(1) << (8 * frac_bytes);
    }
  }

  const bool negative = intpart < 0 || (intpart == 0 && frac < 0);
  std::uint64_t magnitude = static_cast<std::uint64_t>(intpart < 0 ? -intpart : intpart);
  std::uint64_t frac_magnitude = static_cast<std::uint64_t>(frac < 0 ? -frac : frac);
  const int hour = static_cast<int>((magnitude >> 12) & 0x3FF);
  const int minute = static_cast<int>((magnitude >> 6) & 0x3F);
  const int second = static_cast<int>(magnitude & 0x3F);

  std::string out;
  if (negative) out.push_back('-');
  out += two(hour) + ":" + two(minute) + ":" + two(second);
  if (fsp > 0) {
    // Left-aligned within its digits, so an odd precision has one spare digit.
    if (fsp % 2 == 1) frac_magnitude /= 10;
    char buf[16];
    std::snprintf(buf, sizeof(buf), ".%0*llu", fsp,
                  static_cast<unsigned long long>(frac_magnitude));
    out += buf;
  }
  return out;
}

std::expected<std::string, Error> decode_date(std::span<const std::byte> data,
                                              std::size_t& offset) {
  if (!have(data, offset, 3)) return truncated("DATE");
  const auto packed = load_le(data, offset, 3);
  offset += 3;
  const int day = static_cast<int>(packed & 0x1F);
  const int month = static_cast<int>((packed >> 5) & 0x0F);
  const int year = static_cast<int>(packed >> 9);
  char buf[16];
  std::snprintf(buf, sizeof(buf), "%04d-%02d-%02d", year, month, day);
  return std::string(buf);
}

// Length-prefixed strings and blobs. The prefix width comes from the metadata.
std::expected<std::string, Error> decode_bytes(std::span<const std::byte> data,
                                               std::size_t& offset, std::size_t prefix_bytes) {
  if (!have(data, offset, prefix_bytes)) return truncated("string length");
  const auto length = static_cast<std::size_t>(load_le(data, offset, prefix_bytes));
  offset += prefix_bytes;
  if (!have(data, offset, length)) return truncated("string body");
  std::string out(reinterpret_cast<const char*>(data.data()) + offset, length);
  offset += length;
  return out;
}

}  // namespace

std::string_view type_name(std::uint8_t type) {
  switch (type) {
    case kDecimal: return "DECIMAL";
    case kTiny: return "TINYINT";
    case kShort: return "SMALLINT";
    case kLong: return "INT";
    case kFloat: return "FLOAT";
    case kDouble: return "DOUBLE";
    case kNull: return "NULL";
    case kTimestamp: case kTimestamp2: return "TIMESTAMP";
    case kLongLong: return "BIGINT";
    case kInt24: return "MEDIUMINT";
    case kDate: return "DATE";
    case kTime: case kTime2: return "TIME";
    case kDatetime: case kDatetime2: return "DATETIME";
    case kYear: return "YEAR";
    case kVarchar: case kVarString: return "VARCHAR";
    case kBit: return "BIT";
    case kJson: return "JSON";
    case kNewDecimal: return "DECIMAL";
    case kEnum: return "ENUM";
    case kSet: return "SET";
    case kTinyBlob: return "TINYBLOB";
    case kMediumBlob: return "MEDIUMBLOB";
    case kLongBlob: return "LONGBLOB";
    case kBlob: return "BLOB/TEXT";
    case kString: return "CHAR";
    case kGeometry: return "GEOMETRY";
    default: return "UNKNOWN";
  }
}

bool is_decodable(std::uint8_t type) {
  switch (type) {
    case kTiny: case kShort: case kInt24: case kLong: case kLongLong:
    case kFloat: case kDouble: case kNewDecimal:
    case kDate: case kDatetime2: case kTimestamp2: case kTime2: case kYear:
    case kVarchar: case kVarString: case kString:
    case kTinyBlob: case kMediumBlob: case kLongBlob: case kBlob:
      return true;
    // Deliberately not decoded yet, and refused rather than guessed:
    //   JSON      — MySQL's binary JSON format, a decoder in its own right;
    //   GEOMETRY  — WKB, and no sink in scope has a spatial type;
    //   BIT/SET/ENUM — need the value lists from the optional metadata to render as
    //                  text rather than as an index, which would be wrong-but-plausible;
    //   DECIMAL, DATETIME, TIMESTAMP, TIME (the unsuffixed codes) — pre-5.6 layouts
    //                  that MySQL 8 does not write.
    default:
      return false;
  }
}

std::expected<std::string, Error> decode_value(std::span<const std::byte> data,
                                               std::size_t& offset, std::uint8_t type,
                                               std::uint16_t metadata, bool is_unsigned) {
  switch (type) {
    case kTiny:
      if (!have(data, offset, 1)) return truncated("TINYINT");
      return integer_text(data, offset, 1, is_unsigned);
    case kShort:
      if (!have(data, offset, 2)) return truncated("SMALLINT");
      return integer_text(data, offset, 2, is_unsigned);
    case kInt24:
      if (!have(data, offset, 3)) return truncated("MEDIUMINT");
      return integer_text(data, offset, 3, is_unsigned);
    case kLong:
      if (!have(data, offset, 4)) return truncated("INT");
      return integer_text(data, offset, 4, is_unsigned);
    case kLongLong:
      if (!have(data, offset, 8)) return truncated("BIGINT");
      return integer_text(data, offset, 8, is_unsigned);
    case kYear: {
      if (!have(data, offset, 1)) return truncated("YEAR");
      const auto raw = std::to_integer<std::uint8_t>(data[offset++]);
      // Stored biased by 1900, and zero means the zero year rather than 1900.
      return raw == 0 ? std::string("0000") : std::to_string(1900 + raw);
    }
    case kFloat: {
      if (!have(data, offset, 4)) return truncated("FLOAT");
      float value = 0;
      std::memcpy(&value, data.data() + offset, 4);
      offset += 4;
      return float_text(static_cast<double>(value), /*single=*/true);
    }
    case kDouble: {
      if (!have(data, offset, 8)) return truncated("DOUBLE");
      double value = 0;
      std::memcpy(&value, data.data() + offset, 8);
      offset += 8;
      return float_text(value, /*single=*/false);
    }
    case kNewDecimal: return decode_newdecimal(data, offset, metadata);
    case kDate: return decode_date(data, offset);
    case kDatetime2: return decode_datetime2(data, offset, metadata);
    case kTimestamp2: return decode_timestamp2(data, offset, metadata);
    case kTime2: return decode_time2(data, offset, metadata);
    case kVarchar:
    case kVarString:
      // The metadata is the declared byte length; the prefix is one byte when that
      // fits in 255 and two otherwise.
      return decode_bytes(data, offset, metadata < 256 ? 1 : 2);
    case kString: {
      // STRING packs the real type and length into two metadata bytes, and a long
      // CHAR borrows bits from the type byte.
      const auto real_type = static_cast<std::uint8_t>(metadata >> 8);
      auto length = static_cast<std::size_t>(metadata & 0xFF);
      if (real_type >= 1) {
        length |= static_cast<std::size_t>((real_type & 0x30) ^ 0x30) << 4;
      }
      return decode_bytes(data, offset, length < 256 ? 1 : 2);
    }
    case kTinyBlob:
    case kMediumBlob:
    case kLongBlob:
    case kBlob:
      // The metadata is the number of length bytes: 1 for TINY, 2 for BLOB/TEXT,
      // 3 for MEDIUM, 4 for LONG.
      return decode_bytes(data, offset, metadata == 0 ? 1 : metadata);
    default:
      return std::unexpected(Error{
          ErrorClass::data_quality,
          "column type " + std::string(type_name(type)) + " (code " + std::to_string(type) +
              ") is not decoded by this source yet, so its value cannot be replicated. "
              "Exclude the column with [tables.columns], or use a supported type."});
  }
}

}  // namespace lb::mysql_binlog
