#include "lb/recon/native_types.hpp"

#include <cstdint>
#include <cstdlib>
#include <string>

namespace lb::recon {
namespace {

using K = LogicalKind;

bool has(std::string_view haystack, std::string_view needle) {
  return haystack.find(needle) != std::string_view::npos;
}

// The arguments inside the outermost parentheses, un-split: "12, 2" from
// "Decimal(12, 2)". Empty when there are none.
std::string_view args_of(std::string_view type) {
  const auto open = type.find('(');
  if (open == std::string_view::npos || type.back() != ')') return {};
  return type.substr(open + 1, type.size() - open - 2);
}

std::string_view base_of(std::string_view type) {
  const auto open = type.find('(');
  return open == std::string_view::npos ? type : type.substr(0, open);
}

std::int32_t nth_int(std::string_view args, int index) {
  int at = 0;
  std::size_t pos = 0;
  while (pos <= args.size()) {
    const auto comma = args.find(',', pos);
    const auto piece = args.substr(pos, comma == std::string_view::npos ? std::string_view::npos
                                                                        : comma - pos);
    if (at == index) {
      const std::string s(piece);
      return static_cast<std::int32_t>(std::strtol(s.c_str(), nullptr, 10));
    }
    if (comma == std::string_view::npos) break;
    pos = comma + 1;
    ++at;
  }
  return 0;
}

}  // namespace

LogicalType logical_from_mysql(std::string_view t, std::string_view column_type,
                               std::int32_t precision, std::int32_t scale,
                               std::int32_t datetime_precision, std::int64_t char_length) {
  const bool uns = has(column_type, "unsigned");
  const auto chars = static_cast<std::int32_t>(char_length > 0x7fffffff ? 0 : char_length);

  if (t == "tinyint") return {K::int16, 0, 0};
  if (t == "smallint") return {uns ? K::int32 : K::int16, 0, 0};
  if (t == "mediumint") return {K::int32, 0, 0};
  if (t == "int" || t == "integer") return {uns ? K::int64 : K::int32, 0, 0};
  // BIGINT UNSIGNED tops out at 18446744073709551615, which int64 cannot hold.
  if (t == "bigint") return uns ? LogicalType{K::decimal, 20, 0} : LogicalType{K::int64, 0, 0};
  if (t == "year") return {K::int16, 0, 0};
  if (t == "bit") return {K::source_native, 0, 0};

  if (t == "float") return {K::float32, 0, 0};
  if (t == "double" || t == "real") return {K::float64, 0, 0};
  if (t == "decimal" || t == "numeric") return {K::decimal, precision, scale};

  if (t == "date") return {K::date, 0, 0};
  if (t == "datetime") return {K::timestamp, datetime_precision, 0};
  // A MySQL TIMESTAMP is stored as UTC seconds — an instant, not a wall clock.
  if (t == "timestamp") return {K::timestamptz, datetime_precision, 0};
  // NOT K::time. MySQL's TIME is a signed duration spanning -838:59:59 to
  // 838:59:59; Postgres `time` rejects both the sign and anything past 24 hours.
  if (t == "time") return {K::interval, datetime_precision, 0};

  if (t == "char" || t == "varchar") return {K::string, chars, 0};
  if (t == "tinytext" || t == "text" || t == "mediumtext" || t == "longtext") {
    return {K::string, 0, 0};
  }
  // Deliberately `binary` and not `string`, which is what the CDC path answers.
  //
  // TEXT and BLOB share one binlog type code, so the decoder cannot tell them
  // apart and renders both as text; information_schema can. Recon describes the
  // table, not our pipeline, so it reports the truth — and a BLOB arriving in a
  // text destination column then shows up as a `representational` finding, which
  // is exactly right, because that is what the pipeline really does to it.
  if (t == "binary" || t == "varbinary" || t == "tinyblob" || t == "blob" ||
      t == "mediumblob" || t == "longblob") {
    return {K::binary, 0, 0};
  }
  if (t == "json") return {K::json, 0, 0};
  // ENUM and SET arrive as their text label.
  if (t == "enum" || t == "set") return {K::string, 0, 0};

  return {K::source_native, 0, 0};
}

LogicalType logical_from_clickhouse(std::string_view type, bool& nullable) {
  // Unwrap the modifiers. Nullable is the only one that changes nullability;
  // LowCardinality is purely a storage decision.
  for (bool unwrapped = true; unwrapped;) {
    unwrapped = false;
    if (type.starts_with("Nullable(") && type.back() == ')') {
      nullable = true;
      type = args_of(type);
      unwrapped = true;
    } else if (type.starts_with("LowCardinality(") && type.back() == ')') {
      type = args_of(type);
      unwrapped = true;
    }
  }

  const auto base = base_of(type);
  const auto args = args_of(type);

  if (base == "String") return {K::string, 0, 0};
  if (base == "FixedString") return {K::string, nth_int(args, 0), 0};
  if (base == "Bool" || base == "Boolean") return {K::boolean, 0, 0};

  if (base == "Int8" || base == "UInt8" || base == "Int16") return {K::int16, 0, 0};
  if (base == "UInt16" || base == "Int32") return {K::int32, 0, 0};
  if (base == "UInt32" || base == "Int64") return {K::int64, 0, 0};
  // UInt64 exceeds int64; Int128 and up exceed anything portable.
  if (base == "UInt64") return {K::decimal, 20, 0};
  if (base == "Int128" || base == "UInt128" || base == "Int256" || base == "UInt256") {
    return {K::decimal, 0, 0};
  }

  if (base == "Float32") return {K::float32, 0, 0};
  if (base == "Float64") return {K::float64, 0, 0};

  if (base == "Decimal") return {K::decimal, nth_int(args, 0), nth_int(args, 1)};
  // Decimal32(S) and friends carry only the scale; the precision is implied by
  // the width — 9, 18, 38, 76 digits respectively.
  if (base == "Decimal32") return {K::decimal, 9, nth_int(args, 0)};
  if (base == "Decimal64") return {K::decimal, 18, nth_int(args, 0)};
  if (base == "Decimal128") return {K::decimal, 38, nth_int(args, 0)};
  if (base == "Decimal256") return {K::decimal, 76, nth_int(args, 0)};

  if (base == "Date" || base == "Date32") return {K::date, 0, 0};
  // Both are instants: DateTime is UTC seconds, DateTime64 UTC ticks. The
  // optional timezone argument is a display property, not storage.
  if (base == "DateTime") return {K::timestamptz, 0, 0};
  if (base == "DateTime64") return {K::timestamptz, nth_int(args, 0), 0};

  if (base == "UUID") return {K::uuid, 0, 0};
  if (base == "JSON" || base == "Object") return {K::json, 0, 0};

  // Array, Map, Tuple, Enum8/16, IPv4/6, Nested, AggregateFunction, …
  return {K::source_native, 0, 0};
}

}  // namespace lb::recon
