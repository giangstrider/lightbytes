#include "lb/source/pg_types.hpp"

namespace lb::source {
namespace {

// Built-in OIDs, from the server's own pg_type.dat. Stable across versions and
// installations, which is the whole reason only built-ins are listed.
enum : std::uint32_t {
  kBool = 16,
  kBytea = 17,
  kChar = 18,
  kName = 19,
  kInt8 = 20,
  kInt2 = 21,
  kInt4 = 23,
  kText = 25,
  kOid = 26,
  kJson = 114,
  kXml = 142,
  kFloat4 = 700,
  kFloat8 = 701,
  kBpchar = 1042,
  kVarchar = 1043,
  kDate = 1082,
  kTime = 1083,
  kTimestamp = 1114,
  kTimestamptz = 1184,
  kInterval = 1186,
  kTimetz = 1266,
  kNumeric = 1700,
  kUuid = 2950,
  kJsonb = 3802,
};

// numeric's typmod packs precision and scale; -1 means unconstrained.
LogicalType numeric_type(std::int32_t typmod) {
  if (typmod < 0) return {LogicalKind::decimal, 0, 0};
  const std::int32_t packed = typmod - 4;  // VARHDRSZ
  return {LogicalKind::decimal, (packed >> 16) & 0xFFFF, packed & 0xFFFF};
}

// varchar/bpchar typmod is the declared length plus the header; -1 is unbounded.
LogicalType string_type(std::int32_t typmod) {
  return {LogicalKind::string, typmod < 0 ? 0 : typmod - 4, 0};
}

}  // namespace

LogicalType logical_type_from_pg(std::uint32_t type_oid, std::int32_t typmod) {
  switch (type_oid) {
    case kBool: return {LogicalKind::boolean, 0, 0};
    case kInt2: return {LogicalKind::int16, 0, 0};
    case kInt4: return {LogicalKind::int32, 0, 0};
    case kInt8:
    case kOid: return {LogicalKind::int64, 0, 0};
    case kFloat4: return {LogicalKind::float32, 0, 0};
    case kFloat8: return {LogicalKind::float64, 0, 0};
    case kNumeric: return numeric_type(typmod);
    case kBpchar:
    case kVarchar: return string_type(typmod);
    case kText:
    case kName:
    case kChar:
    // XML is text-shaped everywhere; no sink in scope has a distinct XML type.
    case kXml: return {LogicalKind::string, 0, 0};
    case kBytea: return {LogicalKind::binary, 0, 0};
    case kDate: return {LogicalKind::date, 0, 0};
    case kTime: return {LogicalKind::time, 0, 0};
    case kTimestamp: return {LogicalKind::timestamp, 0, 0};
    case kTimestamptz: return {LogicalKind::timestamptz, 0, 0};
    case kInterval: return {LogicalKind::interval, 0, 0};
    case kUuid: return {LogicalKind::uuid, 0, 0};
    case kJson:
    case kJsonb: return {LogicalKind::json, 0, 0};
    // `timetz` has no portable counterpart: rendering it as `time` would drop
    // the zone offset, so it travels as text like anything else unmapped.
    case kTimetz: return {LogicalKind::source_native, 0, 0};
    // Arrays, ranges, enums, domains, composites and every extension type land
    // here. They are not unsupported — they travel as text and a sink renders
    // them in its widest text type — they are merely not portably typed.
    default: return {LogicalKind::source_native, 0, 0};
  }
}

}  // namespace lb::source
