// Catalog type names -> the portable logical type.
//
// The CDC paths map from what their protocols carry — a Postgres type OID, a
// MySQL binlog type code. Reconciliation reads a catalog instead, so it gets
// names, and in one case the catalog knows more than the wire does. Both of
// those differences are pinned here.

#include "lb/recon/native_types.hpp"

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::LogicalType;
using lb::recon::logical_from_clickhouse;
using lb::recon::logical_from_mysql;

LogicalType my(std::string_view data_type, std::string_view column_type = "",
               std::int32_t precision = 0, std::int32_t scale = 0, std::int32_t dtp = 0,
               std::int64_t chars = 0) {
  return logical_from_mysql(data_type, column_type.empty() ? data_type : column_type, precision,
                            scale, dtp, chars);
}

LogicalType ch(std::string_view type) {
  bool nullable = false;
  return logical_from_clickhouse(type, nullable);
}

bool ch_nullable(std::string_view type) {
  bool nullable = false;
  (void)logical_from_clickhouse(type, nullable);
  return nullable;
}

}  // namespace

// --- MySQL -------------------------------------------------------------------

LB_TEST(mysql_unsigned_changes_the_answer) {
  // BIGINT UNSIGNED tops out at 18446744073709551615, which int64 cannot hold —
  // the same reason the snapshot's destination_type has to see COLUMN_TYPE and
  // not just DATA_TYPE.
  LB_CHECK(my("bigint").kind == LogicalKind::int64);
  LB_CHECK(my("bigint", "bigint unsigned").kind == LogicalKind::decimal);
  LB_CHECK(my("int").kind == LogicalKind::int32);
  LB_CHECK(my("int", "int unsigned").kind == LogicalKind::int64);
  LB_CHECK(my("smallint", "smallint unsigned").kind == LogicalKind::int32);
}

LB_TEST(mysql_fractional_seconds_come_from_datetime_precision) {
  // information_schema reports NUMERIC_SCALE as NULL for every temporal column
  // and carries the fsp in DATETIME_PRECISION. Reading it from `scale` silently
  // gives 0, which already cost the snapshot path one bug: it copied every
  // DATETIME(3) as whole seconds while CDC rendered it correctly.
  const auto dt3 = my("datetime", "datetime(3)", 0, 0, 3);
  LB_CHECK(dt3.kind == LogicalKind::timestamp);
  LB_CHECK(dt3.precision == 3);
  // Same column read the wrong way round: scale is 0 here, and if the mapping
  // used it the precision would come out 0.
  const auto wrong = my("datetime", "datetime(3)", 0, 0, 0);
  LB_CHECK(wrong.precision == 0);
}

LB_TEST(mysql_timestamp_is_an_instant_and_datetime_is_not) {
  // A MySQL TIMESTAMP is stored as UTC seconds; a DATETIME is a wall clock.
  LB_CHECK(my("timestamp").kind == LogicalKind::timestamptz);
  LB_CHECK(my("datetime").kind == LogicalKind::timestamp);
}

LB_TEST(mysql_time_is_a_duration) {
  // -838:59:59 to 838:59:59. Postgres `time` rejects both the sign and anything
  // past 24 hours, so this must not map to LogicalKind::time.
  LB_CHECK(my("time").kind == LogicalKind::interval);
}

LB_TEST(mysql_blob_and_text_are_distinguished_here_even_though_cdc_cannot) {
  // They share one binlog type code, so the decoder renders both as text. The
  // catalog can tell them apart, and recon reports what the table declares — a
  // BLOB landing in a text destination column is then a real finding rather than
  // something the mapping hides.
  LB_CHECK(my("blob").kind == LogicalKind::binary);
  LB_CHECK(my("longblob").kind == LogicalKind::binary);
  LB_CHECK(my("text").kind == LogicalKind::string);
  LB_CHECK(my("longtext").kind == LogicalKind::string);
}

LB_TEST(mysql_char_length_becomes_the_string_bound) {
  const auto v = my("varchar", "varchar(50)", 0, 0, 0, 50);
  LB_CHECK(v.kind == LogicalKind::string);
  LB_CHECK(v.precision == 50);
}

LB_TEST(mysql_decimal_carries_precision_and_scale) {
  const auto d = my("decimal", "decimal(12,2)", 12, 2);
  LB_CHECK(d.kind == LogicalKind::decimal);
  LB_CHECK(d.precision == 12);
  LB_CHECK(d.scale == 2);
}

LB_TEST(mysql_unknown_types_are_source_native) {
  LB_CHECK(my("geometry").kind == LogicalKind::source_native);
  LB_CHECK(my("bit", "bit(8)").kind == LogicalKind::source_native);
}

// --- ClickHouse ---------------------------------------------------------------

LB_TEST(clickhouse_unwraps_nullable_and_lowcardinality) {
  LB_CHECK(ch("Nullable(String)").kind == LogicalKind::string);
  LB_CHECK(ch_nullable("Nullable(String)"));
  LB_CHECK(!ch_nullable("String"));
  // LowCardinality is a storage decision and says nothing about nullability.
  LB_CHECK(ch("LowCardinality(String)").kind == LogicalKind::string);
  LB_CHECK(!ch_nullable("LowCardinality(String)"));
  // Both, in the order ClickHouse actually prints them.
  LB_CHECK(ch("LowCardinality(Nullable(String))").kind == LogicalKind::string);
  LB_CHECK(ch_nullable("LowCardinality(Nullable(String))"));
}

LB_TEST(clickhouse_integer_widths_account_for_unsignedness) {
  LB_CHECK(ch("Int32").kind == LogicalKind::int32);
  LB_CHECK(ch("UInt32").kind == LogicalKind::int64);
  LB_CHECK(ch("Int64").kind == LogicalKind::int64);
  // UInt64 does not fit in int64 any more than BIGINT UNSIGNED does.
  LB_CHECK(ch("UInt64").kind == LogicalKind::decimal);
  LB_CHECK(ch("UInt8").kind == LogicalKind::int16);
}

LB_TEST(clickhouse_decimal_spellings_all_carry_precision_and_scale) {
  const auto d = ch("Decimal(12, 2)");
  LB_CHECK(d.kind == LogicalKind::decimal);
  LB_CHECK(d.precision == 12);
  LB_CHECK(d.scale == 2);
  // Decimal64(S) implies the precision from the width.
  const auto d64 = ch("Decimal64(4)");
  LB_CHECK(d64.precision == 18);
  LB_CHECK(d64.scale == 4);
  const auto d32 = ch("Decimal32(2)");
  LB_CHECK(d32.precision == 9);
  LB_CHECK(d32.scale == 2);
}

LB_TEST(clickhouse_datetimes_are_instants) {
  LB_CHECK(ch("DateTime").kind == LogicalKind::timestamptz);
  LB_CHECK(ch("DateTime('UTC')").kind == LogicalKind::timestamptz);
  const auto d64 = ch("DateTime64(3, 'UTC')");
  LB_CHECK(d64.kind == LogicalKind::timestamptz);
  LB_CHECK(d64.precision == 3);
  LB_CHECK(ch("Date").kind == LogicalKind::date);
  LB_CHECK(ch("Date32").kind == LogicalKind::date);
}

LB_TEST(clickhouse_fixedstring_carries_its_width) {
  const auto f = ch("FixedString(16)");
  LB_CHECK(f.kind == LogicalKind::string);
  LB_CHECK(f.precision == 16);
}

LB_TEST(clickhouse_composites_are_source_native) {
  LB_CHECK(ch("Array(String)").kind == LogicalKind::source_native);
  LB_CHECK(ch("Map(String, UInt64)").kind == LogicalKind::source_native);
  LB_CHECK(ch("Tuple(UInt8, String)").kind == LogicalKind::source_native);
  LB_CHECK(ch("Enum8('a' = 1)").kind == LogicalKind::source_native);
  LB_CHECK(ch("IPv4").kind == LogicalKind::source_native);
}

LB_TEST(clickhouse_scalars_round_out_the_map) {
  LB_CHECK(ch("Bool").kind == LogicalKind::boolean);
  LB_CHECK(ch("UUID").kind == LogicalKind::uuid);
  LB_CHECK(ch("Float32").kind == LogicalKind::float32);
  LB_CHECK(ch("Float64").kind == LogicalKind::float64);
}
