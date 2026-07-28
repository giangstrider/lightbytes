// Postgres type OID -> portable logical type.
//
// The OIDs here are the server's own built-in values (pg_type.dat); they are
// compiled into Postgres and identical on every installation, which is why only
// built-ins are mapped at all. The typmod arithmetic is the part worth pinning:
// getting numeric's precision/scale unpacking wrong would silently truncate
// values in any sink that renders DDL from the logical type.

#include "lb/source/pg_types.hpp"

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::source::logical_type_from_pg;

LogicalKind kind_of(std::uint32_t oid, std::int32_t typmod = -1) {
  return logical_type_from_pg(oid, typmod).kind;
}

}  // namespace

LB_TEST(pg_types_map_the_integer_family) {
  LB_CHECK(kind_of(21) == LogicalKind::int16);   // int2
  LB_CHECK(kind_of(23) == LogicalKind::int32);   // int4
  LB_CHECK(kind_of(20) == LogicalKind::int64);   // int8
  LB_CHECK(kind_of(26) == LogicalKind::int64);   // oid — unsigned 32-bit, so int64
  LB_CHECK(kind_of(16) == LogicalKind::boolean);
  LB_CHECK(kind_of(700) == LogicalKind::float32);
  LB_CHECK(kind_of(701) == LogicalKind::float64);
}

LB_TEST(pg_types_unpack_numeric_precision_and_scale) {
  // numeric(12,2): typmod = ((precision << 16) | scale) + VARHDRSZ(4).
  const auto t = logical_type_from_pg(1700, ((12 << 16) | 2) + 4);
  LB_CHECK(t.kind == LogicalKind::decimal);
  LB_CHECK(t.precision == 12);
  LB_CHECK(t.scale == 2);

  const auto big = logical_type_from_pg(1700, ((38 << 16) | 9) + 4);
  LB_CHECK(big.precision == 38);
  LB_CHECK(big.scale == 9);

  // Unconstrained numeric carries no precision at all, and must not be reported
  // as numeric(0,0) — that would be a sink writing a zero-width column.
  const auto unconstrained = logical_type_from_pg(1700, -1);
  LB_CHECK(unconstrained.kind == LogicalKind::decimal);
  LB_CHECK(unconstrained.precision == 0);
  LB_CHECK(unconstrained.scale == 0);
}

LB_TEST(pg_types_unpack_string_length) {
  const auto v = logical_type_from_pg(1043, 255 + 4);  // varchar(255)
  LB_CHECK(v.kind == LogicalKind::string);
  LB_CHECK(v.precision == 255);

  const auto c = logical_type_from_pg(1042, 10 + 4);  // char(10)
  LB_CHECK(c.kind == LogicalKind::string);
  LB_CHECK(c.precision == 10);

  // text and unbounded varchar are both "no declared limit".
  LB_CHECK(logical_type_from_pg(25, -1).precision == 0);
  LB_CHECK(logical_type_from_pg(1043, -1).precision == 0);
  LB_CHECK(kind_of(25) == LogicalKind::string);
}

LB_TEST(pg_types_map_temporal_types_and_keep_the_zone_distinction) {
  LB_CHECK(kind_of(1082) == LogicalKind::date);
  LB_CHECK(kind_of(1083) == LogicalKind::time);
  LB_CHECK(kind_of(1186) == LogicalKind::interval);
  // timestamp and timestamptz are different types, not the same type twice: one
  // is a wall-clock reading, the other an instant.
  LB_CHECK(kind_of(1114) == LogicalKind::timestamp);
  LB_CHECK(kind_of(1184) == LogicalKind::timestamptz);
  LB_CHECK(kind_of(1114) != kind_of(1184));
}

LB_TEST(pg_types_map_the_remaining_scalars) {
  LB_CHECK(kind_of(17) == LogicalKind::binary);  // bytea
  LB_CHECK(kind_of(2950) == LogicalKind::uuid);
  LB_CHECK(kind_of(114) == LogicalKind::json);
  LB_CHECK(kind_of(3802) == LogicalKind::json);  // jsonb
}

LB_TEST(pg_types_report_unmapped_oids_as_source_native) {
  // Arrays have their own OIDs (1007 = int4[]), and extension types get theirs
  // from a sequence at CREATE time — so the same OID means different things on
  // two servers. Claiming a portable type for either would be a guess.
  LB_CHECK(kind_of(1007) == LogicalKind::source_native);   // int4[]
  LB_CHECK(kind_of(3614) == LogicalKind::source_native);   // tsvector
  LB_CHECK(kind_of(16385) == LogicalKind::source_native);  // a user type
  LB_CHECK(kind_of(0) == LogicalKind::source_native);
}

LB_TEST(pg_types_do_not_claim_a_zone_aware_time) {
  // timetz would lose its zone offset if rendered as `time`, so it must stay
  // text-shaped rather than be quietly narrowed.
  LB_CHECK(kind_of(1266) == LogicalKind::source_native);
  LB_CHECK(kind_of(1266) != LogicalKind::time);
}
