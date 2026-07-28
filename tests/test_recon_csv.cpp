// The CSV reader and the local canonicaliser.
//
// The canonicaliser is a SECOND implementation of §17.4 and therefore a
// liability: two renderers that must agree about every value is the shape of the
// snapshot/CDC DATETIME(3) bug. These tests pin its rules; what actually proves
// the two agree is the rig, which exports a Postgres table to CSV and requires
// the table and its own export to compare identical.

#include "lb/recon/canonical_local.hpp"
#include "lb/recon/csv.hpp"

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::LogicalType;
using lb::recon::canonical_value;
using lb::recon::CanonicalOptions;
using lb::recon::ColumnInfo;
using lb::recon::concat_canonical_local;
using lb::recon::CsvDialect;
using lb::recon::md5_hex_local;
using lb::recon::parse_csv_record;

using Cell = std::optional<std::string>;

ColumnInfo col(LogicalKind kind, std::string native = "x") {
  ColumnInfo c;
  c.name = "v";
  c.logical = LogicalType{kind, 0, 0};
  c.native_type = std::move(native);
  return c;
}

std::string canon(LogicalKind kind, const std::string& raw, int places = 9) {
  CanonicalOptions o;
  o.float_places = places;
  auto v = canonical_value(col(kind), Cell{raw}, o);
  return v.has_value() && v->has_value() ? **v : std::string("<error>");
}

CsvDialect pg_dialect() {
  CsvDialect d;
  // How Postgres' CSV export distinguishes them: an unquoted empty field is
  // NULL, a quoted one is the empty string.
  d.null_token = "";
  return d;
}

}  // namespace

// --- the reader --------------------------------------------------------------

LB_TEST(csv_splits_plain_fields) {
  const auto r = parse_csv_record("a,b,c", pg_dialect());
  LB_CHECK(r.size() == 3);
  LB_CHECK(r[0] == Cell{"a"} && r[2] == Cell{"c"});
}

LB_TEST(csv_distinguishes_null_from_the_empty_string) {
  // The single most important thing a CSV reader can get wrong here: an
  // unquoted empty field is absent, a quoted one is present and empty. Collapsing
  // them is invariant 3's mistake, in a file.
  const auto r = parse_csv_record("1,,\"\"", pg_dialect());
  LB_CHECK(r.size() == 3);
  LB_CHECK(r[1] == Cell{});          // NULL
  LB_CHECK(r[2] == Cell{""});        // empty string
  LB_CHECK(r[1] != r[2]);
}

LB_TEST(csv_handles_quotes_delimiters_and_newlines) {
  const auto r = parse_csv_record("\"a,b\",\"say \"\"hi\"\"\",\"two\nlines\"", pg_dialect());
  LB_CHECK(r.size() == 3);
  LB_CHECK(r[0] == Cell{"a,b"});
  LB_CHECK(r[1] == Cell{"say \"hi\""});
  LB_CHECK(r[2] == Cell{"two\nlines"});
}

LB_TEST(csv_without_a_null_token_keeps_every_empty_field_as_a_value) {
  CsvDialect d;  // null_token unset
  const auto r = parse_csv_record("1,,x", d);
  LB_CHECK(r[1] == Cell{""});
  LB_CHECK(r[1].has_value());
}

// --- the canonicaliser -------------------------------------------------------

LB_TEST(local_canonical_numbers_match_the_sql_rules) {
  // Trailing zeros trimmed, a point-free value untouched — the rule that turned
  // "100" into "1" when it was decided from the declared scale instead.
  LB_CHECK(canon(LogicalKind::decimal, "10.50") == "10.5");
  LB_CHECK(canon(LogicalKind::decimal, "100.0000") == "100");
  LB_CHECK(canon(LogicalKind::decimal, "100") == "100");
  LB_CHECK(canon(LogicalKind::decimal, "0.0000") == "0");
  LB_CHECK(canon(LogicalKind::decimal, "-0.5000") == "-0.5");
  LB_CHECK(canon(LogicalKind::decimal, "-0.00") == "0");
  // A CSV routinely carries a zero-padded integer; it is the same number.
  LB_CHECK(canon(LogicalKind::int64, "007") == "7");
  LB_CHECK(canon(LogicalKind::int64, "0") == "0");
  LB_CHECK(canon(LogicalKind::int64, "-42") == "-42");
}

LB_TEST(local_canonical_string_is_untouched) {
  // A `string` column keeps every byte, including one that looks like a number.
  // This is why a CSV must not have its types inferred: as text, "007" is "007".
  LB_CHECK(canon(LogicalKind::string, "007") == "007");
  LB_CHECK(canon(LogicalKind::string, " padded ") == " padded ");
}

LB_TEST(local_canonical_booleans_accept_every_spelling) {
  for (const char* t : {"t", "true", "TRUE", "1", "yes"}) {
    LB_CHECK(canon(LogicalKind::boolean, t) == "1");
  }
  for (const char* f : {"f", "false", "FALSE", "0", "no"}) {
    LB_CHECK(canon(LogicalKind::boolean, f) == "0");
  }
  CanonicalOptions o;
  LB_CHECK(!canonical_value(col(LogicalKind::boolean), Cell{"maybe"}, o).has_value());
}

LB_TEST(local_canonical_timestamps_strip_a_zero_offset_and_trim_the_fraction) {
  LB_CHECK(canon(LogicalKind::timestamptz, "2026-01-01 00:00:01+00") == "2026-01-01 00:00:01");
  LB_CHECK(canon(LogicalKind::timestamptz, "2026-01-01T00:00:01Z") == "2026-01-01 00:00:01");
  LB_CHECK(canon(LogicalKind::timestamptz, "2026-01-01 00:00:01.500000+00") ==
           "2026-01-01 00:00:01.5");
  LB_CHECK(canon(LogicalKind::timestamp, "2026-01-01 00:00:01.000000") == "2026-01-01 00:00:01");
  LB_CHECK(canon(LogicalKind::date, "2026-01-01") == "2026-01-01");
}

LB_TEST(local_canonical_refuses_a_non_utc_offset_rather_than_converting_it) {
  // Converting would mean date arithmetic in a second implementation, for a case
  // the caller removes entirely by exporting in UTC. A wrong conversion is the
  // silent false positive this whole design is most exposed to.
  CanonicalOptions o;
  auto v = canonical_value(col(LogicalKind::timestamptz), Cell{"2026-01-01 00:00:01+05:30"}, o);
  LB_CHECK(!v.has_value());
  LB_CHECK(v.error().message.find("UTC") != std::string::npos);
}

LB_TEST(local_canonical_uuid_and_binary_lowercase) {
  LB_CHECK(canon(LogicalKind::uuid, "A1B2C3D4-0000-0000-0000-000000000000") ==
           "a1b2c3d4-0000-0000-0000-000000000000");
  // Postgres exports bytea as \x-prefixed hex; the prefix is not part of the value.
  LB_CHECK(canon(LogicalKind::binary, "\\xDEADBEEF") == "deadbeef");
}

LB_TEST(local_canonical_floats_round_to_the_configured_places) {
  LB_CHECK(canon(LogicalKind::float64, "1.5", 2) == "1.5");
  LB_CHECK(canon(LogicalKind::float64, "1.005", 2) == "1");
  LB_CHECK(canon(LogicalKind::float64, "2.0", 2) == "2");
}

LB_TEST(local_row_assembly_matches_the_length_prefixed_form) {
  // Byte-for-byte the same shape the SQL side builds, because the two digests
  // are compared directly against each other.
  LB_CHECK(concat_canonical_local({Cell{"ab"}, Cell{"c"}}) == "2:ab1:c");
  LB_CHECK(concat_canonical_local({Cell{"a"}, Cell{"bc"}}) == "1:a2:bc");
  LB_CHECK(concat_canonical_local({Cell{}, Cell{""}}) == "-1:0:");
  // The collision the prefix exists to prevent.
  LB_CHECK(concat_canonical_local({Cell{"ab"}, Cell{"c"}}) !=
           concat_canonical_local({Cell{"a"}, Cell{"bc"}}));
}

LB_TEST(local_md5_matches_the_known_vector) {
  // Checked against a value every engine's md5() also produces, so a bug here
  // cannot hide behind our own expectation.
  LB_CHECK(md5_hex_local("") == "d41d8cd98f00b204e9800998ecf8427e");
  LB_CHECK(md5_hex_local("abc") == "900150983cd24fb0d6963f7d28e17f72");
}
