// Relation-level schema comparison: column matching, keys, findings, exit codes.
//
// The findings are the product here, not the column table — an operator acts on
// "this key column cannot be ordered", not on a list of type pairs. So the tests
// assert on severities and on the exit code, which is the contract a monitoring
// script actually consumes.

#include "lb/recon/schema_diff.hpp"

#include <algorithm>

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::LogicalType;
using lb::recon::ColumnInfo;
using lb::recon::Comparability;
using lb::recon::DiffOptions;
using lb::recon::EndpointKind;
using lb::recon::Interchange;
using lb::recon::RelationSchema;
using lb::recon::SchemaDiff;
using lb::recon::Severity;

ColumnInfo col(std::string name, LogicalKind kind, std::string native, bool key = false,
               bool nullable = true, std::int32_t precision = 0, std::string collation = "") {
  ColumnInfo c;
  c.name = std::move(name);
  c.logical = LogicalType{kind, precision, 0};
  c.native_type = std::move(native);
  c.is_key = key;
  c.nullable = nullable;
  c.collation = std::move(collation);
  return c;
}

RelationSchema rel(EndpointKind engine, std::string ns, std::string name,
                   std::vector<ColumnInfo> cols, std::vector<std::string> keys,
                   std::string key_source = "primary key") {
  RelationSchema s;
  s.engine = engine;
  s.name = {std::move(ns), std::move(name)};
  s.columns = std::move(cols);
  s.key_columns = std::move(keys);
  s.key_source = std::move(key_source);
  return s;
}

const lb::recon::ColumnDiff* column(const SchemaDiff& d, std::string_view name) {
  for (const auto& c : d.columns) {
    if (c.name == name) return &c;
  }
  return nullptr;
}

bool has_finding(const SchemaDiff& d, Severity sev, std::string_view fragment) {
  return std::any_of(d.findings.begin(), d.findings.end(), [&](const lb::recon::Finding& f) {
    return f.severity == sev && f.title.find(fragment) != std::string::npos;
  });
}

// A healthy Postgres -> Postgres pair, used as the base for the mutations below.
RelationSchema healthy_left() {
  return rel(EndpointKind::postgres, "public", "orders",
             {col("id", LogicalKind::int64, "bigint", true, false),
              col("amount", LogicalKind::decimal, "numeric(12,2)"),
              col("created_at", LogicalKind::timestamptz, "timestamptz")},
             {"id"});
}
RelationSchema healthy_right() {
  return rel(EndpointKind::postgres, "public", "orders",
             {col("id", LogicalKind::int64, "bigint", true, false),
              col("amount", LogicalKind::decimal, "numeric(12,2)"),
              col("created_at", LogicalKind::timestamptz, "timestamptz")},
             {"id"});
}

}  // namespace

LB_TEST(recon_schema_identical_pair_is_clean) {
  const auto d = lb::recon::diff_schemas(healthy_left(), healthy_right(), {});
  LB_CHECK(!d.has_differences());
  LB_CHECK(!d.blocked());
  LB_CHECK(d.compared_columns() == 3);
  LB_CHECK(lb::recon::exit_code_for(d) == 0);
}

LB_TEST(recon_schema_reports_a_narrowed_column_and_exits_21) {
  auto right = healthy_right();
  right.columns[1] = col("amount", LogicalKind::decimal, "numeric(12,4)");
  right.columns[1].logical = LogicalType{LogicalKind::decimal, 12, 4};
  auto left = healthy_left();
  left.columns[1].logical = LogicalType{LogicalKind::decimal, 12, 2};

  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(column(d, "amount")->interchange == Interchange::narrowing);
  LB_CHECK(has_finding(d, Severity::warning, "'amount' narrows"));
  LB_CHECK(d.has_differences());
  LB_CHECK(!d.blocked());
  LB_CHECK(lb::recon::exit_code_for(d) == 21);
}

LB_TEST(recon_schema_missing_destination_column_is_a_warning_not_a_blocker) {
  auto right = healthy_right();
  right.columns.pop_back();  // created_at is not being replicated at all
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), {});
  LB_CHECK(column(d, "created_at")->interchange == Interchange::missing_right);
  LB_CHECK(!column(d, "created_at")->compared);
  LB_CHECK(has_finding(d, Severity::warning, "'created_at' is missing on the right"));
  LB_CHECK(!d.blocked());
  LB_CHECK(lb::recon::exit_code_for(d) == 21);
}

LB_TEST(recon_schema_destination_only_column_is_only_a_note) {
  auto right = healthy_right();
  right.columns.push_back(col("_lb_version", LogicalKind::int64, "UInt64"));
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), {});
  LB_CHECK(column(d, "_lb_version")->interchange == Interchange::missing_left);
  LB_CHECK(has_finding(d, Severity::note, "'_lb_version' exists only on the right"));
  LB_CHECK(!d.blocked());
}

LB_TEST(recon_schema_case_folds_column_names_by_default) {
  // Warehouses upper-case everything, so the default must match across case or
  // every column reads as missing on both sides.
  auto right = rel(EndpointKind::clickhouse, "cdc", "ORDERS",
                   {col("ID", LogicalKind::int64, "Int64", true, false),
                    col("AMOUNT", LogicalKind::decimal, "Decimal(12, 2)"),
                    col("CREATED_AT", LogicalKind::timestamptz, "DateTime64(6)")},
                   {"ID"}, "ORDER BY");
  auto left = healthy_left();
  left.columns[1].logical = LogicalType{LogicalKind::decimal, 12, 2};
  right.columns[1].logical = LogicalType{LogicalKind::decimal, 12, 2};

  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(d.columns.size() == 3);  // matched, not doubled
  LB_CHECK(column(d, "id")->right.has_value());

  DiffOptions cs;
  cs.case_sensitive = true;
  auto left2 = healthy_left();
  left2.columns[1].logical = LogicalType{LogicalKind::decimal, 12, 2};
  auto right2 = rel(EndpointKind::clickhouse, "cdc", "ORDERS",
                    {col("ID", LogicalKind::int64, "Int64", true, false)}, {"ID"}, "ORDER BY");
  const auto d2 = lb::recon::diff_schemas(std::move(left2), std::move(right2), cs);
  LB_CHECK(d2.columns.size() == 4);  // 3 left-only + 1 right-only
}

// --- keys --------------------------------------------------------------------

LB_TEST(recon_schema_no_key_anywhere_blocks) {
  auto left = healthy_left();
  auto right = healthy_right();
  left.key_columns.clear();
  right.key_columns.clear();
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(d.blocked());
  LB_CHECK(has_finding(d, Severity::blocker, "neither side declares a key"));
  LB_CHECK(lb::recon::exit_code_for(d) == 22);
}

LB_TEST(recon_schema_key_only_on_one_side_blocks_and_names_the_override) {
  auto right = healthy_right();
  right.key_columns.clear();
  right.key_source.clear();
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), {});
  LB_CHECK(d.blocked());
  LB_CHECK(has_finding(d, Severity::blocker, "right side declares no key"));
}

LB_TEST(recon_schema_key_override_unblocks_a_keyless_destination) {
  auto right = healthy_right();
  right.key_columns.clear();
  DiffOptions o;
  o.key_override = {"id"};
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), o);
  LB_CHECK(!d.blocked());
  LB_CHECK(d.key_columns == std::vector<std::string>{"id"});
  LB_CHECK(column(d, "id")->is_key);
}

LB_TEST(recon_schema_key_override_naming_a_missing_column_blocks) {
  DiffOptions o;
  o.key_override = {"tenant_id"};
  const auto d = lb::recon::diff_schemas(healthy_left(), healthy_right(), o);
  LB_CHECK(d.blocked());
  LB_CHECK(has_finding(d, Severity::blocker, "'tenant_id' does not exist"));
}

LB_TEST(recon_schema_disagreeing_keys_block) {
  auto right = healthy_right();
  right.key_columns = {"amount"};
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), {});
  LB_CHECK(d.blocked());
  LB_CHECK(has_finding(d, Severity::blocker, "different keys"));
}

// --- the ordering hazard (DESIGN §17.5) --------------------------------------

LB_TEST(recon_schema_text_key_records_that_byte_ordering_is_forced) {
  // A merge join whose comparator disagrees with either engine's ORDER BY walks
  // past matching rows and reports every one as missing on BOTH sides. The scan
  // forces byte ordering; the report has to say so, because the alternative
  // failure is silent.
  auto left = rel(EndpointKind::postgres, "public", "t",
                  {col("sku", LogicalKind::string, "text", true, false, 0, "en_US.utf8"),
                   col("qty", LogicalKind::int32, "integer")},
                  {"sku"});
  auto right = rel(EndpointKind::mysql, "app", "t",
                   {col("sku", LogicalKind::string, "varchar(64)", true, false, 64,
                        "utf8mb4_general_ci"),
                    col("qty", LogicalKind::int32, "int")},
                   {"sku"});
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(has_finding(d, Severity::note, "will be ordered by bytes"));
  LB_CHECK(!d.blocked());
}

LB_TEST(recon_schema_text_key_with_mismatched_charsets_warns) {
  // Byte ordering can be forced on both sides and the bytes still differ: a
  // latin1 column and a utf8mb4 column do not hold the same bytes for the same
  // characters, so forcing the collation does not make the two scans agree.
  auto left = rel(EndpointKind::mysql, "app", "t",
                  {col("sku", LogicalKind::string, "varchar(64)", true, false, 64, "latin1_bin")},
                  {"sku"});
  auto right = rel(EndpointKind::mysql, "app", "t",
                   {col("sku", LogicalKind::string, "varchar(64)", true, false, 64,
                        "utf8mb4_bin")},
                   {"sku"});
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(has_finding(d, Severity::warning, "different charsets"));
}

LB_TEST(recon_schema_non_utf8_mysql_key_warns_against_a_utf8_peer) {
  // Only MySQL states a per-column charset; a Postgres collation name is a
  // locale and says nothing about encoding. So when one side is MySQL and its
  // charset is not UTF-8-compatible, that is the detectable half of the hazard —
  // the other side is UTF-8 in practice and the two hold different bytes for the
  // same characters.
  auto left = rel(EndpointKind::postgres, "public", "t",
                  {col("sku", LogicalKind::string, "text", true, false, 0, "en_US.utf8")},
                  {"sku"});
  auto right = rel(EndpointKind::mysql, "app", "t",
                   {col("sku", LogicalKind::string, "varchar(64)", true, false, 64,
                        "latin1_swedish_ci")},
                   {"sku"});
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(has_finding(d, Severity::warning, "different charsets"));
}

LB_TEST(recon_schema_postgres_locale_collations_are_not_read_as_charsets) {
  // The regression this replaces: splitting `en_US.utf8` on its underscore
  // yields "en", which compared unequal against MySQL's "utf8mb4" and turned
  // every ordinary Postgres text key into a spurious charset warning.
  auto left = rel(EndpointKind::postgres, "public", "t",
                  {col("sku", LogicalKind::string, "text", true, false, 0, "en_US.utf8")},
                  {"sku"});
  auto right = rel(EndpointKind::postgres, "public", "t",
                   {col("sku", LogicalKind::string, "text", true, false, 0, "de_DE.utf8")},
                   {"sku"});
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(!has_finding(d, Severity::warning, "different charsets"));
  LB_CHECK(has_finding(d, Severity::note, "will be ordered by bytes"));
}

LB_TEST(recon_schema_integer_key_needs_no_ordering_finding) {
  const auto d = lb::recon::diff_schemas(healthy_left(), healthy_right(), {});
  LB_CHECK(!has_finding(d, Severity::note, "ordered by bytes"));
}

// --- comparability drives what a data comparison may use ----------------------

LB_TEST(recon_schema_float_without_a_tolerance_is_reported_and_dropped) {
  auto left = rel(EndpointKind::postgres, "public", "m",
                  {col("id", LogicalKind::int64, "bigint", true, false),
                   col("score", LogicalKind::float64, "double precision")},
                  {"id"});
  auto right = rel(EndpointKind::clickhouse, "cdc", "m",
                   {col("id", LogicalKind::int64, "Int64", true, false),
                    col("score", LogicalKind::float64, "Float64")},
                   {"id"}, "ORDER BY");
  const auto d = lb::recon::diff_schemas(left, right, {});
  LB_CHECK(!column(d, "score")->compared);
  LB_CHECK(has_finding(d, Severity::warning, "no tolerance"));
  // The pipeline is fine; only the comparison is limited.
  LB_CHECK(!d.blocked());

  DiffOptions with_tol;
  with_tol.have_float_tolerance = true;
  const auto d2 = lb::recon::diff_schemas(left, right, with_tol);
  LB_CHECK(column(d2, "score")->compared);
  LB_CHECK(!has_finding(d2, Severity::warning, "no tolerance"));
}

LB_TEST(recon_schema_not_comparable_key_blocks_but_a_payload_column_only_warns) {
  // A key must be comparable or there is nothing to join on. A payload column
  // that is not comparable merely drops out.
  auto left = rel(EndpointKind::postgres, "public", "d",
                  {col("id", LogicalKind::int64, "bigint", true, false),
                   col("doc", LogicalKind::json, "json")},
                  {"id"});
  auto right = rel(EndpointKind::postgres, "public", "d",
                   {col("id", LogicalKind::int64, "bigint", true, false),
                    col("doc", LogicalKind::json, "json")},
                   {"id"});
  const auto d = lb::recon::diff_schemas(left, right, {});
  LB_CHECK(has_finding(d, Severity::warning, "'doc' cannot be compared"));
  LB_CHECK(!d.blocked());
  LB_CHECK(!column(d, "doc")->compared);

  DiffOptions as_text;
  as_text.json_as_text = true;
  const auto d2 = lb::recon::diff_schemas(left, right, as_text);
  LB_CHECK(column(d2, "doc")->compared);
}

LB_TEST(recon_schema_excluded_column_produces_no_findings) {
  auto right = healthy_right();
  right.columns[2] = col("created_at", LogicalKind::string, "text");
  DiffOptions o;
  o.exclude_columns = {"created_at"};
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), o);
  LB_CHECK(column(d, "created_at")->excluded);
  LB_CHECK(!column(d, "created_at")->compared);
  LB_CHECK(!has_finding(d, Severity::warning, "'created_at'"));
  LB_CHECK(!d.blocked());
}

LB_TEST(recon_schema_nothing_comparable_blocks) {
  auto left = rel(EndpointKind::postgres, "public", "j",
                  {col("id", LogicalKind::int64, "bigint", true, false)}, {"id"});
  auto right = rel(EndpointKind::postgres, "public", "j",
                   {col("id", LogicalKind::int64, "bigint", true, false)}, {"id"});
  DiffOptions o;
  o.exclude_columns = {"id"};
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), o);
  LB_CHECK(d.blocked());
  LB_CHECK(has_finding(d, Severity::blocker, "no columns can be compared"));
}

LB_TEST(recon_schema_nullability_tightening_warns) {
  auto left = healthy_left();
  auto right = healthy_right();
  left.columns[1].nullable = true;
  right.columns[1].nullable = false;
  const auto d = lb::recon::diff_schemas(std::move(left), std::move(right), {});
  LB_CHECK(has_finding(d, Severity::warning, "tightens nullability"));
}

LB_TEST(recon_schema_incompatible_types_block) {
  auto right = healthy_right();
  right.columns[2] = col("created_at", LogicalKind::boolean, "boolean");
  const auto d = lb::recon::diff_schemas(healthy_left(), std::move(right), {});
  LB_CHECK(column(d, "created_at")->interchange == Interchange::incompatible);
  LB_CHECK(d.blocked());
  LB_CHECK(lb::recon::exit_code_for(d) == 22);
}

LB_TEST(recon_schema_exit_codes_are_the_documented_three) {
  // 0 / 21 / 22, and the two failure codes are distinct on purpose: "found
  // differences" and "could not tell you" are different alerts.
  LB_CHECK(lb::recon::exit_code_for(lb::recon::diff_schemas(healthy_left(), healthy_right(), {})) ==
           0);
  LB_CHECK(lb::exit_code(lb::ErrorClass::recon_mismatch) == 21);
  LB_CHECK(lb::exit_code(lb::ErrorClass::recon_incomparable) == 22);
}
