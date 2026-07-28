// DuckDB type names and file routing.
//
// Pure functions, so they are testable without the library present — which
// matters, because the library is optional by design and CI may not have it.
// What needs DuckDB itself is exercised by the rig, which skips loudly rather
// than silently when it is missing.

#include "lb/recon/duckdb_api.hpp"

#include "lb_test.hpp"

namespace {

using lb::recon::duckdb_table_function;

std::string fn(const std::string& path) {
  auto f = duckdb_table_function(path);
  return f.has_value() ? *f : std::string("<error>");
}

}  // namespace

LB_TEST(duckdb_routes_by_extension) {
  LB_CHECK(fn("/data/x.parquet") == "read_parquet('/data/x.parquet')");
  LB_CHECK(fn("/data/x.json").starts_with("read_json_auto("));
  LB_CHECK(fn("/data/x.ndjson").starts_with("read_json_auto("));
  LB_CHECK(fn("/data/x.xlsx").starts_with("read_xlsx("));
}

LB_TEST(duckdb_csv_reader_preserves_the_null_distinction) {
  // DuckDB defaults allow_quoted_nulls TRUE, which reads a quoted empty field as
  // NULL — collapsing the one distinction a CSV can express and that recon
  // exists to preserve, and making the same file read differently through
  // DuckDB than through the built-in reader. It cost 80 phantom differences the
  // first time this ran against a real file.
  LB_CHECK(fn("/data/x.csv").find("allow_quoted_nulls=false") != std::string::npos);
  LB_CHECK(fn("/data/x.tsv").find("allow_quoted_nulls=false") != std::string::npos);
  LB_CHECK(fn("/data/x.tsv").find("delim=") != std::string::npos);
}

LB_TEST(duckdb_refuses_an_unknown_extension_rather_than_guessing) {
  auto f = duckdb_table_function("/data/x.dat");
  LB_CHECK(!f.has_value());
  LB_CHECK(f.error().message.find(".parquet") != std::string::npos);
}

LB_TEST(duckdb_quotes_a_path_containing_a_quote) {
  // The path goes into SQL as a literal, so a quote in a filename must not end it.
  LB_CHECK(fn("/data/it's.parquet") == "read_parquet('/data/it''s.parquet')");
}

LB_TEST(duckdb_availability_is_answerable_without_the_library) {
  // Whatever the answer on this machine, asking must not crash or load anything
  // eagerly — `check` and the endpoint factory both call it before deciding.
  const bool ok = lb::recon::DuckDb::available();
  LB_CHECK(ok || !ok);
}
