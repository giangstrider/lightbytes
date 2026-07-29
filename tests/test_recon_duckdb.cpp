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

// --- Iceberg -----------------------------------------------------------------

LB_TEST(duckdb_iceberg_scan_is_pinned_and_quoted) {
  const auto s = lb::recon::duckdb_iceberg_scan("s3://bucket/warehouse/cdc/orders");
  LB_CHECK(s.find("iceberg_scan('s3://bucket/warehouse/cdc/orders'") != std::string::npos);
  // A table read from a fixture bucket has files recorded under a different
  // path than it now lives at; refusing on that would make the endpoint useless
  // for exactly the checking it exists to do.
  LB_CHECK(s.find("allow_moved_paths = true") != std::string::npos);
  LB_CHECK(lb::recon::duckdb_iceberg_scan("s3://b/it's").find("'s3://b/it''s'") !=
           std::string::npos);
}

LB_TEST(duckdb_s3_setup_loads_what_iceberg_needs) {
  const auto stmts = lb::recon::duckdb_s3_setup("us-east-1", "", "", "", "", false);
  std::string all;
  for (const auto& s : stmts) all += s + ";";
  LB_CHECK(all.find("LOAD httpfs") != std::string::npos);
  LB_CHECK(all.find("LOAD iceberg") != std::string::npos);
  // No credentials means DuckDB's own resolution — environment, ~/.aws — which
  // is what an instance role expects. Inventing an empty secret would override it.
  LB_CHECK(all.find("CREATE OR REPLACE SECRET") == std::string::npos);
}

LB_TEST(duckdb_s3_setup_builds_a_secret_when_credentials_are_given) {
  const auto stmts = lb::recon::duckdb_s3_setup("eu-west-2", "http://127.0.0.1:9000", "K", "S",
                                                "TOK", true);
  std::string secret;
  for (const auto& s : stmts) {
    if (s.rfind("CREATE OR REPLACE SECRET", 0) == 0) secret = s;
  }
  LB_CHECK(!secret.empty());
  LB_CHECK(secret.find("KEY_ID 'K'") != std::string::npos);
  LB_CHECK(secret.find("SECRET 'S'") != std::string::npos);
  LB_CHECK(secret.find("SESSION_TOKEN 'TOK'") != std::string::npos);
  LB_CHECK(secret.find("REGION 'eu-west-2'") != std::string::npos);
  // DuckDB wants the host without a scheme, and told separately whether to speak
  // TLS. A MinIO fixture is almost always plain http on a bare host, and passing
  // the scheme through makes the request go nowhere with an opaque error.
  LB_CHECK(secret.find("ENDPOINT '127.0.0.1:9000'") != std::string::npos);
  LB_CHECK(secret.find("USE_SSL false") != std::string::npos);
  LB_CHECK(secret.find("URL_STYLE 'path'") != std::string::npos);
}

LB_TEST(duckdb_s3_setup_keeps_tls_on_for_an_https_endpoint) {
  const auto stmts = lb::recon::duckdb_s3_setup("", "https://s3.example.com", "K", "S", "", false);
  std::string secret;
  for (const auto& s : stmts) {
    if (s.rfind("CREATE OR REPLACE SECRET", 0) == 0) secret = s;
  }
  LB_CHECK(secret.find("ENDPOINT 's3.example.com'") != std::string::npos);
  LB_CHECK(secret.find("USE_SSL true") != std::string::npos);
  LB_CHECK(secret.find("URL_STYLE") == std::string::npos);
}
