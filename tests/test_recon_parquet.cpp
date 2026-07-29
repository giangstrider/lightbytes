// The built-in Parquet endpoint.
//
// It exists so the fully static musl artifact — which cannot `dlopen` anything,
// and therefore has no DuckDB — can reconcile Parquet at all, including the
// files the S3 sink itself writes. The reader underneath is the one built for
// the Iceberg sink and already verified value-by-value against pyarrow and
// Spark; what these pin is the endpoint layer on top of it, plus the two
// properties that layer adds.
//
// The fixtures are written by this project's own ParquetWriter, which makes
// these round-trip tests and NOT evidence that the reader agrees with the rest
// of the world. That evidence is the rig: a Postgres table against a Parquet
// file written by pyarrow, and the built-in reader against DuckDB's on one file
// — two independent readers, which is the only kind of agreement worth having.

#include "lb/format/parquet.hpp"
#include "lb/recon/endpoint.hpp"
#include "lb/recon/endpoints_impl.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::format::ColumnSpec;
using lb::format::ColumnType;
using lb::format::ParquetWriter;
using lb::recon::EndpointKind;
using lb::recon::EndpointSpec;
using lb::recon::make_parquet_endpoint;

// A temp file that removes itself, so a failing case cannot leave fixtures
// behind for the next run to trip over.
struct TempFile {
  explicit TempFile(const std::string& name)
      : path((std::filesystem::temp_directory_path() / name).string()) {}
  ~TempFile() { std::error_code ec; std::filesystem::remove(path, ec); }
  void write(const std::string& bytes) const {
    std::ofstream out(path, std::ios::binary);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  std::string path;
};

std::vector<ColumnSpec> typed_columns() {
  std::vector<ColumnSpec> cols;
  cols.push_back({.name = "id", .type = ColumnType::int64});
  cols.push_back({.name = "label", .type = ColumnType::utf8});
  cols.push_back({.name = "amount", .type = ColumnType::decimal, .precision = 12, .scale = 2});
  cols.push_back({.name = "flag", .type = ColumnType::boolean});
  cols.push_back({.name = "day", .type = ColumnType::date});
  cols.push_back({.name = "at", .type = ColumnType::timestamp_micros});
  return cols;
}

// Out-param rather than a return value: LB_REQUIRE abandons the case by
// returning, so it can only be used where the enclosing function is void.
void write_typed(int rows, std::string& out) {
  ParquetWriter w(typed_columns(), ParquetWriter::Compression::zstd);
  for (int i = 1; i <= rows; ++i) {
    const std::string id = std::to_string(i);
    const std::string label = "row-" + std::to_string(i);
    const std::string amount = std::to_string(i) + ".50";
    const std::string flag = (i % 2 == 0) ? "true" : "false";
    const std::string day = "2020-01-01";
    const std::string at = "2021-03-04 05:06:07.123456";
    // A NULL on every third row, so the endpoint's NULL handling is exercised
    // rather than assumed. NULL and the empty string are different values.
    const std::string* label_p = (i % 3 == 0) ? nullptr : &label;
    std::vector<const std::string*> vals{&id, label_p, &amount, &flag, &day, &at};
    LB_REQUIRE(w.append_row(vals).has_value());
  }
  out = w.finish();
}

lb::recon::IEndpoint* open_or_null(std::unique_ptr<lb::recon::IEndpoint>& holder,
                                   const std::string& path) {
  EndpointSpec spec;
  spec.kind = EndpointKind::parquet;
  spec.path = path;
  auto ep = make_parquet_endpoint(spec);
  if (!ep) return nullptr;
  holder = std::move(*ep);
  return holder.get();
}

LB_TEST(parquet_endpoint_reports_the_files_own_types) {
  TempFile f("lb_recon_parquet_types.parquet");
  std::string bytes;
  write_typed(4, bytes);
  f.write(bytes);
  std::unique_ptr<lb::recon::IEndpoint> holder;
  auto* ep = open_or_null(holder, f.path);
  LB_REQUIRE(ep != nullptr);

  auto schema = ep->describe_relation({});
  LB_REQUIRE(schema.has_value());
  LB_REQUIRE(schema->columns.size() == 6);

  // The point of a Parquet endpoint over a CSV one: the file HAS types, so
  // `00123` is never compared against `123` for want of any.
  LB_CHECK(schema->columns[0].logical.kind == LogicalKind::int64);
  LB_CHECK(schema->columns[1].logical.kind == LogicalKind::string);
  LB_CHECK(schema->columns[2].logical.kind == LogicalKind::decimal);
  LB_CHECK(schema->columns[2].logical.precision == 12);
  LB_CHECK(schema->columns[2].logical.scale == 2);
  LB_CHECK(schema->columns[3].logical.kind == LogicalKind::boolean);
  LB_CHECK(schema->columns[4].logical.kind == LogicalKind::date);
  // The reader refuses MILLIS and NANOS, so a timestamp that arrives here is
  // micros — six digits, not the 0 that means "unspecified" and made a
  // microsecond `timestamptz` report *widening* against a MySQL TIMESTAMP(3).
  LB_CHECK(schema->columns[5].logical.precision == 6);
}

LB_TEST(parquet_endpoint_distinguishes_an_instant_from_a_wall_clock) {
  // Our writer emits `isAdjustedToUTC = false`, so its timestamps are wall
  // clocks and must not be reported as instants. Reporting both as `timestamp`
  // would silently absorb the difference between a naive column and a
  // `timestamptz`, which is a difference recon exists to report.
  TempFile f("lb_recon_parquet_tz.parquet");
  std::string bytes;
  write_typed(2, bytes);
  f.write(bytes);
  std::unique_ptr<lb::recon::IEndpoint> holder;
  auto* ep = open_or_null(holder, f.path);
  LB_REQUIRE(ep != nullptr);
  auto schema = ep->describe_relation({});
  LB_REQUIRE(schema.has_value());
  LB_REQUIRE(schema->columns.size() == 6);
  LB_CHECK(schema->columns[5].logical.kind == LogicalKind::timestamp);
  LB_CHECK(schema->columns[5].native_type == "INT64/Timestamp(MICROS,no-UTC)");

  // And the flag really is read from the file rather than defaulted: flip the
  // byte the writer emits for `isAdjustedToUTC` and the verdict must flip too.
  // Compact Thrift puts a boolean's VALUE in its field header, so field 1 of
  // TimestampType is 0x12 for false and 0x11 for true at the same offset — the
  // one-byte edit that turns a wall clock into an instant. The next byte, 0x1C,
  // is the TimeUnit struct that follows it, which is what makes the pattern
  // unique; the fixture has a timestamp column and no time column, so a single
  // match is required rather than assumed.
  const std::string naive = "\x12\x1c";  // isAdjustedToUTC=false, then TimeUnit
  const auto at = bytes.find(naive);
  LB_REQUIRE(at != std::string::npos);
  LB_REQUIRE(bytes.find(naive, at + 1) == std::string::npos);
  bytes[at] = '\x11';  // true: isAdjustedToUTC
  TempFile g("lb_recon_parquet_tz_utc.parquet");
  g.write(bytes);
  std::unique_ptr<lb::recon::IEndpoint> holder2;
  auto* utc = open_or_null(holder2, g.path);
  LB_REQUIRE(utc != nullptr);
  auto utc_schema = utc->describe_relation({});
  LB_REQUIRE(utc_schema.has_value());
  LB_REQUIRE(utc_schema->columns.size() == 6);
  LB_CHECK(utc_schema->columns[5].logical.kind == LogicalKind::timestamptz);
}

LB_TEST(parquet_endpoint_has_no_sql_engine_and_says_so) {
  TempFile f("lb_recon_parquet_caps.parquet");
  std::string bytes;
  write_typed(2, bytes);
  f.write(bytes);
  std::unique_ptr<lb::recon::IEndpoint> holder;
  auto* ep = open_or_null(holder, f.path);
  LB_REQUIRE(ep != nullptr);

  const auto caps = ep->capabilities();
  LB_CHECK(caps.describes_types);
  LB_CHECK(!caps.digest_pushdown);
  LB_CHECK(!caps.ordered_scan);
  // A custom metric needs SQL on both sides. Reported as refused rather than
  // silently dropped: a check the operator believes they have and does not is
  // the failure mode.
  LB_CHECK(!caps.arbitrary_sql);
  auto rows = ep->query_rows("SELECT 1");
  LB_REQUIRE(!rows.has_value());
  LB_CHECK(rows.error().message.find("no SQL engine") != std::string::npos);
}

LB_TEST(parquet_endpoint_streams_every_row_group) {
  // The scan pulls one row group at a time so decoded values are bounded by a
  // group rather than by the file. A cursor that stopped at the first group
  // would report every later row as "missing on the right" — a phantom
  // difference, which is the failure mode that gets the tool muted.
  ParquetWriter w({{.name = "id", .type = ColumnType::int64}},
                  ParquetWriter::Compression::none);
  for (int i = 1; i <= 5; ++i) {
    const std::string id = std::to_string(i);
    std::vector<const std::string*> vals{&id};
    LB_REQUIRE(w.append_row(vals).has_value());
  }
  auto reader = lb::format::ParquetReader::open(w.finish());
  LB_REQUIRE(reader.has_value());
  LB_REQUIRE(reader->row_group_count() >= 1);

  // read_all and the per-group walk must produce exactly the same rows; if they
  // could differ, the endpoint and the Iceberg sink would disagree about a file.
  auto all = reader->read_all();
  LB_REQUIRE(all.has_value());
  std::vector<std::vector<std::optional<std::string>>> walked;
  for (std::size_t g = 0; g < reader->row_group_count(); ++g) {
    auto group = reader->read_row_group(g);
    LB_REQUIRE(group.has_value());
    for (auto& row : *group) walked.push_back(std::move(row));
  }
  LB_REQUIRE(walked.size() == all->size());
  LB_CHECK(walked == *all);
  LB_CHECK(static_cast<std::int64_t>(walked.size()) == reader->rows());

  // Asking past the end is an error, not an empty group that would silently
  // truncate a scan.
  LB_CHECK(!reader->read_row_group(reader->row_group_count()).has_value());
}

LB_TEST(parquet_endpoint_refuses_a_shape_it_cannot_render_by_name) {
  // Inherited from the reader, and load-bearing: a SNAPPY chunk read as raw
  // bytes, a NANOS timestamp read as micros, an unsigned integer read as signed
  // each decode into a plausible WRONG value. `make_endpoint` uses this refusal
  // to decide whether DuckDB is worth trying, so the class matters as much as
  // the message.
  TempFile f("lb_recon_parquet_bad.parquet");
  f.write("PAR1not-a-real-footerPAR1");
  EndpointSpec spec;
  spec.kind = EndpointKind::parquet;
  spec.path = f.path;
  auto ep = make_parquet_endpoint(spec);
  LB_REQUIRE(!ep.has_value());
  LB_CHECK(ep.error().cls == lb::ErrorClass::decode);
}

LB_TEST(parquet_endpoint_separates_a_missing_file_from_an_unreadable_one) {
  // `make_endpoint` falls back to DuckDB only for `decode`. A file that is not
  // there is `config`, and handing that to DuckDB replaced "cannot open <path>"
  // with a pattern error naming a glob nobody typed.
  EndpointSpec spec;
  spec.kind = EndpointKind::parquet;
  spec.path = (std::filesystem::temp_directory_path() / "lb_no_such_file.parquet").string();
  auto ep = make_parquet_endpoint(spec);
  LB_REQUIRE(!ep.has_value());
  LB_CHECK(ep.error().cls == lb::ErrorClass::config);
  LB_CHECK(ep.error().message.find("cannot open") != std::string::npos);
}

LB_TEST(parquet_endpoint_sends_object_stores_to_duckdb) {
  EndpointSpec spec;
  spec.kind = EndpointKind::parquet;
  spec.path = "s3://bucket/orders.parquet";
  auto ep = make_parquet_endpoint(spec);
  LB_REQUIRE(!ep.has_value());
  LB_CHECK(ep.error().message.find("duckdb://") != std::string::npos);
}

}  // namespace
