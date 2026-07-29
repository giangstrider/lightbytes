#include <cstdio>
#include <memory>
#include <string>
#include <utility>

#include "lb/format/parquet.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/local_scan.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {
namespace {

// A Parquet file read by this project's own reader, with no DuckDB.
//
// It exists for one reason that DuckDB cannot serve: **the fully static musl
// artifact cannot `dlopen` anything**, so on the binary the project actually
// ships, `duckdb://` and every format behind it are simply unavailable. That
// left csv/tsv as the only file format a static build could reconcile, while
// the S3 sink's own output is Parquet — the tool could not check the files it
// had just written.
//
// The reader is not new: it was built for the Iceberg sink's delete modes and is
// verified value-by-value against pyarrow and against Spark. What is new is
// presenting it as an endpoint. That inherits its scope exactly — flat schemas,
// PLAIN encoding, uncompressed or zstd — and, importantly, its refusals: a
// dictionary-encoded column, a MILLIS or NANOS timestamp, an unsigned integer
// are all refused **by name** rather than approximated, because each one decodes
// into a plausible wrong value and a plausible wrong value in a reconciliation
// report is the failure mode that gets the tool muted (DESIGN §15 risk 7).
//
// Two bounds, stated rather than hidden:
//
//   - decoded values are bounded by one ROW GROUP, not by the file, because the
//     scan hands each group straight to the spilling sort;
//   - the file's own bytes are held in memory. That is the reader's existing
//     contract and changing it means changing how every column chunk is
//     addressed, in code whose byte handling is held to Spark. For a file larger
//     than memory, `duckdb://` is the answer on a dynamic build.
class ParquetEndpoint final : public IEndpoint {
 public:
  ParquetEndpoint(std::string path, format::ParquetReader reader)
      : path_(std::move(path)), reader_(std::move(reader)) {}

  EndpointKind kind() const override { return EndpointKind::parquet; }
  std::string describe() const override { return "Parquet (" + path_ + ")"; }

  Capabilities capabilities() const override {
    // It has real types, unlike CSV — a Parquet column knows it is an INT64 and
    // saying so is what stops `00123` being compared against `123`. It has no
    // SQL engine at all, so a custom metric is refused rather than approximated.
    return {.describes_types = true,
            .digest_pushdown = false,
            .ordered_scan = false,
            .arbitrary_sql = false};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    return std::vector<QualifiedName>{{"", basename()}};
  }

  std::expected<RelationSchema, Error> describe_relation(const QualifiedName&) override {
    RelationSchema s;
    s.engine = EndpointKind::parquet;
    s.name = {"", basename()};
    int pos = 1;
    for (const auto& c : reader_.columns()) {
      ColumnInfo info;
      info.name = c.name;
      info.logical = logical_from_parquet(c);
      info.native_type = native_name(c);
      // Parquet's `required` is the file's own nullability and is worth
      // reporting: a schema comparison against a NOT NULL column should say so.
      info.nullable = !c.required;
      info.position = pos++;
      s.columns.push_back(std::move(info));
    }
    if (s.columns.empty()) {
      return std::unexpected(Error{ErrorClass::config, "'" + path_ + "' declares no columns"});
    }
    // A file declares no key. The schema pass turns that into a blocker naming
    // the remedy, or the typed side's key is adopted.
    return s;
  }

  std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) override {
    auto state = std::make_shared<Cursor>(reader_);
    return local_sorted_scan(plan, column_names(), source(state));
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    auto state = std::make_shared<Cursor>(reader_);
    return local_fetch(plan, column_names(), source(state), keys);
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string&) override {
    return std::unexpected(Error{ErrorClass::config,
                                 "a Parquet endpoint has no SQL engine; a custom metric needs "
                                 "one on both sides. Read the file through duckdb:// instead, on "
                                 "a build where libduckdb can be loaded"});
  }

 private:
  // Walks the file one row group at a time. The whole point of not calling
  // `read_all`: a file with many row groups decodes one of them at a time and
  // the sort spills the rest.
  //
  // It borrows the endpoint's reader rather than owning a copy: `open` takes the
  // file's bytes by value, so a reader per scan would hold the file twice, and
  // `scan` is called once per side per pass.
  struct Cursor {
    explicit Cursor(format::ParquetReader& r) : reader(r) {}
    format::ParquetReader& reader;
    std::vector<std::vector<std::optional<std::string>>> group;
    std::size_t at = 0;
    std::size_t next_group = 0;
    std::int64_t produced = 0;
  };

  static RowSource source(const std::shared_ptr<Cursor>& state) {
    return [state](std::vector<std::optional<std::string>>& row) -> std::expected<bool, Error> {
      while (state->at >= state->group.size()) {
        if (state->next_group >= state->reader.row_group_count()) {
          // The footer's row count is the file's own claim about itself, and a
          // scan that quietly returns fewer rows than the file says it holds is
          // a phantom "missing on the right" for every row it skipped —
          // precisely the false positive this tool cannot afford.
          if (state->produced != state->reader.rows()) {
            return std::unexpected(Error{
                ErrorClass::decode,
                "cannot read Parquet: its footer declares " +
                    std::to_string(state->reader.rows()) + " rows but the pages hold " +
                    std::to_string(state->produced)});
          }
          return false;
        }
        auto g = state->reader.read_row_group(state->next_group++);
        if (!g) return std::unexpected(g.error());
        state->group = std::move(*g);
        state->at = 0;
      }
      row = std::move(state->group[state->at++]);
      ++state->produced;
      return true;
    };
  }

  std::vector<std::string> column_names() const {
    std::vector<std::string> names;
    names.reserve(reader_.columns().size());
    for (const auto& c : reader_.columns()) names.push_back(c.name);
    return names;
  }

  // The file's own types, mapped onto the portable ones. `timestamp_micros`
  // splits on `isAdjustedToUTC`: an instant and a wall clock are different
  // columns, and calling both `timestamp` would silently absorb the difference
  // between a `timestamptz` and a naive one.
  static LogicalType logical_from_parquet(const format::ColumnSpec& c) {
    using K = LogicalKind;
    using T = format::ColumnType;
    switch (c.type) {
      case T::utf8: return {K::string, 0, 0};
      case T::boolean: return {K::boolean, 0, 0};
      case T::int32: return {K::int32, 0, 0};
      case T::int64: return {K::int64, 0, 0};
      case T::float32: return {K::float32, 0, 0};
      case T::float64: return {K::float64, 0, 0};
      case T::date: return {K::date, 0, 0};
      // The reader refuses MILLIS and NANOS outright, so the unit here is
      // always micros — six digits, not the 0 that means "unspecified".
      case T::time_micros: return {K::time, 6, 0};
      case T::timestamp_micros:
        return {c.utc_adjusted ? K::timestamptz : K::timestamp, 6, 0};
      case T::decimal: return {K::decimal, c.precision, c.scale};
      case T::binary: return {K::binary, 0, 0};
    }
    return {K::source_native, 0, 0};
  }

  // What the report prints for "the other side's type". Parquet's own
  // vocabulary, so an operator can match it against what their writer emitted.
  static std::string native_name(const format::ColumnSpec& c) {
    using T = format::ColumnType;
    switch (c.type) {
      case T::utf8: return "BYTE_ARRAY/String";
      case T::boolean: return "BOOLEAN";
      case T::int32: return "INT32";
      case T::int64: return "INT64";
      case T::float32: return "FLOAT";
      case T::float64: return "DOUBLE";
      case T::date: return "INT32/Date";
      case T::time_micros: return "INT64/Time(MICROS)";
      case T::timestamp_micros:
        return std::string("INT64/Timestamp(MICROS,") +
               (c.utc_adjusted ? "UTC)" : "no-UTC)");
      case T::decimal:
        return "FIXED_LEN_BYTE_ARRAY/Decimal(" + std::to_string(c.precision) + "," +
               std::to_string(c.scale) + ")";
      case T::binary: return "BYTE_ARRAY";
    }
    return "?";
  }

  std::string basename() const {
    const auto slash = path_.find_last_of('/');
    return slash == std::string::npos ? path_ : path_.substr(slash + 1);
  }

  std::string path_;
  format::ParquetReader reader_;
};

std::expected<std::string, Error> slurp(const std::string& path) {
  std::FILE* fh = std::fopen(path.c_str(), "rb");
  if (fh == nullptr) {
    return std::unexpected(Error{ErrorClass::config, "cannot open '" + path + "'"});
  }
  std::string out;
  char buf[64 * 1024];
  for (;;) {
    const auto n = std::fread(buf, 1, sizeof(buf), fh);
    if (n == 0) break;
    out.append(buf, n);
  }
  const bool bad = std::ferror(fh) != 0;
  std::fclose(fh);
  if (bad) return std::unexpected(Error{ErrorClass::config, "cannot read '" + path + "'"});
  return out;
}

}  // namespace

std::expected<std::unique_ptr<IEndpoint>, Error> make_parquet_endpoint(const EndpointSpec& spec) {
  if (spec.path.rfind("s3://", 0) == 0 || spec.path.rfind("http", 0) == 0) {
    // Honest refusal rather than a confusing open failure. The object-store path
    // is DuckDB's, which already has the credential plumbing.
    return std::unexpected(Error{
        ErrorClass::config,
        "the built-in Parquet reader reads local files; use duckdb:// for '" + spec.path + "'"});
  }
  auto bytes = slurp(spec.path);
  if (!bytes) return std::unexpected(bytes.error());
  // The footer is parsed here, so an unreadable file or a refused annotation —
  // a dictionary-encoded column, a NANOS timestamp — is reported as what it is
  // rather than at the first scan, halfway through a comparison.
  auto reader = format::ParquetReader::open(std::move(*bytes));
  if (!reader) return std::unexpected(reader.error());
  auto ep = std::make_unique<ParquetEndpoint>(spec.path, std::move(*reader));
  if (auto r = ep->describe_relation({}); !r) return std::unexpected(r.error());
  return ep;
}

}  // namespace lb::recon
