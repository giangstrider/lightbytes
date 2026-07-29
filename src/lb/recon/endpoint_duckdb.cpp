#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <utility>

#include "lb/recon/canonical.hpp"
#include "lb/recon/duckdb_api.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/local_scan.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {
namespace {

// DuckDB's own type names -> the portable logical type.
LogicalType logical_from_duckdb(std::string_view t) {
  using K = LogicalKind;
  const auto base = t.substr(0, t.find('('));
  const auto arg = [&](int which) -> std::int32_t {
    const auto open = t.find('(');
    if (open == std::string_view::npos) return 0;
    auto args = t.substr(open + 1, t.size() - open - 2);
    for (int i = 0; i < which; ++i) {
      const auto comma = args.find(',');
      if (comma == std::string_view::npos) return 0;
      args = args.substr(comma + 1);
    }
    const auto comma = args.find(',');
    if (comma != std::string_view::npos) args = args.substr(0, comma);
    while (!args.empty() && args.front() == ' ') args.remove_prefix(1);
    return static_cast<std::int32_t>(std::strtol(std::string(args).c_str(), nullptr, 10));
  };

  if (base == "BOOLEAN") return {K::boolean, 0, 0};
  if (base == "TINYINT" || base == "SMALLINT" || base == "UTINYINT") return {K::int16, 0, 0};
  if (base == "INTEGER" || base == "USMALLINT") return {K::int32, 0, 0};
  if (base == "BIGINT" || base == "UINTEGER") return {K::int64, 0, 0};
  // UBIGINT and the 128-bit widths exceed int64, the same as MySQL's BIGINT
  // UNSIGNED and ClickHouse's UInt64.
  if (base == "UBIGINT" || base == "HUGEINT" || base == "UHUGEINT") return {K::decimal, 0, 0};
  if (base == "FLOAT" || base == "REAL") return {K::float32, 0, 0};
  if (base == "DOUBLE") return {K::float64, 0, 0};
  if (base == "DECIMAL" || base == "NUMERIC") return {K::decimal, arg(0), arg(1)};
  if (base == "VARCHAR" || base == "TEXT" || base == "STRING") return {K::string, 0, 0};
  if (base == "BLOB" || base == "BYTEA") return {K::binary, 0, 0};
  if (base == "UUID") return {K::uuid, 0, 0};
  if (base == "DATE") return {K::date, 0, 0};
  if (base == "TIME") return {K::time, 6, 0};
  // DuckDB's TIMESTAMP is a wall clock; TIMESTAMP WITH TIME ZONE is an instant.
  if (base == "TIMESTAMP" || base == "DATETIME") return {K::timestamp, 6, 0};
  if (t.starts_with("TIMESTAMP WITH TIME ZONE") || base == "TIMESTAMPTZ") {
    return {K::timestamptz, 6, 0};
  }
  if (base == "JSON") return {K::json, 0, 0};
  if (base == "INTERVAL") return {K::interval, 0, 0};
  return {K::source_native, 0, 0};
}

// A file read through DuckDB.
//
// DuckDB is a READER here, not a compute engine: every value comes back as text
// and the canonicalisation, digest and sort all happen locally, through the same
// `local_scan` the CSV endpoint uses. That is deliberate — pushing the digest
// down would mean writing and verifying a fourth SQL dialect, and the one thing
// this feature cannot afford is another unverified rendering.
class DuckDbEndpoint final : public IEndpoint {
 public:
  DuckDbEndpoint(DuckDb db, std::string path, std::string table_fn, EndpointKind kind)
      : db_(std::move(db)), path_(std::move(path)), table_fn_(std::move(table_fn)), kind_(kind) {}

  EndpointKind kind() const override { return kind_; }
  std::string describe() const override {
    return std::string(kind_ == EndpointKind::iceberg ? "Iceberg via DuckDB " : "DuckDB ") +
           db_.version() + " (" + path_ + ")";
  }

  Capabilities capabilities() const override {
    // It has real types, and a SQL engine for custom metrics. It cannot compute
    // our digest — nothing is pushed down — and it cannot produce our key order
    // without us sorting, because the ordering must match the comparator exactly.
    return {.describes_types = true,
            .digest_pushdown = false,
            .ordered_scan = false,
            .arbitrary_sql = true};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    return std::vector<QualifiedName>{{"", basename()}};
  }

  std::expected<RelationSchema, Error> describe_relation(const QualifiedName&) override {
    auto r = db_.query("DESCRIBE SELECT * FROM " + table_fn_);
    if (!r) return std::unexpected(r.error());
    RelationSchema s;
    s.engine = kind_;
    s.name = {"", basename()};
    int pos = 1;
    for (const auto& row : r->rows) {
      if (row.size() < 3) continue;
      ColumnInfo c;
      c.name = row[0].value_or("");
      c.native_type = row[1].value_or("");
      c.logical = logical_from_duckdb(c.native_type);
      c.nullable = row[2].value_or("YES") == "YES";
      c.position = pos++;
      s.columns.push_back(std::move(c));
    }
    if (s.columns.empty()) {
      return std::unexpected(
          Error{ErrorClass::config, "'" + path_ + "' produced no columns"});
    }
    // A file declares no key. The schema pass turns that into a blocker naming
    // the remedy, or the typed side's key is adopted.
    return s;
  }

  std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) override {
    auto rows = read_all();
    if (!rows) return std::unexpected(rows.error());
    return local_sorted_scan(plan, rows->columns, source(*rows));
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    auto rows = read_all();
    if (!rows) return std::unexpected(rows.error());
    return local_fetch(plan, rows->columns, source(*rows), keys);
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string& sql) override {
    // `lb_src` is the file, so a declared metric can be written against a name
    // rather than against a table function whose spelling depends on the format.
    auto r = db_.query("WITH lb_src AS (SELECT * FROM " + table_fn_ + ") " + sql);
    if (!r) return std::unexpected(r.error());
    return r->rows;
  }

 private:
  std::string basename() const {
    const auto slash = path_.find_last_of('/');
    return slash == std::string::npos ? path_ : path_.substr(slash + 1);
  }

  // Every column is cast to VARCHAR in SQL rather than pulled through
  // `duckdb_value_varchar`, which returns nothing at all for TIMESTAMP WITH TIME
  // ZONE — the whole column came back empty and every row read as different. The
  // cast puts the text conversion where DuckDB defines it, and text is what the
  // canonicaliser wants anyway.
  std::expected<DuckDb::Rows, Error> read_all() {
    auto schema = describe_relation({});
    if (!schema) return std::unexpected(schema.error());
    std::string select;
    for (const auto& c : schema->columns) {
      std::string q = "\"";
      for (const char ch : c.name) {
        if (ch == '"') q.push_back('"');
        q.push_back(ch);
      }
      q += "\"";
      select += (select.empty() ? "" : ", ") + ("CAST(" + q + " AS VARCHAR) AS " + q);
    }
    return db_.query("SELECT " + select + " FROM " + table_fn_);
  }

  static RowSource source(DuckDb::Rows& rows) {
    auto at = std::make_shared<std::size_t>(0);
    return [&rows, at](std::vector<std::optional<std::string>>& row)
               -> std::expected<bool, Error> {
      if (*at >= rows.rows.size()) return false;
      row = rows.rows[(*at)++];
      return true;
    };
  }

  DuckDb db_;
  std::string path_;
  std::string table_fn_;
  EndpointKind kind_;
};

}  // namespace

std::expected<std::unique_ptr<IEndpoint>, Error> make_duckdb_endpoint(const EndpointSpec& spec) {
  // An Iceberg table is a directory, so it is chosen by kind; everything else is
  // a file and is chosen by extension.
  std::string table_fn;
  if (spec.kind == EndpointKind::iceberg) {
    table_fn = duckdb_iceberg_scan(spec.path);
  } else {
    auto fn = duckdb_table_function(spec.path);
    if (!fn) return std::unexpected(fn.error());
    table_fn = *fn;
  }
  auto db = DuckDb::open();
  if (!db) return std::unexpected(db.error());
  for (const auto& stmt : session_setup(EndpointKind::duckdb)) {
    if (auto r = db->query(stmt); !r) return std::unexpected(r.error());
  }
  // Object storage, when the URI needs it. Extensions are autoloaded from
  // extensions.duckdb.org unless the build bundled them, so an offline host
  // fails here with DuckDB's own message rather than at the first scan.
  if (spec.path.rfind("s3://", 0) == 0 || spec.kind == EndpointKind::iceberg) {
    for (const auto& stmt : duckdb_s3_setup(spec.region, spec.s3_endpoint, spec.access_key_id,
                                            spec.secret_access_key, spec.session_token,
                                            spec.path_style)) {
      if (auto r = db->query(stmt); !r) return std::unexpected(r.error());
    }
  }
  auto ep = std::make_unique<DuckDbEndpoint>(std::move(*db), spec.path, table_fn, spec.kind);
  // Prove the file is readable now rather than at the first scan, so an
  // unreadable path or a missing extension is reported as what it is.
  if (auto r = ep->describe_relation({}); !r) return std::unexpected(r.error());
  return ep;
}

}  // namespace lb::recon
