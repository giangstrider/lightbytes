#include <cstdint>
#include <cstdlib>
#include <string>
#include <utility>

#include "lb/pg/conn.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/scan.hpp"
#include "lb/source/pg_types.hpp"

namespace lb::recon {
namespace {

// `logical_type_from_pg` reports precision 0 for every temporal type, because
// the sinks it was written for render `timestamp` with no precision and do not
// need it. A comparison does: leaving it at 0 makes a Postgres microsecond
// timestamp look like it has *zero* fractional digits, so against a MySQL
// TIMESTAMP(3) it reads as widening when the truth is that three digits are
// being dropped — the verdict inverted.
//
// Refined here rather than in pg_types because that function's answer is
// load-bearing for DDL generation in three sinks, and none of them wants a
// precision suddenly appearing in their column types.
void refine_temporal_precision(LogicalType& t, std::int32_t typmod) {
  switch (t.kind) {
    case LogicalKind::time:
    case LogicalKind::timestamp:
    case LogicalKind::timestamptz:
      // For these, typmod IS the fractional-second digits, and -1 means the
      // default, which Postgres documents as microseconds.
      t.precision = typmod < 0 ? 6 : typmod;
      return;
    default:
      return;
  }
}

class PostgresEndpoint final : public IEndpoint {
 public:
  explicit PostgresEndpoint(pg::Conn conn, std::string default_ns)
      : conn_(std::move(conn)), default_ns_(std::move(default_ns)) {}

  EndpointKind kind() const override { return EndpointKind::postgres; }

  std::string describe() const override {
    const int v = conn_.server_version_num();
    return "PostgreSQL " + std::to_string(v / 10000) + "." + std::to_string(v % 100);
  }

  Capabilities capabilities() const override {
    return {.describes_types = true,
            .digest_pushdown = true,
            .ordered_scan = true,
            .arbitrary_sql = true,
            .declares_keys = true};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    auto res = conn_.query(
        "SELECT n.nspname, c.relname FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind IN ('r','p','v','m') "
        "AND n.nspname NOT IN ('pg_catalog','information_schema') "
        "AND n.nspname NOT LIKE 'pg_toast%' ORDER BY 1, 2");
    if (!res) return std::unexpected(res.error());
    std::vector<QualifiedName> out;
    out.reserve(static_cast<std::size_t>(res->rows()));
    for (int r = 0; r < res->rows(); ++r) {
      out.push_back({std::string(res->get(r, 0)), std::string(res->get(r, 1))});
    }
    return out;
  }

  std::expected<RelationSchema, Error> describe_relation(const QualifiedName& name) override {
    const std::string ns = name.ns.empty() ? default_ns_ : name.ns;

    auto cols = conn_.query(
        "SELECT a.attname, a.atttypid, a.atttypmod, a.attnotnull, "
        "       format_type(a.atttypid, a.atttypmod), coalesce(co.collname, ''), a.attnum "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "LEFT JOIN pg_collation co ON co.oid = a.attcollation "
        "WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped "
        "ORDER BY a.attnum",
        {ns, name.name});
    if (!cols) return std::unexpected(cols.error());
    if (cols->rows() == 0) {
      return std::unexpected(Error{ErrorClass::config,
                                   "relation " + ns + "." + name.name + " does not exist, or "
                                   "this role cannot see its columns"});
    }

    RelationSchema schema;
    schema.engine = EndpointKind::postgres;
    schema.name = {ns, name.name};
    for (int r = 0; r < cols->rows(); ++r) {
      ColumnInfo ci;
      ci.name = std::string(cols->get(r, 0));
      const auto oid = static_cast<std::uint32_t>(
          std::strtoul(std::string(cols->get(r, 1)).c_str(), nullptr, 10));
      const auto typmod = static_cast<std::int32_t>(
          std::strtol(std::string(cols->get(r, 2)).c_str(), nullptr, 10));
      ci.logical = source::logical_type_from_pg(oid, typmod);
      refine_temporal_precision(ci.logical, typmod);
      ci.nullable = cols->get(r, 3) != "t";
      ci.native_type = std::string(cols->get(r, 4));
      ci.collation = std::string(cols->get(r, 5));
      ci.position = static_cast<int>(std::strtol(std::string(cols->get(r, 6)).c_str(), nullptr, 10));
      schema.columns.push_back(std::move(ci));
    }

    // The replica identity index when one is set, else the primary key. That
    // order matters: the replica identity is what the source actually ships as
    // the key, so it is what a comparison of a replicated table must join on.
    auto keys = conn_.query(
        "SELECT a.attname, i.indisreplident FROM pg_index i "
        "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        "WHERE i.indexrelid = ("
        "  SELECT i2.indexrelid FROM pg_index i2 "
        "  JOIN pg_class c2 ON c2.oid = i2.indrelid "
        "  JOIN pg_namespace n2 ON n2.oid = c2.relnamespace "
        "  WHERE n2.nspname = $1 AND c2.relname = $2 "
        "    AND (i2.indisprimary OR i2.indisreplident) AND i2.indisvalid "
        "  ORDER BY i2.indisreplident DESC LIMIT 1) "
        "ORDER BY array_position(i.indkey, a.attnum)",
        {ns, name.name});
    if (!keys) return std::unexpected(keys.error());
    for (int r = 0; r < keys->rows(); ++r) {
      schema.key_columns.emplace_back(keys->get(r, 0));
      if (r == 0) {
        schema.key_source = keys->get(r, 1) == "t" ? "replica identity" : "primary key";
      }
    }
    for (auto& c : schema.columns) {
      for (const auto& k : schema.key_columns) {
        if (c.name == k) c.is_key = true;
      }
    }
    return schema;
  }

  std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) override {
    return make_keyset_cursor(EndpointKind::postgres, plan, pager());
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    auto sql = build_fetch_sql(EndpointKind::postgres, plan, keys);
    if (!sql) return std::unexpected(sql.error());
    return pager()(*sql);
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string& sql) override {
    return pager()(sql);
  }

  // REPEATABLE READ, not SERIALIZABLE: recon only reads, so the extra predicate
  // locking would buy nothing and could make a read-only scan abort with a
  // serialization failure — a scan that fails because it was too careful.
  //
  // READ ONLY as well, so a mistake in a generated statement cannot write. The
  // canonical expressions are ours, but this is the one place the engine can be
  // told that reconciliation never modifies anything, and saying it costs nothing.
  std::expected<void, Error> begin_consistent_scan() override {
    if (in_snapshot_) return {};
    if (auto r = conn_.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); !r) {
      return std::unexpected(r.error());
    }
    in_snapshot_ = true;
    return {};
  }

  void end_consistent_scan() override {
    if (!in_snapshot_) return;
    in_snapshot_ = false;
    // ROLLBACK rather than COMMIT: nothing was written, and a rollback cannot fail
    // for a reason worth reporting. Ignored deliberately — the scan's answer is
    // already computed, and turning "the snapshot could not be released" into the
    // comparison's verdict would be reporting the wrong thing.
    (void)conn_.query("ROLLBACK");
  }

 private:
  PageFn pager() {
    return [this](const std::string& sql)
               -> std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> {
      auto res = conn_.query(sql);
      if (!res) return std::unexpected(res.error());
      std::vector<std::vector<std::optional<std::string>>> out;
      out.reserve(static_cast<std::size_t>(res->rows()));
      for (int r = 0; r < res->rows(); ++r) {
        std::vector<std::optional<std::string>> row;
        row.reserve(static_cast<std::size_t>(res->cols()));
        for (int c = 0; c < res->cols(); ++c) {
          row.push_back(res->is_null(r, c) ? std::nullopt
                                           : std::optional<std::string>(res->get(r, c)));
        }
        out.push_back(std::move(row));
      }
      return out;
    };
  }

  pg::Conn conn_;
  std::string default_ns_;
  bool in_snapshot_ = false;
};

}  // namespace

std::expected<std::unique_ptr<IEndpoint>, Error> make_postgres_endpoint(const EndpointSpec& spec) {
  auto conn = pg::Conn::connect(spec.dsn, ErrorClass::source_connectivity);
  if (!conn) return std::unexpected(conn.error());
  // Applied before anything is read, so a canonical expression cannot be
  // evaluated against a session the caller has not pinned.
  for (const auto& stmt : session_setup(EndpointKind::postgres)) {
    if (auto r = conn->query(stmt); !r) return std::unexpected(r.error());
  }
  return std::make_unique<PostgresEndpoint>(
      std::move(*conn), spec.default_ns.empty() ? "public" : spec.default_ns);
}

}  // namespace lb::recon
