#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"
#include "lb/schema.hpp"

namespace lb {
struct Config;
}

namespace lb::recon {

struct ScanPlan;
class IDigestCursor;

// One side of a comparison (DESIGN §17.2).
//
// Deliberately neither ISource nor ISink. Those two stream a change log and
// write; reconciliation reads, symmetrically, from both sides — and half of what
// it must support is neither, since a CSV file is not a CDC source and the S3
// sink is something recon has to read *back*.
//
// R1 declared the schema half; R2 adds `scan()` and `fetch()`. `metric()`
// arrives with R3 rather than being declared here as a pure virtual nothing
// implements: an interface whose methods all return "not implemented" is not a
// seam, it is a promise.

enum class EndpointKind : std::uint8_t {
  postgres,
  mysql,
  clickhouse,
  // Reachable in config and rejected by make_endpoint until their phase lands,
  // so an unsupported endpoint fails by name rather than by parse error.
  snowflake,
  bigquery,
  databricks,
  s3,
  csv,
  parquet,
  duckdb,
  iceberg,
};

std::string_view to_string(EndpointKind kind);
std::optional<EndpointKind> endpoint_kind_from_string(std::string_view text);

struct QualifiedName {
  std::string ns;  // schema, database, or "" where the endpoint has no namespace
  std::string name;

  std::string to_string() const { return ns.empty() ? name : ns + "." + name; }
  bool empty() const { return name.empty(); }

  // "public.orders" -> {public, orders}; "orders" -> {"", orders}. Splits on the
  // FIRST dot, so a name containing dots must be given via config rather than a
  // command line.
  static QualifiedName parse(std::string_view text);
};

// What an endpoint can do. Capability answers rather than an RTTI check, for the
// same reason `ISink::set_redirect` returns bool: a capability is testable and a
// dynamic_cast is not.
struct Capabilities {
  bool describes_types = false;   // has real column types (a CSV does not)
  bool digest_pushdown = false;   // can compute md5() over canonical text in-engine
  bool ordered_scan = false;      // can ORDER BY key columns; otherwise we spill-sort
  bool arbitrary_sql = false;     // custom-query metrics are available
  // Whether the endpoint has any notion of a declared key. A table does; a file
  // does not, and that is different from a table that happens to lack one. The
  // second is worth blocking on — somebody dropped a primary key — while the
  // first is just what a file is, so it adopts the other side's key instead.
  bool declares_keys = false;
};

// A column as an endpoint describes it.
//
// Richer than `ColumnDescriptor` because comparison needs three facts CDC never
// carries: nullability (pgoutput's Relation message does not send it), the
// engine's own spelling of the type (for a report a human can act on), and the
// collation — which is not cosmetic here, see §17.5.
struct ColumnInfo {
  std::string name;
  LogicalType logical;
  std::string native_type;  // "numeric(12,2)", "Decimal(12, 2)", "bigint unsigned"
  bool nullable = true;
  bool is_key = false;
  std::string collation;  // "" = the engine's default
  int position = 0;
};

struct RelationSchema {
  EndpointKind engine = EndpointKind::postgres;
  QualifiedName name;
  std::vector<ColumnInfo> columns;
  // Key columns in key order. Empty means the endpoint declares none, which is a
  // blocker for a data comparison and merely a note for a schema one.
  std::vector<std::string> key_columns;
  // How the key was determined, for the report: "primary key", "replica identity",
  // "ORDER BY", "configured".
  std::string key_source;

  const ColumnInfo* find(std::string_view column, bool case_sensitive = true) const;
};

// How to reach an endpoint. Flat rather than a variant of the existing config
// structs: an endpoint is not a source and not a sink, and borrowing
// `SourcePostgres` would drag a publication and a slot name into something that
// has neither.
struct EndpointSpec {
  EndpointKind kind = EndpointKind::postgres;

  std::string dsn;  // postgres

  std::string host;  // mysql
  std::uint16_t port = 0;
  std::string user;
  std::string password;
  std::string database;
  std::string tls = "preferred";
  std::string tls_ca_file;

  std::string url;  // clickhouse

  std::string path;  // csv / parquet / duckdb; the table URI for iceberg

  // Object-store credentials, for an endpoint that reads through DuckDB's
  // httpfs. Empty means DuckDB's own resolution (env, ~/.aws) applies.
  std::string region;
  std::string s3_endpoint;   // set for MinIO and other S3-compatible stores
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;
  bool path_style = false;

  // Qualifies an unqualified table name. The Postgres search path is not
  // consulted: recon says which schema it read, always.
  std::string default_ns;

  // Built from an existing pipeline, so a configured deployment reconciles with
  // no new configuration at all.
  static std::expected<EndpointSpec, Error> from_source(const Config& cfg);
  static std::expected<EndpointSpec, Error> from_sink(const Config& cfg);

  // "postgres://user:pw@host:5432/db", "mysql://…", "clickhouse://…",
  // "csv:///data/orders.csv". An optional "#public.orders" fragment names the
  // relation and is returned separately — a spec has no opinion about tables.
  static std::expected<std::pair<EndpointSpec, QualifiedName>, Error> parse_uri(
      std::string_view uri);
};

class IEndpoint {
 public:
  virtual ~IEndpoint() = default;

  virtual EndpointKind kind() const = 0;
  // One line for the report header, e.g. "PostgreSQL 16 (app@prod-db:5432)".
  virtual std::string describe() const = 0;
  virtual Capabilities capabilities() const = 0;

  virtual std::expected<std::vector<QualifiedName>, Error> list_relations() = 0;
  virtual std::expected<RelationSchema, Error> describe_relation(const QualifiedName& name) = 0;

  // The ordered (key, digest) stream the comparison consumes. One row at a time,
  // never materialised: this is what keeps a billion-row comparison O(1) in
  // memory.
  virtual std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) = 0;

  // Second pass: full canonical values for a bounded key set, one row per key,
  // key columns first then value columns. Turns "this row differs" into
  // "amount: left=10.50 right=10.5".
  virtual std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) = 0;

  // Runs a statement and returns its rows. The escape hatch metrics need, and
  // the only place recon executes text it did not generate — so callers must
  // check `Capabilities::arbitrary_sql` first, and a file endpoint answers no
  // rather than half-implementing SQL.
  virtual std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string& sql) = 0;

  // Pins one snapshot for the whole scan, where the engine can (DESIGN §17.7).
  //
  // A keyset scan is many round trips. Against a moving table each page sees a
  // different state, so a row that moves across a page boundary between two
  // requests is read twice or not at all — and the report calls that a difference.
  // It is the false positive this axis is most exposed to (§15 risk 7), and it is
  // indistinguishable from real drift by inspection.
  //
  // Two rules for callers, and both have teeth:
  //
  //   1. The scope must be RELEASED before any recheck. A recheck inside the same
  //      snapshot re-reads the same bytes and reports every difference as still
  //      present, which turns the lag-versus-drift verdict into a constant "drift"
  //      — the recheck would look like it ran and mean nothing.
  //   2. It is not free. Postgres holds a transaction open for the length of the
  //      scan, which holds back vacuum on the source; that is why there is a way
  //      to turn it off, and why the default is on anyway.
  //
  // Default: a no-op, which is right for a file — its bytes are not moving — and
  // honest for an engine with no such isolation to offer.
  virtual std::expected<void, Error> begin_consistent_scan() { return {}; }
  virtual void end_consistent_scan() {}
};

std::expected<std::unique_ptr<IEndpoint>, Error> make_endpoint(const EndpointSpec& spec);

}  // namespace lb::recon
