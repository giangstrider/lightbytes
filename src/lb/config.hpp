#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"
#include "lb/schema.hpp"

namespace lb {

// Pipeline configuration (DESIGN.md §12): one TOML file + env overrides.
// M0 scope: parse + semantic validation, consumed by `lightbytes check`.

struct SourcePostgres {
  std::string dsn;
  std::string publication;
  std::string slot;
};

struct SourceMysql {
  std::string host = "127.0.0.1";
  std::uint16_t port = 3306;
  std::string user;
  std::string password;
  // Optional: restricts the connection's default database, not what is replicated.
  // The binlog is server-wide, so table selection is client-side via [tables].
  std::string database;
  // Must be unique among everything replicating from this server; a collision makes
  // the server disconnect one of them, intermittently.
  std::uint32_t server_id = 0;
  std::string tls = "preferred";
  std::string tls_ca_file;
};

struct PipelineSection {
  // The name this pipeline is known by in the destination: the key for the
  // progress row, the snapshot ledger, `status`, and the heartbeat.
  //
  // Empty means "use the Postgres slot name", which is what every existing
  // deployment is already keyed by — so this can be introduced without
  // migrating anyone. Sources with no slot to borrow a name from must set it.
  std::string name;
};

struct SinkPostgres {
  std::string dsn;
};

struct SinkSnowflake {
  std::string account;
  std::string user;
  std::string key_file;
  std::string database;
  std::string schema;
  std::string stage;
  std::string mode = "file";  // file | streaming
  std::string merge_interval = "5m";
};

struct SinkS3 {
  std::string bucket;
  std::string prefix;
  std::string region = "us-east-1";
  // Empty means real S3. Set for an S3-compatible service (MinIO, or GCS's XML
  // interoperability endpoint).
  std::string endpoint;
  // "auto" derives it from whether an endpoint was given — a custom endpoint is
  // usually a bare host or IP, where a bucket-prefixed hostname does not resolve.
  std::string addressing = "auto";  // auto | path | virtual
  // Empty falls back to AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY /
  // AWS_SESSION_TOKEN, so credentials need not be written into a config file.
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;
};

struct SinkClickHouse {
  std::string url = "http://127.0.0.1:8123";
  std::string database = "cdc";
  std::string user = "default";
  // Empty falls back to LB_CLICKHOUSE_PASSWORD.
  std::string password;
};

struct SinkBigQuery {
  std::string project;
  std::string dataset = "cdc";
  // Path to a service-account JSON key. Empty falls back to
  // GOOGLE_APPLICATION_CREDENTIALS, which is the variable every other Google tool reads.
  std::string credentials_file;
  // GCS staging. The bucket must be in the same region as the dataset — a load job across
  // regions fails, and the message names neither.
  std::string staging_bucket;
  std::string staging_prefix = "lightbytes/";
  // GCS HMAC keys, for the S3-compatible XML upload path. Empty falls back to
  // LB_GCS_ACCESS_KEY / LB_GCS_SECRET_KEY.
  std::string hmac_access_key;
  std::string hmac_secret_key;
};

struct SinkDatabricks {
  // e.g. "https://dbc-1234abcd-5678.cloud.databricks.com"
  std::string workspace_url;
  std::string warehouse_id;
  std::string catalog = "main";
  std::string schema_name = "cdc";
  // Personal access token. Empty falls back to LB_DATABRICKS_TOKEN.
  std::string token;
  // A Unity Catalog volume path for staging, e.g. "/Volumes/main/cdc/staging".
  std::string volume_path;
};

struct SinkIceberg {
  // Object store holding the table.
  std::string bucket;
  std::string prefix = "warehouse";
  std::string region = "us-east-1";
  std::string endpoint;              // set for MinIO and other S3-compatible stores
  std::string addressing = "auto";   // auto | path | virtual
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;

  // "filesystem" commits by conditional PUT on the metadata pointer and needs no service;
  // "rest" delegates atomicity to an Iceberg REST catalog.
  std::string catalog = "filesystem";
  std::string namespace_ = "cdc";
  std::string table;
  // REST only.
  std::string rest_uri;
  std::string rest_token;
  std::string warehouse;
  // Stable across restarts on purpose: a fresh uuid each start would make every run look like
  // a different table to a reader that caches by uuid.
  std::string table_uuid;

  // How an update or a delete is expressed. This is the single most consequential choice for
  // this sink and it cannot be changed for a table that already has data, because readers
  // resolve whatever delete files they find — so the option is required rather than defaulted
  // silently, and `check` explains the trade.
  //
  //   "equality"      — a file of KEY VALUES per change. Cheapest to write (no read of the
  //                     table at all, which is why Flink does it) and the only mode a CDC
  //                     pipeline can sustain at a high change rate. Worst to read: every reader
  //                     anti-joins on key against every newer delete file. LEAST PORTABLE —
  //                     pyiceberg cannot read these at all (apache/iceberg#6568).
  //   "position"      — a file of (data file, row position) per change. Cheap to read, widely
  //                     supported. Needs to know where the old row physically lives.
  //   "copy-on-write" — rewrite every data file containing an affected row. Universally
  //                     readable, zero read overhead, and write amplification proportional to
  //                     file size rather than change volume.
  std::string delete_mode = "equality";

  // Where this table's files live within the bucket.
  std::string table_prefix() const {
    std::string p = prefix;
    if (!p.empty() && p.back() == '/') p.pop_back();
    return (p.empty() ? "" : p + "/") + namespace_ + "/" + table;
  }
};

// Whether a delete mode is implemented, and what it needs if not. Separate from validation so
// `check` can explain the trade to an operator rather than only refusing a bad value.
struct DeleteModeSupport {
  bool known = false;
  bool implemented = false;
  std::string note;
};
DeleteModeSupport iceberg_delete_mode_support(const std::string& mode);

struct TablesConfig {
  std::vector<std::string> include;
  std::vector<std::string> exclude;
  // table -> excluded columns (projection pushdown via publication column lists)
  std::map<std::string, std::vector<std::string>> column_excludes;
};

struct Limits {
  std::string memory = "auto";
};

struct HeartbeatConfig {
  // On by default. A quiet publication that never acknowledges anything leaves
  // the slot pinning WAL that unrelated activity generated — the classic
  // CDC-caused disk-full — so the safe setting is the one you get for free.
  // The cost is one ~100-byte WAL record per interval on the source.
  // "0" or "off" disables it.
  std::string interval = "30s";
};

struct RecoveryConfig {
  // What `run` does when the slot's WAL is gone (DESIGN §6.3). "resnapshot"
  // rebuilds every published table and restarts CDC from a fresh slot; "fail"
  // stops with the remediation and leaves it to an operator. Rebuilding destroys
  // nothing — each table's previous copy is kept aside (invariant 6) — which is
  // what makes the automatic choice the safe default.
  //
  // The default below is the Postgres-sink one. It is downgraded to "fail" at
  // load for any other sink, because rebuilding means COPYing into a Postgres
  // destination and an object store has no table to rebuild in place. An
  // explicit "resnapshot" on such a sink is a config error rather than a silent
  // downgrade — that is an operator relying on a recovery they do not have, and
  // the time to find out is not while the slot is already gone.
  std::string on_slot_invalidation = "resnapshot";
  // Whether the file actually said so. The default has to depend on the sink —
  // rebuilding needs a Postgres destination to COPY into, so it is not available
  // to an object store — and a config that never asked for `resnapshot` must not
  // be refused for the default it did not choose. An EXPLICIT one still is,
  // because that is an operator believing in a recovery they do not have.
  bool on_slot_invalidation_explicit = false;
};

// Reconciliation (DESIGN §17.9). Every field is optional: with no [recon]
// section at all, the left endpoint is the configured source and the right is
// the configured sink, so an existing deployment reconciles with no new
// configuration.
struct ReconEndpointConfig {
  std::string kind;  // postgres | mysql | clickhouse | csv | parquet | …
  std::string dsn;
  std::string host;
  std::uint16_t port = 0;
  std::string user;
  std::string password;
  std::string database;
  std::string url;
  std::string path;
  std::string tls = "preferred";
  std::string tls_ca_file;
  // Qualifies an unqualified table name. The Postgres search path is never
  // consulted: recon says which schema it read.
  std::string schema;
};

struct ReconTableConfig {
  std::string left;   // "public.orders"
  std::string right;  // "ORDERS" — empty means the same name
  // Overrides both sides' keys, for a destination that declares none.
  std::vector<std::string> key;
  std::vector<std::string> exclude_columns;
  // Without this, a float column is reported and left out of the comparison
  // rather than compared exactly — which would report drift on every healthy
  // pipeline (DESIGN §17.4).
  std::string float_tolerance;
  std::string where;
};

// A declared metric pair. Custom SQL is run verbatim on each side and compared
// as a result set under the canonical rendering, so a one-row aggregate and a
// thousand-row GROUP BY work identically.
struct ReconMetricConfig {
  std::string name;
  std::string left;
  std::string right;
  std::string compare = "exact";  // exact | tolerance:<n> | pct:<n>
};

struct ReconConfig {
  std::optional<ReconEndpointConfig> left;
  std::optional<ReconEndpointConfig> right;
  std::vector<ReconTableConfig> tables;
  std::vector<ReconMetricConfig> metrics;
  // Warehouses upper-case everything, so column names match case-insensitively
  // unless told otherwise.
  bool case_sensitive = false;
  bool json_as_text = false;

  // The entry for a table, matched on either side's name. Null when none is
  // declared, which is the normal case.
  const ReconTableConfig* find(std::string_view table) const;
};

struct Config {
  SourceKind source_kind = SourceKind::postgres;
  // Valid when source_kind == postgres. Stays a concrete member rather than a
  // variant while there is only one source: the accessor below is what other
  // sources will change, so the call sites move once, not twice.
  SourcePostgres source;
  // Valid when source_kind == mysql.
  SourceMysql source_mysql;
  PipelineSection pipeline;
  std::optional<SinkPostgres> sink_postgres;
  std::optional<SinkSnowflake> sink_snowflake;
  std::optional<SinkS3> sink_s3;
  std::optional<SinkClickHouse> sink_clickhouse;
  std::optional<SinkBigQuery> sink_bigquery;
  std::optional<SinkDatabricks> sink_databricks;
  std::optional<SinkIceberg> sink_iceberg;
  TablesConfig tables;
  Limits limits;
  HeartbeatConfig heartbeat;
  RecoveryConfig recovery;
  ReconConfig recon;

  static std::expected<Config, Error> load(const std::string& path);
  // Same, for a config that lives in memory rather than on disk — a pipeline
  // registered through the control plane has TOML and no file. `label` only
  // names it in error messages.
  static std::expected<Config, Error> parse_toml(std::string_view text,
                                                const std::string& label = "config");

  // Semantic checks that need no network: required fields, slot name syntax,
  // at least one sink, parsable memory limit, known snowflake mode.
  std::expected<void, Error> validate() const;

  // Every sink this Config can hold, as (name, configured), in one list.
  //
  // There is exactly one enumeration of the sinks and everything that has to walk
  // them uses it — the "exactly one sink" validation, and recon's endpoint
  // resolution. That is the point: a sink added to this struct and not to the
  // list makes `validate()` refuse to start, loudly, on the next run. Two
  // separate lists is how recon came to answer "no sink is configured to
  // reconcile against" for a pipeline that plainly had one.
  std::vector<std::pair<std::string_view, bool>> sink_table() const;

  // The name of the one configured sink, or "" when none is. Never guesses when
  // several are set — `validate()` refuses that case before anyone can ask.
  std::string_view configured_sink() const;

  // The single identity everything in the destination is keyed by. Defaults to
  // the slot name so existing progress rows keep matching.
  const std::string& pipeline_id() const {
    return pipeline.name.empty() ? source.slot : pipeline.name;
  }

  // The Postgres source settings. Asserted rather than checked because
  // `validate()` has already rejected a config whose kind and settings disagree.
  const SourcePostgres& pg_source() const { return source; }
  const SourceMysql& mysql_source() const { return source_mysql; }
};

// "auto" -> nullopt; otherwise parses "512MiB" / "4GiB" / "1073741824" into bytes.
std::expected<std::optional<std::uint64_t>, Error> parse_memory_limit(const std::string& text);

// "30s" / "5m" / "2h" / bare seconds. "0" and "off" both mean disabled, which
// the caller sees as a zero duration. `field` only names the setting in errors.
std::expected<std::chrono::seconds, Error> parse_duration(const std::string& text,
                                                          std::string_view field);

bool is_valid_slot_name(const std::string& name);

}  // namespace lb
