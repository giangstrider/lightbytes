#include "lb/recon/endpoint.hpp"

#include <cstdint>
#include <cstdio>
#include <cstdlib>

#include "lb/config.hpp"
#include "lb/recon/duckdb_api.hpp"
#include "lb/recon/endpoints_impl.hpp"

namespace lb::recon {
namespace {

Error unsupported(EndpointKind kind, std::string_view phase) {
  return Error{ErrorClass::config,
               "endpoint kind '" + std::string(to_string(kind)) +
                   "' is not available yet (lands in phase " + std::string(phase) +
                   ", DESIGN §14)"};
}

}  // namespace

std::string_view to_string(EndpointKind kind) {
  switch (kind) {
    case EndpointKind::postgres: return "postgres";
    case EndpointKind::mysql: return "mysql";
    case EndpointKind::clickhouse: return "clickhouse";
    case EndpointKind::snowflake: return "snowflake";
    case EndpointKind::bigquery: return "bigquery";
    case EndpointKind::databricks: return "databricks";
    case EndpointKind::s3: return "s3";
    case EndpointKind::csv: return "csv";
    case EndpointKind::parquet: return "parquet";
    case EndpointKind::duckdb: return "duckdb";
    case EndpointKind::iceberg: return "iceberg";
  }
  return "?";
}

std::optional<EndpointKind> endpoint_kind_from_string(std::string_view text) {
  if (text == "postgres" || text == "postgresql") return EndpointKind::postgres;
  if (text == "mysql") return EndpointKind::mysql;
  if (text == "clickhouse") return EndpointKind::clickhouse;
  if (text == "snowflake") return EndpointKind::snowflake;
  if (text == "bigquery") return EndpointKind::bigquery;
  if (text == "databricks") return EndpointKind::databricks;
  if (text == "s3") return EndpointKind::s3;
  if (text == "csv" || text == "tsv") return EndpointKind::csv;
  if (text == "parquet") return EndpointKind::parquet;
  if (text == "json" || text == "ndjson" || text == "xlsx") return EndpointKind::duckdb;
  if (text == "duckdb") return EndpointKind::duckdb;
  if (text == "iceberg") return EndpointKind::iceberg;
  return std::nullopt;
}

QualifiedName QualifiedName::parse(std::string_view text) {
  const auto dot = text.find('.');
  if (dot == std::string_view::npos) return {"", std::string(text)};
  return {std::string(text.substr(0, dot)), std::string(text.substr(dot + 1))};
}

std::expected<EndpointSpec, Error> EndpointSpec::from_source(const Config& cfg) {
  EndpointSpec s;
  switch (cfg.source_kind) {
    case SourceKind::postgres:
      s.kind = EndpointKind::postgres;
      s.dsn = cfg.pg_source().dsn;
      s.default_ns = "public";
      return s;
    case SourceKind::mysql: {
      const auto& m = cfg.mysql_source();
      s.kind = EndpointKind::mysql;
      s.host = m.host;
      s.port = m.port;
      s.user = m.user;
      s.password = m.password;
      s.database = m.database;
      s.tls = m.tls;
      s.tls_ca_file = m.tls_ca_file;
      s.default_ns = m.database;
      return s;
    }
  }
  return std::unexpected(Error{ErrorClass::config, "unknown source kind"});
}

std::expected<EndpointSpec, Error> EndpointSpec::from_sink(const Config& cfg) {
  EndpointSpec s;
  if (cfg.sink_postgres) {
    s.kind = EndpointKind::postgres;
    s.dsn = cfg.sink_postgres->dsn;
    s.default_ns = "public";
    return s;
  }
  if (cfg.sink_clickhouse) {
    s.kind = EndpointKind::clickhouse;
    s.url = cfg.sink_clickhouse->url;
    s.user = cfg.sink_clickhouse->user;
    s.password = cfg.sink_clickhouse->password;
    if (s.password.empty()) {
      if (const char* env = std::getenv("LB_CLICKHOUSE_PASSWORD")) s.password = env;
    }
    s.database = cfg.sink_clickhouse->database;
    s.default_ns = cfg.sink_clickhouse->database;
    return s;
  }
  if (cfg.sink_iceberg) {
    const auto& i = *cfg.sink_iceberg;
    s.kind = EndpointKind::iceberg;
    // The layout the sink writes: <prefix>/<namespace>/<table> in the bucket.
    // Taken from the config's own accessor so the two cannot drift.
    s.path = "s3://" + i.bucket + "/" + i.table_prefix();
    s.region = i.region;
    s.s3_endpoint = i.endpoint;
    s.access_key_id = i.access_key_id;
    s.secret_access_key = i.secret_access_key;
    s.session_token = i.session_token;
    // A custom endpoint is usually a bare host or IP, where a bucket-prefixed
    // hostname does not resolve — the same reasoning the S3 sink's `addressing`
    // setting encodes.
    s.path_style = i.addressing == "path" || (i.addressing == "auto" && !i.endpoint.empty());
    s.default_ns = i.namespace_;
    return s;
  }
  // Anything past here is a sink recon cannot read yet. The message has to say
  // WHICH — "no sink is configured" for a pipeline that plainly has one sends the
  // reader to their config file instead of to the gap, and it is what this said
  // for Iceberg until Iceberg was added above.
  //
  // `configured_sink()` walks the one shared enumeration in `Config`, so a sink
  // added there and not handled here still reports itself accurately rather than
  // vanishing.
  const std::string_view name = cfg.configured_sink();
  if (name.empty()) {
    return std::unexpected(Error{ErrorClass::config, "no sink is configured to reconcile against"});
  }
  const auto kind = endpoint_kind_from_string(name);
  return std::unexpected(Error{
      ErrorClass::config,
      "the configured sink is '" + std::string(name) +
          "', which recon cannot read back yet" +
          (kind ? "" : " (and has no endpoint kind at all)") +
          ". Point --right at it directly if it is reachable another way, or exclude "
          "this pipeline from reconciliation"});
}

std::expected<std::pair<EndpointSpec, QualifiedName>, Error> EndpointSpec::parse_uri(
    std::string_view uri) {
  const auto scheme_end = uri.find("://");
  if (scheme_end == std::string_view::npos) {
    return std::unexpected(Error{
        ErrorClass::config,
        "endpoint '" + std::string(uri) +
            "' is not a URI; expected e.g. postgres://user@host/db#public.orders"});
  }
  const auto scheme = uri.substr(0, scheme_end);
  auto rest = uri.substr(scheme_end + 3);

  const auto kind = endpoint_kind_from_string(scheme);
  if (!kind) {
    return std::unexpected(
        Error{ErrorClass::config, "unknown endpoint scheme '" + std::string(scheme) + "'"});
  }

  // The fragment names the relation. Split before anything else so a '#' in a
  // password cannot be mistaken for it — which is why it is documented as
  // needing config rather than a URI.
  QualifiedName relation;
  if (const auto hash = rest.find('#'); hash != std::string_view::npos) {
    relation = QualifiedName::parse(rest.substr(hash + 1));
    rest = rest.substr(0, hash);
  }

  EndpointSpec s;
  s.kind = *kind;

  if (*kind == EndpointKind::iceberg) {
    // iceberg://bucket/prefix/ns/table — rewritten to the s3 URI DuckDB wants.
    s.path = "s3://" + std::string(rest);
    return std::make_pair(std::move(s), std::move(relation));
  }
  if (*kind == EndpointKind::csv || *kind == EndpointKind::parquet ||
      *kind == EndpointKind::duckdb) {
    // csv:///data/orders.csv — the empty authority leaves a leading slash, which
    // is the absolute path. csv://orders.csv is relative.
    s.path = std::string(rest);
    return std::make_pair(std::move(s), std::move(relation));
  }

  std::string_view userinfo;
  std::string_view hostpath = rest;
  if (const auto at = rest.rfind('@'); at != std::string_view::npos) {
    userinfo = rest.substr(0, at);
    hostpath = rest.substr(at + 1);
  }
  if (!userinfo.empty()) {
    const auto colon = userinfo.find(':');
    if (colon == std::string_view::npos) {
      s.user = std::string(userinfo);
    } else {
      s.user = std::string(userinfo.substr(0, colon));
      s.password = std::string(userinfo.substr(colon + 1));
    }
  }

  std::string_view hostport = hostpath;
  if (const auto slash = hostpath.find('/'); slash != std::string_view::npos) {
    hostport = hostpath.substr(0, slash);
    s.database = std::string(hostpath.substr(slash + 1));
  }
  if (const auto colon = hostport.rfind(':'); colon != std::string_view::npos) {
    s.host = std::string(hostport.substr(0, colon));
    s.port = static_cast<std::uint16_t>(
        std::strtoul(std::string(hostport.substr(colon + 1)).c_str(), nullptr, 10));
  } else {
    s.host = std::string(hostport);
  }

  switch (*kind) {
    case EndpointKind::postgres:
      // Hand the URI back to libpq rather than reassembling it: it already knows
      // every parameter, and a hand-built DSN loses the ones we did not parse.
      s.dsn = std::string(rest.substr(0, rest.size()));
      s.dsn = "postgresql://" + s.dsn;
      s.default_ns = "public";
      break;
    case EndpointKind::mysql:
      if (s.port == 0) s.port = 3306;
      s.default_ns = s.database;
      break;
    case EndpointKind::clickhouse:
      s.url = "http://" + std::string(hostport);
      if (s.database.empty()) s.database = "default";
      s.default_ns = s.database;
      break;
    default:
      return std::unexpected(unsupported(*kind, "R4/R5"));
  }
  return std::make_pair(std::move(s), std::move(relation));
}

std::expected<std::unique_ptr<IEndpoint>, Error> make_endpoint(const EndpointSpec& spec) {
  switch (spec.kind) {
    case EndpointKind::postgres: return make_postgres_endpoint(spec);
    case EndpointKind::mysql: return make_mysql_endpoint(spec);
    case EndpointKind::clickhouse: return make_clickhouse_endpoint(spec);
    // CSV and Parquet have built-in readers and work in a static binary, which
    // cannot `dlopen` anything; JSON, xlsx and Iceberg are DuckDB's. A local
    // Parquet file therefore reads natively by default and `duckdb://` names the
    // other reader explicitly — which is what lets the rig require the two to
    // agree about the same file, the same gate the CSV reader is held to.
    case EndpointKind::csv: return make_csv_endpoint(spec);
    case EndpointKind::parquet: {
      // An object store is DuckDB's; it already has the credential plumbing.
      const bool remote =
          spec.path.rfind("s3://", 0) == 0 || spec.path.rfind("http", 0) == 0;
      if (!remote) {
        auto native = make_parquet_endpoint(spec);
        if (native) return native;
        // Fall back only for a shape the built-in reader REFUSES — dictionary
        // encoding (pyarrow's default for strings, so the common case rather
        // than an exotic one), a nested schema, a NANOS timestamp. Those are
        // `decode`. A file that is missing or unreadable is `config`, and
        // handing that to DuckDB replaces "cannot open '<path>'" with a pattern
        // error naming a glob nobody typed.
        //
        // Which reader ran is never hidden: `describe()` says "Parquet (…)" or
        // "DuckDB <version> (…)" and that string heads every report. It has to
        // be visible, or the rig's "both readers agree about this file" phase
        // could be comparing DuckDB against itself and passing for that reason.
        if (native.error().cls != ErrorClass::decode || !DuckDb::available()) return native;
        // Say why, on stderr so `--json` on stdout is untouched. Without this the
        // fallback is invisible: an operator on a dynamic build sees it work, the
        // same file on the static binary is refused, and nothing ever connected
        // the two. SNAPPY is the usual reason — it is parquet-mr's and DuckDB's
        // default, and only uncompressed and zstd are decoded here.
        std::fprintf(stderr, "note: reading '%s' through DuckDB — %s\n", spec.path.c_str(),
                     native.error().message.c_str());
      }
      return make_duckdb_endpoint(spec);
    }
    case EndpointKind::iceberg:
    case EndpointKind::duckdb: return make_duckdb_endpoint(spec);
    case EndpointKind::s3:
    case EndpointKind::snowflake:
    case EndpointKind::bigquery:
    case EndpointKind::databricks: return std::unexpected(unsupported(spec.kind, "R5"));
  }
  return std::unexpected(Error{ErrorClass::internal, "unhandled endpoint kind"});
}

}  // namespace lb::recon
