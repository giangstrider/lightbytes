#include "lb/sink/sink.hpp"

#include <utility>

#include "lb/config.hpp"
#include "lb/sink/postgres.hpp"
#include <cstdio>

#include "lb/sink/bigquery.hpp"
#include "lb/sink/clickhouse.hpp"
#include "lb/sink/databricks.hpp"
#include "lb/sink/iceberg.hpp"
#include "lb/sink/snowflake.hpp"
#include "lb/sink/s3.hpp"

namespace lb::sink {

std::expected<std::unique_ptr<ISink>, Error> make_sink(const Config& cfg,
                                                      std::string pipeline_id) {
  if (cfg.sink_postgres) {
    auto s = PostgresSink::open(cfg.sink_postgres->dsn, std::move(pipeline_id));
    if (!s) return std::unexpected(s.error());
    return std::make_unique<PostgresSink>(std::move(*s));
  }
  if (cfg.sink_s3) {
    S3Config s3;
    s3.bucket = cfg.sink_s3->bucket;
    s3.region = cfg.sink_s3->region;
    s3.endpoint = cfg.sink_s3->endpoint;
    if (cfg.sink_s3->addressing == "path") s3.path_style = true;
    if (cfg.sink_s3->addressing == "virtual") s3.path_style = false;
    s3.creds.access_key_id = cfg.sink_s3->access_key_id;
    s3.creds.secret_access_key = cfg.sink_s3->secret_access_key;
    s3.creds.session_token = cfg.sink_s3->session_token;
    auto sink = S3Sink::open(std::move(s3), cfg.sink_s3->prefix, std::move(pipeline_id));
    if (!sink) return std::unexpected(sink.error());
    return std::make_unique<S3Sink>(std::move(*sink));
  }
  if (cfg.sink_clickhouse) {
    ClickHouseConfig ch;
    ch.url = cfg.sink_clickhouse->url;
    ch.database = cfg.sink_clickhouse->database;
    ch.user = cfg.sink_clickhouse->user;
    ch.password = cfg.sink_clickhouse->password;
    auto sink = ClickHouseSink::open(std::move(ch), std::move(pipeline_id));
    if (!sink) return std::unexpected(sink.error());
    return std::make_unique<ClickHouseSink>(std::move(*sink));
  }
  // The three warehouse sinks are built and unit-tested but have never run against a live
  // account (see the banners in their headers). They ARE reachable, unlike before, because
  // refusing to construct them meant nobody could ever be the first to try — but the
  // experimental status is printed at startup rather than left to be discovered.
  //
  // What is tested for each: every generated statement, every request payload (parsed back by
  // our own JSON parser and cross-checked against Python's), the Parquet journal (pyarrow
  // reads it back), the JWT (pyjwt validates it), and the deterministic file and job names.
  // What is not: whether the service accepts any of it.
  if (cfg.sink_bigquery) {
    auto sink = BigQuerySink::open(*cfg.sink_bigquery, std::move(pipeline_id));
    if (!sink) return std::unexpected(sink.error());
    std::fprintf(stderr,
                 "WARNING: the BigQuery sink is EXPERIMENTAL. Its SQL, payloads, JWT and "
                 "Parquet are unit-tested; no HTTP path has ever been executed against a "
                 "live project. Do not use it as a system of record.\n");
    return std::unique_ptr<ISink>(std::move(*sink));
  }
  if (cfg.sink_databricks) {
    auto sink = DatabricksSink::open(*cfg.sink_databricks, std::move(pipeline_id));
    if (!sink) return std::unexpected(sink.error());
    std::fprintf(stderr,
                 "WARNING: the Databricks sink is EXPERIMENTAL. Its SQL, payloads and Parquet "
                 "are unit-tested; no HTTP path has ever been executed against a live "
                 "workspace. Do not use it as a system of record.\n");
    return std::unique_ptr<ISink>(std::move(*sink));
  }
  if (cfg.sink_iceberg) {
    auto sink = IcebergSink::open(*cfg.sink_iceberg, std::move(pipeline_id));
    if (!sink) return std::unexpected(sink.error());
    return std::unique_ptr<ISink>(std::move(*sink));
  }
  if (cfg.sink_snowflake) {
    SnowflakeConfig sf;
    sf.account = cfg.sink_snowflake->account;
    sf.user = cfg.sink_snowflake->user;
    sf.private_key_path = cfg.sink_snowflake->key_file;
    sf.database = cfg.sink_snowflake->database;
    sf.schema = cfg.sink_snowflake->schema;
    sf.stage_url = cfg.sink_snowflake->stage;
    sf.merge_interval = cfg.sink_snowflake->merge_interval;
    auto sink = SnowflakeSink::open(std::move(sf), std::move(pipeline_id));
    if (!sink) return std::unexpected(sink.error());
    std::fprintf(stderr,
                 "WARNING: the Snowflake sink is EXPERIMENTAL. Its SQL, JWT, SigV4 signing and "
                 "Parquet are unit-tested; no HTTP path has ever been executed against a live "
                 "account. Do not use it as a system of record.\n");
    return std::make_unique<SnowflakeSink>(std::move(*sink));
  }
  return std::unexpected(Error{ErrorClass::config, "no sink configured"});
}

}  // namespace lb::sink
