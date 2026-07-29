#include "lb/config.hpp"

#include <cstdlib>

#include "lb/net/tls.hpp"

#include <cctype>
#include <charconv>

#include <toml++/toml.hpp>

namespace lb {

namespace {

std::string get_string(const toml::table& t, std::string_view key) {
  if (const auto* v = t.get_as<std::string>(key)) return **v;
  return {};
}

std::vector<std::string> get_string_array(const toml::table& t, std::string_view key) {
  std::vector<std::string> out;
  if (const auto* arr = t.get_as<toml::array>(key)) {
    for (const auto& e : *arr) {
      if (const auto* s = e.as_string()) out.push_back(**s);
    }
  }
  return out;
}

}  // namespace

std::expected<Config, Error> parse(const toml::table& root, const std::string& path);

std::expected<Config, Error> Config::load(const std::string& path) {
  try {
    return parse(toml::parse_file(path), path);
  } catch (const toml::parse_error& e) {
    return std::unexpected(Error{
        ErrorClass::config,
        "cannot parse " + path + ": " + std::string(e.description())});
  } catch (const std::exception& e) {
    return std::unexpected(
        Error{ErrorClass::config, "cannot read " + path + ": " + e.what()});
  }
}

// Parsing a config held in memory rather than on disk. The control plane needs
// it: a pipeline created entirely through the dashboard has TOML and no file,
// and reporting what it is made of should not require writing one out first —
// least of all on a GET.
std::expected<Config, Error> Config::parse_toml(std::string_view text,
                                               const std::string& label) {
  try {
    return parse(toml::parse(text), label);
  } catch (const toml::parse_error& e) {
    return std::unexpected(Error{ErrorClass::config,
                                 "cannot parse " + label + ": " + std::string(e.description())});
  } catch (const std::exception& e) {
    return std::unexpected(Error{ErrorClass::config, "cannot read " + label + ": " + e.what()});
  }
}

// The shared body. Not on the class: it would drag toml++ into every header
// that includes config.hpp.
std::expected<Config, Error> parse(const toml::table& root, const std::string& path) {
  Config cfg;

  if (const auto* pipe = root.get_as<toml::table>("pipeline")) {
    cfg.pipeline.name = get_string(*pipe, "name");
  }

  if (const auto* src = root.at_path("source.postgres").as_table()) {
    cfg.source_kind = SourceKind::postgres;
    cfg.source.dsn = get_string(*src, "dsn");
    cfg.source.publication = get_string(*src, "publication");
    cfg.source.slot = get_string(*src, "slot");
  }

  if (const auto* my = root.at_path("source.mysql").as_table()) {
    cfg.source_kind = SourceKind::mysql;
    SourceMysql m;
    if (auto v = get_string(*my, "host"); !v.empty()) m.host = v;
    if (const auto* port = my->get_as<std::int64_t>("port")) {
      m.port = static_cast<std::uint16_t>(**port);
    }
    m.user = get_string(*my, "user");
    m.password = get_string(*my, "password");
    if (m.password.empty()) {
      if (const char* v = std::getenv("LB_MYSQL_PASSWORD")) m.password = v;
    }
    m.database = get_string(*my, "database");
    if (const auto* sid = my->get_as<std::int64_t>("server_id")) {
      m.server_id = static_cast<std::uint32_t>(**sid);
    }
    if (auto v = get_string(*my, "tls"); !v.empty()) m.tls = v;
    m.tls_ca_file = get_string(*my, "tls_ca_file");
    cfg.source_mysql = std::move(m);
  }

  // Name a source we do not support yet rather than ignoring the table: a config
  // that silently does nothing is worse than one that refuses to start, and this
  // also catches a misspelt [source.postgres].
  for (const char* kind : {"sqlserver", "oracle"}) {
    if (root.at_path(std::string("source.") + kind).as_table() != nullptr) {
      // Named with its file. `serve` loads several configs and shows one
      // `config_error` per pipeline row, so a message that does not say WHICH
      // file sends an operator to check all of them. This is also the only
      // parse-time error, and the reason `path` is a parameter at all — it was
      // unused, which `-Wunused-parameter` reported and a grep for `error:`
      // discarded.
      return std::unexpected(Error{ErrorClass::config,
                                   path + ": [source." + kind +
                                       "] is not supported yet; this build replicates from "
                                       "[source.postgres] and [source.mysql]"});
    }
  }

  if (const auto* pg = root.at_path("sink.postgres").as_table()) {
    cfg.sink_postgres = SinkPostgres{.dsn = get_string(*pg, "dsn")};
  }

  if (const auto* sf = root.at_path("sink.snowflake").as_table()) {
    SinkSnowflake s;
    s.account = get_string(*sf, "account");
    s.user = get_string(*sf, "user");
    s.key_file = get_string(*sf, "key_file");
    s.database = get_string(*sf, "database");
    s.schema = get_string(*sf, "schema");
    s.stage = get_string(*sf, "stage");
    if (auto v = get_string(*sf, "mode"); !v.empty()) s.mode = v;
    if (auto v = get_string(*sf, "merge_interval"); !v.empty()) s.merge_interval = v;
    cfg.sink_snowflake = std::move(s);
  }

  if (const auto* s3 = root.at_path("sink.s3").as_table()) {
    SinkS3 c;
    c.bucket = get_string(*s3, "bucket");
    c.prefix = get_string(*s3, "prefix");
    if (auto v = get_string(*s3, "region"); !v.empty()) c.region = v;
    c.endpoint = get_string(*s3, "endpoint");
    if (auto v = get_string(*s3, "addressing"); !v.empty()) c.addressing = v;
    c.access_key_id = get_string(*s3, "access_key_id");
    c.secret_access_key = get_string(*s3, "secret_access_key");
    c.session_token = get_string(*s3, "session_token");
    // Credentials belong in the environment more often than in a file that gets
    // committed by accident.
    if (c.access_key_id.empty()) {
      if (const char* v = std::getenv("AWS_ACCESS_KEY_ID")) c.access_key_id = v;
    }
    if (c.secret_access_key.empty()) {
      if (const char* v = std::getenv("AWS_SECRET_ACCESS_KEY")) c.secret_access_key = v;
    }
    if (c.session_token.empty()) {
      if (const char* v = std::getenv("AWS_SESSION_TOKEN")) c.session_token = v;
    }
    cfg.sink_s3 = std::move(c);
  }

  if (const auto* ch = root.at_path("sink.clickhouse").as_table()) {
    SinkClickHouse c;
    if (auto v = get_string(*ch, "url"); !v.empty()) c.url = v;
    if (auto v = get_string(*ch, "database"); !v.empty()) c.database = v;
    if (auto v = get_string(*ch, "user"); !v.empty()) c.user = v;
    c.password = get_string(*ch, "password");
    if (c.password.empty()) {
      if (const char* v = std::getenv("LB_CLICKHOUSE_PASSWORD")) c.password = v;
    }
    cfg.sink_clickhouse = std::move(c);
  }

  if (const auto* bq = root.at_path("sink.bigquery").as_table()) {
    SinkBigQuery b;
    b.project = get_string(*bq, "project");
    if (auto v = get_string(*bq, "dataset"); !v.empty()) b.dataset = v;
    b.credentials_file = get_string(*bq, "credentials_file");
    if (b.credentials_file.empty()) {
      if (const char* v = std::getenv("GOOGLE_APPLICATION_CREDENTIALS")) b.credentials_file = v;
    }
    b.staging_bucket = get_string(*bq, "staging_bucket");
    if (auto v = get_string(*bq, "staging_prefix"); !v.empty()) b.staging_prefix = v;
    b.hmac_access_key = get_string(*bq, "hmac_access_key");
    if (b.hmac_access_key.empty()) {
      if (const char* v = std::getenv("LB_GCS_ACCESS_KEY")) b.hmac_access_key = v;
    }
    b.hmac_secret_key = get_string(*bq, "hmac_secret_key");
    if (b.hmac_secret_key.empty()) {
      if (const char* v = std::getenv("LB_GCS_SECRET_KEY")) b.hmac_secret_key = v;
    }
    cfg.sink_bigquery = std::move(b);
  }

  if (const auto* db = root.at_path("sink.databricks").as_table()) {
    SinkDatabricks d;
    d.workspace_url = get_string(*db, "workspace_url");
    d.warehouse_id = get_string(*db, "warehouse_id");
    if (auto v = get_string(*db, "catalog"); !v.empty()) d.catalog = v;
    if (auto v = get_string(*db, "schema"); !v.empty()) d.schema_name = v;
    d.token = get_string(*db, "token");
    if (d.token.empty()) {
      if (const char* v = std::getenv("LB_DATABRICKS_TOKEN")) d.token = v;
    }
    d.volume_path = get_string(*db, "volume_path");
    cfg.sink_databricks = std::move(d);
  }

  if (const auto* ib = root.at_path("sink.iceberg").as_table()) {
    SinkIceberg i;
    i.bucket = get_string(*ib, "bucket");
    if (auto v = get_string(*ib, "prefix"); !v.empty()) i.prefix = v;
    if (auto v = get_string(*ib, "region"); !v.empty()) i.region = v;
    i.endpoint = get_string(*ib, "endpoint");
    if (auto v = get_string(*ib, "addressing"); !v.empty()) i.addressing = v;
    i.access_key_id = get_string(*ib, "access_key_id");
    if (i.access_key_id.empty()) {
      if (const char* v = std::getenv("AWS_ACCESS_KEY_ID")) i.access_key_id = v;
    }
    i.secret_access_key = get_string(*ib, "secret_access_key");
    if (i.secret_access_key.empty()) {
      if (const char* v = std::getenv("AWS_SECRET_ACCESS_KEY")) i.secret_access_key = v;
    }
    i.session_token = get_string(*ib, "session_token");
    if (i.session_token.empty()) {
      if (const char* v = std::getenv("AWS_SESSION_TOKEN")) i.session_token = v;
    }
    if (auto v = get_string(*ib, "catalog"); !v.empty()) i.catalog = v;
    if (auto v = get_string(*ib, "namespace"); !v.empty()) i.namespace_ = v;
    i.table = get_string(*ib, "table");
    i.rest_uri = get_string(*ib, "rest_uri");
    i.rest_token = get_string(*ib, "rest_token");
    if (i.rest_token.empty()) {
      if (const char* v = std::getenv("LB_ICEBERG_REST_TOKEN")) i.rest_token = v;
    }
    i.warehouse = get_string(*ib, "warehouse");
    i.table_uuid = get_string(*ib, "table_uuid");
    if (auto v = get_string(*ib, "delete_mode"); !v.empty()) i.delete_mode = v;
    cfg.sink_iceberg = std::move(i);
  }

  if (const auto* tables = root.get_as<toml::table>("tables")) {
    cfg.tables.include = get_string_array(*tables, "include");
    cfg.tables.exclude = get_string_array(*tables, "exclude");
    if (const auto* cols = tables->get_as<toml::table>("columns")) {
      for (const auto& [table_name, spec] : *cols) {
        if (const auto* spec_table = spec.as_table()) {
          cfg.tables.column_excludes[std::string(table_name.str())] =
              get_string_array(*spec_table, "exclude");
        }
      }
    }
  }

  if (const auto* limits = root.get_as<toml::table>("limits")) {
    if (auto v = get_string(*limits, "memory"); !v.empty()) cfg.limits.memory = v;
  }

  if (const auto* hb = root.get_as<toml::table>("heartbeat")) {
    if (auto v = get_string(*hb, "interval"); !v.empty()) cfg.heartbeat.interval = v;
  }

  if (const auto* rec = root.get_as<toml::table>("recovery")) {
    if (auto v = get_string(*rec, "on_slot_invalidation"); !v.empty()) {
      cfg.recovery.on_slot_invalidation = v;
      cfg.recovery.on_slot_invalidation_explicit = true;
    }
  }

  if (const auto* rc = root.get_as<toml::table>("recon")) {
    const auto endpoint = [](const toml::table& t) {
      ReconEndpointConfig e;
      e.kind = get_string(t, "kind");
      e.dsn = get_string(t, "dsn");
      e.host = get_string(t, "host");
      if (const auto p = t["port"].value<std::int64_t>()) {
        e.port = static_cast<std::uint16_t>(*p);
      }
      e.user = get_string(t, "user");
      e.password = get_string(t, "password");
      e.database = get_string(t, "database");
      e.url = get_string(t, "url");
      e.path = get_string(t, "path");
      if (auto v = get_string(t, "tls"); !v.empty()) e.tls = v;
      e.tls_ca_file = get_string(t, "tls_ca_file");
      e.schema = get_string(t, "schema");
      return e;
    };
    if (const auto* l = rc->get_as<toml::table>("left")) cfg.recon.left = endpoint(*l);
    if (const auto* r = rc->get_as<toml::table>("right")) cfg.recon.right = endpoint(*r);
    if (const auto v = (*rc)["case_sensitive"].value<bool>()) cfg.recon.case_sensitive = *v;
    if (const auto v = (*rc)["json_as_text"].value<bool>()) cfg.recon.json_as_text = *v;
    if (const auto* arr = rc->get_as<toml::array>("metric")) {
      for (const auto& node : *arr) {
        const auto* t = node.as_table();
        if (t == nullptr) continue;
        ReconMetricConfig m;
        m.name = get_string(*t, "name");
        m.left = get_string(*t, "left");
        m.right = get_string(*t, "right");
        if (auto v = get_string(*t, "compare"); !v.empty()) m.compare = v;
        cfg.recon.metrics.push_back(std::move(m));
      }
    }
    // `[[recon.table]]` — an array of tables, one per relation pair.
    if (const auto* arr = rc->get_as<toml::array>("table")) {
      for (const auto& node : *arr) {
        const auto* t = node.as_table();
        if (t == nullptr) continue;
        ReconTableConfig rt;
        rt.left = get_string(*t, "left");
        rt.right = get_string(*t, "right");
        rt.key = get_string_array(*t, "key");
        rt.exclude_columns = get_string_array(*t, "exclude_columns");
        rt.float_tolerance = get_string(*t, "float_tolerance");
        rt.where = get_string(*t, "where");
        cfg.recon.tables.push_back(std::move(rt));
      }
    }
  }

  // The recovery default follows the SINK, because the two policies are not
  // equally available. `resnapshot` rebuilds each table by COPYing it into a
  // Postgres destination; an object store has no table to rebuild in place, and
  // no full-reload path exists for one. So a config that never mentioned the
  // setting gets the one that can actually run, rather than being refused at
  // startup for a choice it did not make — while an explicit `resnapshot` on such
  // a sink is still an error in `validate()`, since that is an operator relying
  // on a recovery they do not have.
  if (!cfg.sink_postgres && !cfg.recovery.on_slot_invalidation_explicit) {
    cfg.recovery.on_slot_invalidation = "fail";
  }

  return cfg;
}

std::vector<std::pair<std::string_view, bool>> Config::sink_table() const {
  // THE list. Add a sink to the struct and add it here; forget, and `validate()`
  // counts zero and the pipeline refuses to start on the next run rather than
  // some other caller quietly not knowing the sink exists.
  return {
      {"postgres", sink_postgres.has_value()},
      {"snowflake", sink_snowflake.has_value()},
      {"s3", sink_s3.has_value()},
      {"clickhouse", sink_clickhouse.has_value()},
      {"bigquery", sink_bigquery.has_value()},
      {"databricks", sink_databricks.has_value()},
      {"iceberg", sink_iceberg.has_value()},
  };
}

std::string_view Config::configured_sink() const {
  for (const auto& [name, present] : sink_table()) {
    if (present) return name;
  }
  return {};
}

const ReconTableConfig* ReconConfig::find(std::string_view table) const {
  for (const auto& t : tables) {
    if (t.left == table || (!t.right.empty() && t.right == table)) return &t;
  }
  return nullptr;
}

std::expected<void, Error> Config::validate() const {
  const auto fail = [](std::string msg) {
    return std::unexpected(Error{ErrorClass::config, std::move(msg)});
  };
  switch (source_kind) {
    case SourceKind::mysql:
      if (source_mysql.user.empty()) return fail("source.mysql.user is required");
      if (source_mysql.server_id == 0) {
        return fail("source.mysql.server_id is required and must be unique among everything "
                    "replicating from this server");
      }
      if (!net::parse_tls_mode(source_mysql.tls)) {
        return fail("source.mysql.tls must be disabled, preferred, required, verify-ca or "
                    "verify-full, got '" + source_mysql.tls + "'");
      }
      if (pipeline.name.empty()) {
        // No slot to borrow an identity from.
        return fail("pipeline.name is required for a MySQL source: there is no replication "
                    "slot whose name can be used as the pipeline identity");
      }
      if (tables.include.empty()) {
        // A publication constrains a Postgres source, so "no include list" safely means
        // "whatever the publication holds". The binlog has no such constraint: it carries
        // every schema on the server, so an empty list would mean replicating `mysql`,
        // `sys` and `performance_schema` — which is not a thing anyone asked for, and
        // which fails on their types rather than merely wasting work.
        return fail("tables.include is required for a MySQL source: the binlog is "
                    "server-wide, so there is no publication to constrain it and an empty "
                    "list would mean every schema on the server, including `mysql`");
      }
      break;
    case SourceKind::postgres:
      if (source.dsn.empty()) return fail("source.postgres.dsn is required");
      if (source.publication.empty()) return fail("source.postgres.publication is required");
      if (source.slot.empty()) return fail("source.postgres.slot is required");
      if (!is_valid_slot_name(source.slot)) {
        return fail("source.postgres.slot '" + source.slot +
                    "' is invalid: lowercase letters, digits, underscore, max 63 chars");
      }
      break;
  }
  // The pipeline name becomes a metadata key and a heartbeat id, so it obeys the
  // same syntax rule as a slot name.
  if (!pipeline.name.empty() && !is_valid_slot_name(pipeline.name)) {
    return fail("pipeline.name '" + pipeline.name +
                "' is invalid: lowercase letters, digits, underscore, max 63 chars");
  }
  if (!sink_postgres && !sink_snowflake && !sink_s3 && !sink_clickhouse && !sink_bigquery &&
      !sink_databricks && !sink_iceberg) {
    return fail("at least one sink ([sink.postgres], [sink.s3], [sink.clickhouse], "
                "[sink.bigquery], [sink.databricks] or [sink.snowflake]) is required");
  }
  // More than one is refused rather than resolved by precedence. `make_sink` picks the first
  // it finds, so two configured sinks would mean one of them is silently ignored — and the
  // operator would see a pipeline that appears to work while writing nowhere they looked.
  {
    int configured = 0;
    for (const auto& [name, present] : sink_table()) {
      (void)name;
      configured += static_cast<int>(present);
    }
    if (configured > 1) {
      return fail("more than one sink is configured; exactly one is applied and the others "
                  "would be silently ignored. Remove all but one [sink.*] table");
    }
  }
  if (sink_bigquery) {
    if (sink_bigquery->project.empty()) return fail("sink.bigquery.project is required");
    if (sink_bigquery->dataset.empty()) return fail("sink.bigquery.dataset is required");
    if (sink_bigquery->staging_bucket.empty()) {
      return fail("sink.bigquery.staging_bucket is required: a load job reads from GCS");
    }
    if (sink_bigquery->credentials_file.empty()) {
      return fail("sink.bigquery.credentials_file is required (or set "
                  "GOOGLE_APPLICATION_CREDENTIALS)");
    }
  }
  if (sink_iceberg) {
    if (sink_iceberg->bucket.empty()) return fail("sink.iceberg.bucket is required");
    if (sink_iceberg->table.empty()) return fail("sink.iceberg.table is required");
    if (sink_iceberg->catalog != "filesystem" && sink_iceberg->catalog != "rest") {
      return fail("sink.iceberg.catalog must be 'filesystem' or 'rest', got '" +
                  sink_iceberg->catalog + "'");
    }
    if (sink_iceberg->catalog == "rest" && sink_iceberg->rest_uri.empty()) {
      return fail("sink.iceberg.rest_uri is required when catalog = \"rest\"");
    }
    const auto mode = iceberg_delete_mode_support(sink_iceberg->delete_mode);
    if (!mode.known) {
      return fail("sink.iceberg.delete_mode must be 'equality', 'position' or 'copy-on-write', "
                  "got '" + sink_iceberg->delete_mode + "'");
    }
    if (!mode.implemented) {
      // Refused by name rather than silently falling back to equality deletes. A fallback would
      // leave an operator believing their table is portable when it is not, which is the whole
      // reason this option exists.
      return fail("sink.iceberg.delete_mode = \"" + sink_iceberg->delete_mode +
                  "\" is not implemented yet. " + mode.note);
    }
  }
  if (sink_databricks) {
    if (sink_databricks->workspace_url.empty()) {
      return fail("sink.databricks.workspace_url is required");
    }
    if (sink_databricks->warehouse_id.empty()) {
      return fail("sink.databricks.warehouse_id is required: the statement API has no "
                  "default warehouse");
    }
    if (sink_databricks->volume_path.empty()) {
      return fail("sink.databricks.volume_path is required: COPY INTO reads a staged file");
    }
    if (sink_databricks->token.empty()) {
      return fail("sink.databricks.token is required (or set LB_DATABRICKS_TOKEN)");
    }
  }
  if (sink_clickhouse) {
    if (sink_clickhouse->url.empty()) return fail("sink.clickhouse.url is required");
    if (sink_clickhouse->database.empty()) return fail("sink.clickhouse.database is required");
  }
  if (sink_s3) {
    if (sink_s3->bucket.empty()) return fail("sink.s3.bucket is required");
    if (sink_s3->addressing != "auto" && sink_s3->addressing != "path" &&
        sink_s3->addressing != "virtual") {
      return fail("sink.s3.addressing must be 'auto', 'path' or 'virtual', got '" +
                  sink_s3->addressing + "'");
    }
    if (sink_s3->access_key_id.empty() || sink_s3->secret_access_key.empty()) {
      return fail("sink.s3 needs access_key_id and secret_access_key, either in the config "
                  "or as AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY");
    }
  }
  if (sink_postgres && sink_postgres->dsn.empty()) return fail("sink.postgres.dsn is required");
  if (sink_snowflake) {
    if (sink_snowflake->account.empty()) return fail("sink.snowflake.account is required");
    if (sink_snowflake->mode != "file" && sink_snowflake->mode != "streaming") {
      return fail("sink.snowflake.mode must be 'file' or 'streaming', got '" +
                  sink_snowflake->mode + "'");
    }
  }
  if (auto mem = parse_memory_limit(limits.memory); !mem) {
    return std::unexpected(mem.error());
  }
  if (auto hb = parse_duration(heartbeat.interval, "heartbeat.interval"); !hb) {
    return std::unexpected(hb.error());
  }
  if (recovery.on_slot_invalidation != "resnapshot" && recovery.on_slot_invalidation != "fail") {
    return fail("recovery.on_slot_invalidation must be 'resnapshot' or 'fail', got '" +
                recovery.on_slot_invalidation + "'");
  }
  // Decided HERE rather than at recovery time, which is the whole point.
  //
  // `resnapshot` rebuilds each table by COPYing it into a Postgres destination.
  // An object store is not one: there is no table to rebuild in place, and the
  // full source re-read that would replace the journal does not exist yet —
  // `run_snapshot` targets [sink.postgres] too, so an object-store pipeline has
  // never had an initial-load path either. It streams CDC from the slot's
  // consistent point and nothing else.
  //
  // The refusal used to come from `recover_from_invalidation`, reached only once
  // the slot is already gone: the operator discovers the policy they configured
  // cannot run at the exact moment they are relying on it, mid-outage, with WAL
  // piling up on their primary. Two changes, and the split between them matters:
  //
  //   - a config that never mentioned it takes the honest DEFAULT for its sink,
  //     rather than being refused for a choice it did not make;
  //   - an EXPLICIT `resnapshot` on a sink that cannot do it is an error at load,
  //     so `check` says it and `run` says it on the first start.
  if (!sink_postgres && recovery.on_slot_invalidation == "resnapshot") {
    // The un-asked-for default is resolved at load (see the end of `parse`), so
    // reaching here means the file said `resnapshot` out loud.
    {
      const auto sink = configured_sink();
      return fail(
          "recovery.on_slot_invalidation = \"resnapshot\" needs [sink.postgres]; this "
          "pipeline writes to [sink." + std::string(sink.empty() ? "?" : sink) +
          "]. Rebuilding means re-reading every source table, and that path targets a "
          "Postgres destination only — an object store has no table to rebuild in "
          "place, and there is no full-reload path for one yet.\n"
          "  Use on_slot_invalidation = \"fail\", which is the default for this sink: "
          "the pipeline stops with exit 13 and touches nothing, and recovery is an "
          "operator one — republish the data and point readers at it.\n"
          "  Better still, avoid needing it: raise max_slot_wal_keep_size on the "
          "source so the slot is not invalidated in the first place.");
    }
  }
  return {};
}

std::expected<std::optional<std::uint64_t>, Error> parse_memory_limit(const std::string& text) {
  if (text == "auto") return std::optional<std::uint64_t>{};
  std::uint64_t number = 0;
  const char* end = text.data() + text.size();
  const auto [rest, ec] = std::from_chars(text.data(), end, number, 10);
  if (ec != std::errc{} || rest == text.data()) {
    return std::unexpected(
        Error{ErrorClass::config, "limits.memory: cannot parse '" + text + "'"});
  }
  std::string suffix(rest, end);
  std::uint64_t multiplier = 1;
  if (suffix.empty()) {
    multiplier = 1;
  } else if (suffix == "KiB") {
    multiplier = 1ull << 10;
  } else if (suffix == "MiB") {
    multiplier = 1ull << 20;
  } else if (suffix == "GiB") {
    multiplier = 1ull << 30;
  } else {
    return std::unexpected(Error{
        ErrorClass::config,
        "limits.memory: unknown suffix '" + suffix + "' (use KiB, MiB, GiB, or bytes)"});
  }
  return std::optional<std::uint64_t>{number * multiplier};
}

std::expected<std::chrono::seconds, Error> parse_duration(const std::string& text,
                                                          std::string_view field) {
  const auto fail = [&](std::string msg) {
    return std::unexpected(Error{ErrorClass::config, std::string(field) + ": " + std::move(msg)});
  };
  if (text == "off") return std::chrono::seconds{0};
  std::uint64_t number = 0;
  const char* end = text.data() + text.size();
  const auto [rest, ec] = std::from_chars(text.data(), end, number, 10);
  if (ec != std::errc{} || rest == text.data()) return fail("cannot parse '" + text + "'");
  const std::string suffix(rest, end);
  std::uint64_t multiplier = 1;  // bare number = seconds
  if (suffix == "s" || suffix.empty()) {
    multiplier = 1;
  } else if (suffix == "m") {
    multiplier = 60;
  } else if (suffix == "h") {
    multiplier = 3600;
  } else {
    return fail("unknown suffix '" + suffix + "' (use s, m, h, or bare seconds)");
  }
  return std::chrono::seconds{static_cast<std::int64_t>(number * multiplier)};
}

bool is_valid_slot_name(const std::string& name) {
  if (name.empty() || name.size() > 63) return false;
  for (const char c : name) {
    if (!(std::islower(static_cast<unsigned char>(c)) ||
          std::isdigit(static_cast<unsigned char>(c)) || c == '_')) {
      return false;
    }
  }
  return true;
}

DeleteModeSupport iceberg_delete_mode_support(const std::string& mode) {
  if (mode == "equality") {
    return {.known = true,
            .implemented = true,
            .note = "Cheapest to write and the only mode sustainable at a high change rate, "
                    "because it needs no read of the table. Readers anti-join on key, which "
                    "costs more as delete files accumulate — and pyiceberg cannot read these at "
                    "all (apache/iceberg#6568), so confirm your query engine supports them."};
  }
  if (mode == "position") {
    return {.known = true,
            .implemented = true,
            .note = "Far cheaper and more portable to READ than equality deletes — every engine "
                    "that reads Iceberg v2 handles position deletes, including pyiceberg, which "
                    "cannot read equality deletes at all. The cost is on the write side: each "
                    "apply reads the data files that could hold the keys it is retiring, pruned by "
                    "the per-file key bounds in the manifest. On a table whose updates are spread "
                    "evenly across many files that is a lot of reading, and `equality` is the mode "
                    "a very high change rate needs. The mode cannot be changed once a table has "
                    "delete files; rebuild with `resync --table` instead."};
  }
  if (mode == "copy-on-write") {
    return {.known = true,
            .implemented = true,
            .note = "Writes no delete files at all: every data file holding a retired row is read, "
                    "rewritten without it, and marked DELETED in the new manifest. The result is "
                    "readable by anything that reads Parquet, with zero read overhead. The cost is "
                    "write amplification proportional to FILE size rather than to change volume — "
                    "retiring one row rewrites its whole file — so this is the wrong mode for a "
                    "steady change stream and the right one for a table read far more often than "
                    "it is written. `position` is readable by every Iceberg v2 engine and much "
                    "cheaper to write. The mode cannot be changed once a table has data; rebuild "
                    "with `resync --table` instead."};
  }
  return {.known = false, .implemented = false, .note = {}};
}

}  // namespace lb
