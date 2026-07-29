#include "lb/config.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

#include "lb_test.hpp"

namespace {

std::string write_temp_config(const char* name, const std::string& body) {
  const auto path = (std::filesystem::temp_directory_path() / name).string();
  std::ofstream out(path, std::ios::trunc);
  out << body;
  return path;
}

constexpr const char* kFullConfig = R"toml(
[source.postgres]
dsn         = "postgres://replicator@prod-db:5432/app"
publication = "lightbytes_pub"
slot        = "lightbytes_main"

[sink.postgres]
dsn = "postgres://loader@warehouse-db:5432/replica"

[sink.snowflake]
account   = "acme-prod"
user      = "LIGHTBYTES"
key_file  = "/etc/lightbytes/rsa_key.p8"
database  = "ANALYTICS"
schema    = "RAW"
stage     = "s3://acme-stage/lightbytes/"
mode      = "file"
merge_interval = "5m"

[tables]
include = ["public.*"]
exclude = ["public.audit_log"]

[tables.columns]
"public.users" = { exclude = ["password_hash", "raw_payload"] }

[limits]
memory = "4GiB"
)toml";

}  // namespace

LB_TEST(config_loads_full_example) {
  const auto path = write_temp_config("lb_full.toml", kFullConfig);
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  if (!cfg) return;

  LB_CHECK(cfg->source.dsn == "postgres://replicator@prod-db:5432/app");
  LB_CHECK(cfg->source.publication == "lightbytes_pub");
  LB_CHECK(cfg->source.slot == "lightbytes_main");
  LB_CHECK(cfg->sink_postgres.has_value());
  LB_CHECK(cfg->sink_snowflake.has_value());
  LB_CHECK(cfg->sink_snowflake->account == "acme-prod");
  LB_CHECK(cfg->sink_snowflake->mode == "file");
  LB_CHECK(cfg->tables.include.size() == 1 && cfg->tables.include[0] == "public.*");
  LB_CHECK(cfg->tables.exclude.size() == 1 && cfg->tables.exclude[0] == "public.audit_log");
  const auto cols = cfg->tables.column_excludes.find("public.users");
  LB_CHECK(cols != cfg->tables.column_excludes.end());
  if (cols != cfg->tables.column_excludes.end()) {
    LB_CHECK(cols->second.size() == 2 && cols->second[0] == "password_hash");
  }
  LB_CHECK(cfg->limits.memory == "4GiB");
  // This config deliberately declares two sinks, to prove both parse. That is no longer a
  // VALID configuration, and the refusal is the point: `make_sink` applies the first sink it
  // finds, so a second one would be silently ignored and the operator would see a pipeline
  // that appears to work while writing nowhere they were looking.
  const auto two_sinks = cfg->validate();
  LB_CHECK(!two_sinks.has_value());
  if (!two_sinks) {
    LB_CHECK(two_sinks.error().message.find("more than one sink") != std::string::npos);
  }
}

LB_TEST(config_with_exactly_one_sink_validates) {
  const auto path = write_temp_config("lb_onesink.toml", R"toml(
[source.postgres]
dsn         = "postgres://replicator@prod-db:5432/app"
publication = "lightbytes_pub"
slot        = "lightbytes_main"

[sink.postgres]
dsn = "postgres://loader@warehouse-db:5432/replica"
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  if (cfg) LB_CHECK(cfg->validate().has_value());
}

LB_TEST(config_parses_the_warehouse_sinks_and_requires_their_staging) {
  // Both new sinks need somewhere to stage a file: BigQuery's load job reads from GCS and
  // Databricks' COPY INTO reads a volume path. Neither can be configured without one, because
  // the failure would otherwise arrive at the first apply rather than at startup.
  const auto bq = write_temp_config("lb_bq.toml", R"toml(
[source.postgres]
dsn         = "postgres://x"
publication = "p"
slot        = "s"

[sink.bigquery]
project          = "acme-prod"
dataset          = "cdc"
credentials_file = "/etc/lb/sa.json"
)toml");
  const auto bq_cfg = lb::Config::load(bq);
  LB_CHECK(bq_cfg.has_value());
  if (bq_cfg) {
    LB_CHECK(bq_cfg->sink_bigquery.has_value());
    if (bq_cfg->sink_bigquery) LB_CHECK(bq_cfg->sink_bigquery->project == "acme-prod");
    const auto ok = bq_cfg->validate();
    LB_CHECK(!ok.has_value());
    if (!ok) LB_CHECK(ok.error().message.find("staging_bucket") != std::string::npos);
  }

  const auto db = write_temp_config("lb_db.toml", R"toml(
[source.postgres]
dsn         = "postgres://x"
publication = "p"
slot        = "s"

[sink.databricks]
workspace_url = "https://dbc-1234abcd-5678.cloud.databricks.com"
warehouse_id  = "abc123"
token         = "dapiXXXX"
)toml");
  const auto db_cfg = lb::Config::load(db);
  LB_CHECK(db_cfg.has_value());
  if (db_cfg) {
    LB_CHECK(db_cfg->sink_databricks.has_value());
    if (db_cfg->sink_databricks) LB_CHECK(db_cfg->sink_databricks->catalog == "main");
    const auto ok = db_cfg->validate();
    LB_CHECK(!ok.has_value());
    if (!ok) LB_CHECK(ok.error().message.find("volume_path") != std::string::npos);
  }
}

LB_TEST(config_missing_dsn_fails_validation) {
  const auto path = write_temp_config("lb_nodsn.toml", R"toml(
[source.postgres]
publication = "p"
slot        = "s"
[sink.postgres]
dsn = "postgres://x"
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  const auto ok = cfg->validate();
  LB_CHECK(!ok.has_value());
  if (!ok) LB_CHECK(ok.error().cls == lb::ErrorClass::config);
}

LB_TEST(config_requires_a_sink) {
  const auto path = write_temp_config("lb_nosink.toml", R"toml(
[source.postgres]
dsn         = "postgres://x"
publication = "p"
slot        = "s"
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  LB_CHECK(!cfg->validate().has_value());
}

LB_TEST(config_rejects_bad_slot_name) {
  LB_CHECK(lb::is_valid_slot_name("lightbytes_main"));
  LB_CHECK(lb::is_valid_slot_name("s1"));
  LB_CHECK(!lb::is_valid_slot_name(""));
  LB_CHECK(!lb::is_valid_slot_name("Has-Caps"));
  LB_CHECK(!lb::is_valid_slot_name("with space"));
  LB_CHECK(!lb::is_valid_slot_name(std::string(64, 'a')));
}

LB_TEST(config_unparsable_file_is_config_error) {
  const auto path = write_temp_config("lb_broken.toml", "[source.postgres\n=");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(!cfg.has_value());
  if (!cfg) LB_CHECK(cfg.error().cls == lb::ErrorClass::config);
}

LB_TEST(heartbeat_defaults_on_and_is_configurable) {
  // A quiet publication pinning WAL is the outage this prevents, so the default
  // has to be the safe one — an absent [heartbeat] section still gets a heartbeat.
  const auto default_path = write_temp_config("lb_hb_default.toml", R"toml(
[source.postgres]
dsn         = "postgres://x"
publication = "p"
slot        = "s"
[sink.postgres]
dsn = "postgres://y"
)toml");
  const auto defaulted = lb::Config::load(default_path);
  LB_CHECK(defaulted.has_value());
  if (defaulted) {
    const auto interval = lb::parse_duration(defaulted->heartbeat.interval, "x");
    LB_CHECK(interval.has_value() && interval->count() == 30);
  }

  const auto path = write_temp_config("lb_hb_off.toml", R"toml(
[source.postgres]
dsn         = "postgres://x"
publication = "p"
slot        = "s"
[sink.postgres]
dsn = "postgres://y"
[heartbeat]
interval = "0"
)toml");
  const auto off = lb::Config::load(path);
  LB_CHECK(off.has_value());
  if (off) {
    LB_CHECK(off->heartbeat.interval == "0");
    LB_CHECK(off->validate().has_value());
  }

  const auto bad = write_temp_config("lb_hb_bad.toml", R"toml(
[source.postgres]
dsn         = "postgres://x"
publication = "p"
slot        = "s"
[sink.postgres]
dsn = "postgres://y"
[heartbeat]
interval = "every so often"
)toml");
  const auto broken = lb::Config::load(bad);
  LB_CHECK(broken.has_value());
  if (broken) {
    const auto ok = broken->validate();
    LB_CHECK(!ok.has_value());
    if (!ok) LB_CHECK(ok.error().cls == lb::ErrorClass::config);
  }
}

LB_TEST(duration_parses) {
  const auto s = lb::parse_duration("30s", "f");
  LB_CHECK(s.has_value() && s->count() == 30);
  const auto m = lb::parse_duration("5m", "f");
  LB_CHECK(m.has_value() && m->count() == 300);
  const auto h = lb::parse_duration("2h", "f");
  LB_CHECK(h.has_value() && h->count() == 7200);
  const auto bare = lb::parse_duration("45", "f");
  LB_CHECK(bare.has_value() && bare->count() == 45);

  // Both spellings of "don't".
  const auto zero = lb::parse_duration("0", "f");
  LB_CHECK(zero.has_value() && zero->count() == 0);
  const auto off = lb::parse_duration("off", "f");
  LB_CHECK(off.has_value() && off->count() == 0);

  LB_CHECK(!lb::parse_duration("", "f").has_value());
  LB_CHECK(!lb::parse_duration("soon", "f").has_value());
  LB_CHECK(!lb::parse_duration("10 minutes", "f").has_value());
  // The field name has to reach the message; that is how it is actionable.
  const auto err = lb::parse_duration("nope", "heartbeat.interval");
  LB_CHECK(!err.has_value());
  if (!err) {
    LB_CHECK(err.error().message.find("heartbeat.interval") != std::string::npos);
  }
}

LB_TEST(memory_limit_parses) {
  const auto auto_v = lb::parse_memory_limit("auto");
  LB_CHECK(auto_v.has_value() && !auto_v->has_value());

  const auto gib = lb::parse_memory_limit("4GiB");
  LB_CHECK(gib.has_value() && gib->has_value() && **gib == (4ull << 30));

  const auto mib = lb::parse_memory_limit("512MiB");
  LB_CHECK(mib.has_value() && mib->has_value() && **mib == (512ull << 20));

  const auto raw = lb::parse_memory_limit("1073741824");
  LB_CHECK(raw.has_value() && raw->has_value() && **raw == (1ull << 30));

  LB_CHECK(!lb::parse_memory_limit("4GB").has_value());
  LB_CHECK(!lb::parse_memory_limit("lots").has_value());
  LB_CHECK(!lb::parse_memory_limit("").has_value());
}

LB_TEST(config_pipeline_id_defaults_to_the_slot_name) {
  // The default is what makes this introducible without a migration: every
  // deployment that predates [pipeline] keeps resolving to the key its progress
  // row is already stored under.
  const auto path = write_temp_config("lb_ident_default.toml", kFullConfig);
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  if (!cfg) return;
  LB_CHECK(cfg->pipeline.name.empty());
  LB_CHECK(cfg->pipeline_id() == "lightbytes_main");
  LB_CHECK(cfg->pipeline_id() == cfg->pg_source().slot);
  LB_CHECK(cfg->source_kind == lb::SourceKind::postgres);
}

LB_TEST(config_pipeline_name_overrides_the_identity) {
  const auto path = write_temp_config("lb_ident_named.toml", R"toml(
[pipeline]
name = "orders_prod"

[source.postgres]
dsn         = "postgres://x@y/z"
publication = "pub"
slot        = "lightbytes_main"

[sink.postgres]
dsn = "postgres://a@b/c"
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  if (!cfg) return;
  LB_CHECK(cfg->validate().has_value());
  LB_CHECK(cfg->pipeline_id() == "orders_prod");
  // The slot is still the slot: the two concepts are now independent.
  LB_CHECK(cfg->pg_source().slot == "lightbytes_main");
}

LB_TEST(config_rejects_a_pipeline_name_that_cannot_be_a_key) {
  const auto path = write_temp_config("lb_ident_bad.toml", R"toml(
[pipeline]
name = "Orders Prod!"

[source.postgres]
dsn         = "postgres://x@y/z"
publication = "pub"
slot        = "lightbytes_main"

[sink.postgres]
dsn = "postgres://a@b/c"
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  if (!cfg) return;
  const auto ok = cfg->validate();
  LB_CHECK(!ok.has_value());
  if (!ok) LB_CHECK(ok.error().cls == lb::ErrorClass::config);
}

LB_TEST(config_refuses_an_unsupported_source_rather_than_ignoring_it) {
  // Silently ignoring an unimplemented [source.*] would start a Postgres pipeline the
  // operator did not ask for — and would also swallow a misspelt [source.postgres].
  const auto path = write_temp_config("lb_src_mssql.toml", R"toml(
[source.sqlserver]
dsn = "sqlserver://sa@127.0.0.1:1433/app"

[sink.postgres]
dsn = "postgres://a@b/c"
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(!cfg.has_value());
  if (!cfg) {
    LB_CHECK(cfg.error().cls == lb::ErrorClass::config);
    LB_CHECK(cfg.error().message.find("sqlserver") != std::string::npos);
  }
}

LB_TEST(config_loads_a_mysql_source) {
  const auto path = write_temp_config("lb_src_mysql_ok.toml", R"toml(
[pipeline]
name = "orders_mysql"

[source.mysql]
host      = "db.internal"
port      = 3307
user      = "replicator"
password  = "pw"
server_id = 4242
tls       = "verify-full"

[sink.postgres]
dsn = "postgres://a@b/c"

[tables]
include = ["app.*"]
)toml");
  const auto cfg = lb::Config::load(path);
  LB_CHECK(cfg.has_value());
  if (!cfg) return;
  LB_CHECK(cfg->source_kind == lb::SourceKind::mysql);
  LB_CHECK(cfg->mysql_source().host == "db.internal");
  LB_CHECK(cfg->mysql_source().port == 3307);
  LB_CHECK(cfg->mysql_source().server_id == 4242);
  LB_CHECK(cfg->validate().has_value());
  // A MySQL pipeline has no slot to borrow an identity from, so the name is what
  // keys everything in the destination.
  LB_CHECK(cfg->pipeline_id() == "orders_mysql");
}

LB_TEST(config_requires_what_a_mysql_source_cannot_infer) {
  // A missing server_id makes the server disconnect replicas intermittently, and a
  // missing pipeline.name leaves nothing to key destination metadata by — neither can
  // be defaulted, so both are refused up front rather than at run time.
  const auto no_id = lb::Config::load(write_temp_config("lb_my_noid.toml", R"toml(
[pipeline]
name = "p"
[source.mysql]
user = "u"
[sink.postgres]
dsn = "postgres://a@b/c"
)toml"));
  LB_CHECK(no_id.has_value());
  if (no_id) {
    const auto ok = no_id->validate();
    LB_CHECK(!ok.has_value());
    if (!ok) LB_CHECK(ok.error().message.find("server_id") != std::string::npos);
  }

  const auto no_name = lb::Config::load(write_temp_config("lb_my_noname.toml", R"toml(
[source.mysql]
user = "u"
server_id = 7
[sink.postgres]
dsn = "postgres://a@b/c"
)toml"));
  LB_CHECK(no_name.has_value());
  if (no_name) {
    const auto ok = no_name->validate();
    LB_CHECK(!ok.has_value());
    if (!ok) LB_CHECK(ok.error().message.find("pipeline.name") != std::string::npos);
  }
}

// --- recovery policy against the sink it would have to run on -----------------
//
// `resnapshot` rebuilds each table by COPYing it into a Postgres destination.
// An object store has no table to rebuild in place, and there is no full-reload
// path for one — `run_snapshot` targets [sink.postgres] too. The refusal used to
// live in `recover_from_invalidation`, which is reached only once the slot is
// already gone: an operator found out mid-outage that the policy they configured
// could not run, with WAL piling up on their primary.

LB_TEST(an_object_store_sink_defaults_to_fail_rather_than_being_refused) {
  // A config that never mentioned the setting must not be rejected for the
  // default it did not choose — that would break every existing object-store
  // pipeline on upgrade.
  const auto cfg = lb::Config::parse_toml(R"(
[source.postgres]
dsn         = "postgres://lb@localhost/app"
publication = "p"
slot        = "s"
[sink.s3]
bucket = "b"
region = "us-east-1"
access_key_id = "k"
secret_access_key = "v"
[tables]
include = ["public.orders"]
)",
                                                "test.toml");
  LB_REQUIRE(cfg.has_value());
  LB_CHECK(cfg->recovery.on_slot_invalidation == "fail");
  LB_CHECK(cfg->validate().has_value());
}

LB_TEST(an_explicit_resnapshot_on_an_object_store_is_refused_at_load) {
  // The other half: saying it out loud is an operator relying on a recovery they
  // do not have, and the time to find out is now rather than during the outage.
  const auto cfg = lb::Config::parse_toml(R"(
[source.postgres]
dsn         = "postgres://lb@localhost/app"
publication = "p"
slot        = "s"
[sink.s3]
bucket = "b"
region = "us-east-1"
access_key_id = "k"
secret_access_key = "v"
[recovery]
on_slot_invalidation = "resnapshot"
[tables]
include = ["public.orders"]
)",
                                                "test.toml");
  LB_REQUIRE(cfg.has_value());
  const auto ok = cfg->validate();
  LB_REQUIRE(!ok.has_value());
  // Named by sink and with the remedy, not a bare "unsupported".
  LB_CHECK(ok.error().message.find("[sink.s3]") != std::string::npos);
  LB_CHECK(ok.error().message.find("\"fail\"") != std::string::npos);
  LB_CHECK(ok.error().message.find("max_slot_wal_keep_size") != std::string::npos);
}

LB_TEST(a_postgres_sink_keeps_resnapshot_as_its_default) {
  // The behaviour every existing Postgres pipeline depends on, asserted so the
  // change above cannot have quietly moved it.
  const auto cfg = lb::Config::parse_toml(R"(
[source.postgres]
dsn         = "postgres://lb@localhost/app"
publication = "p"
slot        = "s"
[sink.postgres]
dsn = "postgres://lb@localhost/target"
[tables]
include = ["public.orders"]
)",
                                                "test.toml");
  LB_REQUIRE(cfg.has_value());
  LB_CHECK(cfg->recovery.on_slot_invalidation == "resnapshot");
  LB_CHECK(cfg->validate().has_value());
}
