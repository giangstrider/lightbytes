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
  LB_CHECK(cfg->validate().has_value());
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
