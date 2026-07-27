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

namespace lb {

// Pipeline configuration (DESIGN.md §12): one TOML file + env overrides.
// M0 scope: parse + semantic validation, consumed by `lightbytes check`.

struct SourcePostgres {
  std::string dsn;
  std::string publication;
  std::string slot;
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
  std::string on_slot_invalidation = "resnapshot";
};

struct Config {
  SourcePostgres source;
  std::optional<SinkPostgres> sink_postgres;
  std::optional<SinkSnowflake> sink_snowflake;
  TablesConfig tables;
  Limits limits;
  HeartbeatConfig heartbeat;
  RecoveryConfig recovery;

  static std::expected<Config, Error> load(const std::string& path);

  // Semantic checks that need no network: required fields, slot name syntax,
  // at least one sink, parsable memory limit, known snowflake mode.
  std::expected<void, Error> validate() const;
};

// "auto" -> nullopt; otherwise parses "512MiB" / "4GiB" / "1073741824" into bytes.
std::expected<std::optional<std::uint64_t>, Error> parse_memory_limit(const std::string& text);

// "30s" / "5m" / "2h" / bare seconds. "0" and "off" both mean disabled, which
// the caller sees as a zero duration. `field` only names the setting in errors.
std::expected<std::chrono::seconds, Error> parse_duration(const std::string& text,
                                                          std::string_view field);

bool is_valid_slot_name(const std::string& name);

}  // namespace lb
