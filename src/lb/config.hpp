#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <string>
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

struct Config {
  SourcePostgres source;
  std::optional<SinkPostgres> sink_postgres;
  std::optional<SinkSnowflake> sink_snowflake;
  TablesConfig tables;
  Limits limits;

  static std::expected<Config, Error> load(const std::string& path);

  // Semantic checks that need no network: required fields, slot name syntax,
  // at least one sink, parsable memory limit, known snowflake mode.
  std::expected<void, Error> validate() const;
};

// "auto" -> nullopt; otherwise parses "512MiB" / "4GiB" / "1073741824" into bytes.
std::expected<std::optional<std::uint64_t>, Error> parse_memory_limit(const std::string& text);

bool is_valid_slot_name(const std::string& name);

}  // namespace lb
