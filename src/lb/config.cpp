#include "lb/config.hpp"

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

std::expected<Config, Error> Config::load(const std::string& path) {
  toml::table root;
  try {
    root = toml::parse_file(path);
  } catch (const toml::parse_error& e) {
    return std::unexpected(Error{
        ErrorClass::config,
        "cannot parse " + path + ": " + std::string(e.description())});
  } catch (const std::exception& e) {
    return std::unexpected(
        Error{ErrorClass::config, "cannot read " + path + ": " + e.what()});
  }
  Config cfg;

  if (const auto* src = root.at_path("source.postgres").as_table()) {
    cfg.source.dsn = get_string(*src, "dsn");
    cfg.source.publication = get_string(*src, "publication");
    cfg.source.slot = get_string(*src, "slot");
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
    }
  }

  return cfg;
}

std::expected<void, Error> Config::validate() const {
  const auto fail = [](std::string msg) {
    return std::unexpected(Error{ErrorClass::config, std::move(msg)});
  };
  if (source.dsn.empty()) return fail("source.postgres.dsn is required");
  if (source.publication.empty()) return fail("source.postgres.publication is required");
  if (source.slot.empty()) return fail("source.postgres.slot is required");
  if (!is_valid_slot_name(source.slot)) {
    return fail("source.postgres.slot '" + source.slot +
                "' is invalid: lowercase letters, digits, underscore, max 63 chars");
  }
  if (!sink_postgres && !sink_snowflake) {
    return fail("at least one sink ([sink.postgres] or [sink.snowflake]) is required");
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

}  // namespace lb
