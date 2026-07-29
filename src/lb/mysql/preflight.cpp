#include "lb/mysql/preflight.hpp"

#include <algorithm>
#include <cstdlib>

#include "lb/mysql/gtid.hpp"
#include "lb/check.hpp"

namespace lb::mysql {
namespace {

CheckResult pass(std::string name, std::string detail) {
  return {CheckStatus::pass, std::move(name), std::move(detail), ErrorClass::ok};
}
CheckResult fail(std::string name, std::string detail, ErrorClass cls) {
  return {CheckStatus::fail, std::move(name), std::move(detail), cls};
}
CheckResult warn(std::string name, std::string detail) {
  return {CheckStatus::warn, std::move(name), std::move(detail), ErrorClass::ok};
}

std::string upper(std::string s) {
  for (char& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  return s;
}

ConnConfig conn_config(const SourceMysql& cfg) {
  ConnConfig c;
  c.host = cfg.host;
  c.port = cfg.port;
  c.user = cfg.user;
  c.password = cfg.password;
  c.database = cfg.database;
  c.tls = net::parse_tls_mode(cfg.tls).value_or(net::TlsMode::preferred);
  c.tls_ca_file = cfg.tls_ca_file;
  return c;
}

// A required server variable, its required value, and the statement that fixes it.
// Table-driven because the four of them fail the same way: silently, into plausible
// wrong values, which is why none of them is a warning.
struct RequiredSetting {
  const char* name;
  const char* required;
  std::string ServerFacts::*field;
  const char* why;
  const char* fix;
};

const RequiredSetting kRequired[] = {
    {"binlog_format", "ROW", &ServerFacts::binlog_format,
     "statement-based entries carry SQL text, not rows, so there is nothing to decode",
     "SET GLOBAL binlog_format = 'ROW' (and set it in my.cnf; it is not persistent)"},
    {"binlog_row_image", "FULL", &ServerFacts::binlog_row_image,
     "with MINIMAL or NOBLOB an update carries only the changed columns, and this source "
     "does not yet distinguish 'absent' from 'set to NULL' — it would overwrite real data",
     "SET GLOBAL binlog_row_image = 'FULL'"},
    {"binlog_row_metadata", "FULL", &ServerFacts::binlog_row_metadata,
     "without it a row event carries no column names and no signedness: columns would be "
     "matched by position and 4294967295 would decode as -1. Reading information_schema "
     "instead races the position being decoded",
     "SET GLOBAL binlog_row_metadata = 'FULL'"},
    {"gtid_mode", "ON", &ServerFacts::gtid_mode,
     "file-and-offset positions do not survive a failover, and a GTID set is what makes "
     "'has this transaction been applied' answerable at all",
     "SET GLOBAL enforce_gtid_consistency = ON, then GTID_MODE = OFF_PERMISSIVE, "
     "ON_PERMISSIVE, ON (in that order)"},
};

}  // namespace

std::expected<ServerFacts, Error> read_server_facts(Conn& conn) {
  ServerFacts f;
  f.version = conn.server_version();
  f.is_mariadb = conn.is_mariadb();
  const int num = conn.server_version_num();
  f.major = static_cast<std::uint32_t>(num / 10000);
  f.minor = static_cast<std::uint32_t>((num / 100) % 100);

  // One round trip for the lot. A variable the server does not have comes back NULL
  // rather than raising, which is what makes this safe across versions — unlike
  // pg_replication_slots' invalidation column, where asking for the wrong name errors.
  auto vars = conn.query(
      "SELECT @@GLOBAL.binlog_format, @@GLOBAL.binlog_row_image, "
      "@@GLOBAL.binlog_row_metadata, @@GLOBAL.gtid_mode, "
      "@@GLOBAL.enforce_gtid_consistency, @@GLOBAL.server_id, "
      "@@GLOBAL.gtid_executed, @@GLOBAL.gtid_purged, "
      "@@GLOBAL.binlog_expire_logs_seconds, "
      "@@GLOBAL.binlog_transaction_compression");
  if (!vars) return std::unexpected(vars.error());
  const auto get = [&](std::size_t i) { return vars->at(0, i).value_or(""); };
  f.binlog_format = upper(get(0));
  f.binlog_row_image = upper(get(1));
  f.binlog_row_metadata = upper(get(2));
  f.gtid_mode = upper(get(3));
  f.enforce_gtid_consistency = upper(get(4));
  f.server_id = static_cast<std::uint32_t>(std::strtoul(get(5).c_str(), nullptr, 10));
  f.gtid_executed = get(6);
  f.gtid_purged = get(7);
  f.binlog_expire_seconds = std::strtoull(get(8).c_str(), nullptr, 10);
  f.binlog_transaction_compression = upper(get(9));

  // 8.4 removed SHOW MASTER STATUS in favour of SHOW BINARY LOG STATUS. Try the new
  // name first so the newest server is the fast path, and fall back rather than
  // gating on a version number.
  auto status = conn.query("SHOW BINARY LOG STATUS");
  if (!status) status = conn.query("SHOW MASTER STATUS");
  if (status && status->size() > 0) {
    f.current_file = status->at(0, 0).value_or("");
    f.current_position = std::strtoull(status->at(0, 1).value_or("0").c_str(), nullptr, 10);
  }
  if (auto logs = conn.query("SHOW BINARY LOGS")) {
    for (std::size_t r = 0; r < logs->size(); ++r) {
      f.total_binlog_bytes += std::strtoull(logs->at(r, 1).value_or("0").c_str(), nullptr, 10);
    }
  }

  // Privileges. Looked up through SHOW GRANTS rather than mysql.user, because the
  // grant may be inherited from a role and only SHOW GRANTS resolves that.
  if (auto grants = conn.query("SHOW GRANTS FOR CURRENT_USER()")) {
    for (std::size_t r = 0; r < grants->size(); ++r) {
      const auto line = upper(grants->at(r, 0).value_or(""));
      const bool all = line.find("ALL PRIVILEGES") != std::string::npos;
      if (all || line.find("REPLICATION SLAVE") != std::string::npos) {
        f.has_replication_slave = true;
      }
      if (all || line.find("REPLICATION CLIENT") != std::string::npos) {
        f.has_replication_client = true;
      }
    }
  }
  return f;
}

std::expected<std::vector<TableFinding>, Error> inspect_tables(Conn& conn,
                                                              const TablesConfig& tables) {
  std::vector<TableFinding> out;
  for (const auto& pattern : tables.include) {
    // Only exact `schema.table` entries can be inspected; a pattern is resolved at
    // decode time against whatever the binlog delivers, so there is nothing to look up.
    const auto dot = pattern.find('.');
    if (dot == std::string::npos) continue;
    if (pattern.find('%') != std::string::npos || pattern.find('*') != std::string::npos) {
      continue;
    }
    TableFinding tf;
    tf.qualified_name = pattern;
    const auto schema = pattern.substr(0, dot);
    const auto name = pattern.substr(dot + 1);
    const auto quoted = [](const std::string& s) {
      std::string q = "'";
      for (const char c : s) {
        if (c == '\'' || c == '\\') q.push_back('\\');
        q.push_back(c);
      }
      q.push_back('\'');
      return q;
    };

    auto cols = conn.query(
        "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_KEY FROM information_schema.COLUMNS c "
        "WHERE c.TABLE_SCHEMA = " + quoted(schema) + " AND c.TABLE_NAME = " + quoted(name) +
        " ORDER BY c.ORDINAL_POSITION");
    if (!cols) return std::unexpected(cols.error());
    tf.exists = cols->size() > 0;
    for (std::size_t r = 0; r < cols->size(); ++r) {
      const auto col = cols->at(r, 0).value_or("");
      const auto type = upper(cols->at(r, 1).value_or(""));
      // Types the decoder refuses by name. Guessing at any of these produces a
      // plausible wrong value rather than an error, which is the failure mode this
      // whole preflight exists to prevent.
      for (const char* bad : {"JSON", "GEOMETRY", "POINT", "LINESTRING", "POLYGON",
                              "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON",
                              "GEOMETRYCOLLECTION", "BIT", "ENUM", "SET"}) {
        if (type == bad) tf.undecodable_columns.push_back(col + " " + type);
      }
    }
    auto pk = conn.query(
        "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = " +
        quoted(schema) + " AND TABLE_NAME = " + quoted(name) + " AND INDEX_NAME = 'PRIMARY'");
    if (!pk) return std::unexpected(pk.error());
    tf.has_primary_key = std::strtoull(pk->scalar().value_or("0").c_str(), nullptr, 10) > 0;
    out.push_back(std::move(tf));
  }
  return out;
}

std::vector<CheckResult> run_preflights(const Config& cfg, bool offline) {
  std::vector<CheckResult> out;
  const auto& my = cfg.mysql_source();

  // Config-only checks first, so `--offline` still says something useful.
  if (my.server_id == 0) {
    out.push_back(fail("mysql server_id",
                       "source.mysql.server_id is required: the server refuses two dump "
                       "connections claiming the same id, and the collision looks like a "
                       "dropped connection rather than an error",
                       ErrorClass::config));
  } else {
    out.push_back(pass("mysql server_id", "using server_id " + std::to_string(my.server_id)));
  }
  if (cfg.tables.include.empty()) {
    out.push_back(fail("mysql table selection",
                       "tables.include is required: the binlog is server-wide, so with no "
                       "list every schema on the server would be selected",
                       ErrorClass::config));
  } else {
    out.push_back(pass("mysql table selection",
                       std::to_string(cfg.tables.include.size()) + " include pattern(s)"));
  }

  if (offline) {
    out.push_back({CheckStatus::skip, "mysql server settings",
                   "offline: binlog_format, binlog_row_image, binlog_row_metadata, gtid_mode "
                   "and the table shapes are all server-side and cannot be checked",
                   ErrorClass::ok});
    return out;
  }

  auto conn = Conn::connect(conn_config(my));
  if (!conn) {
    out.push_back(fail("mysql connectivity", conn.error().message, conn.error().cls));
    return out;
  }
  out.push_back(pass("mysql connectivity",
                     "connected to " + conn->server_version() + " at " + my.host + ":" +
                         std::to_string(my.port) + ", " + conn->tls_description()));

  auto facts = read_server_facts(*conn);
  if (!facts) {
    out.push_back(fail("mysql server settings", facts.error().message, facts.error().cls));
    return out;
  }

  // MariaDB shares the client protocol and diverges on everything that matters here:
  // its GTID model is a different shape, and its binlog metadata does not carry what
  // binlog_row_metadata=FULL carries. Refusing is honest; a partial decode is not.
  if (facts->is_mariadb) {
    out.push_back(fail("mysql flavour",
                       "this is MariaDB (" + facts->version +
                           "), which is not supported: its GTID model and binlog metadata "
                           "differ from MySQL's in ways this decoder does not handle",
                       ErrorClass::config));
    return out;
  }
  if (facts->major < 8) {
    out.push_back(fail("mysql version",
                       "MySQL " + facts->version +
                           " is below the 8.0 floor: binlog_row_metadata, and therefore "
                           "column names and signedness in row events, was added in 8.0",
                       ErrorClass::config));
  } else {
    out.push_back(pass("mysql version", facts->version));
  }

  for (const auto& req : kRequired) {
    const std::string& actual = (*facts).*(req.field);
    if (actual.empty()) {
      out.push_back(fail(std::string("mysql ") + req.name,
                         std::string("the server does not report ") + req.name +
                             ", so it cannot be verified; " + req.why,
                         ErrorClass::config));
    } else if (actual != req.required) {
      out.push_back(fail(std::string("mysql ") + req.name,
                         std::string(req.name) + " is '" + actual + "', must be '" +
                             req.required + "': " + req.why + ". Fix: " + req.fix,
                         ErrorClass::config));
    } else {
      out.push_back(pass(std::string("mysql ") + req.name, actual));
    }
  }

  if (facts->server_id == my.server_id) {
    out.push_back(fail("mysql server_id collision",
                       "source.mysql.server_id (" + std::to_string(my.server_id) +
                           ") is the source server's own id. It must be unique among "
                           "everything replicating from this server",
                       ErrorClass::config));
  }

  if (facts->binlog_transaction_compression == "ON") {
    out.push_back(fail("mysql binlog compression",
                       "binlog_transaction_compression is ON: compressed transaction "
                       "payloads are refused rather than skipped, because skipping them "
                       "would silently drop the transactions inside. Set it OFF",
                       ErrorClass::config));
  } else {
    out.push_back(pass("mysql binlog compression", "off"));
  }

  if (!facts->has_replication_slave) {
    out.push_back(fail("mysql replication privileges",
                       "the user lacks REPLICATION SLAVE, which is required to open a binlog "
                       "dump. GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO ...",
                       ErrorClass::source_privilege));
  } else if (!facts->has_replication_client) {
    out.push_back(warn("mysql replication privileges",
                       "the user has REPLICATION SLAVE but not REPLICATION CLIENT, so "
                       "`status` cannot read the server's log position and lag will be "
                       "unavailable"));
  } else {
    out.push_back(pass("mysql replication privileges", "REPLICATION SLAVE and CLIENT"));
  }

  if (facts->binlog_expire_seconds > 0 && facts->binlog_expire_seconds < 3600) {
    out.push_back(warn("mysql binlog retention",
                       "binlog_expire_logs_seconds is " +
                           std::to_string(facts->binlog_expire_seconds) +
                           "s. Unlike a replication slot, nothing here pins the log for us: "
                           "if the pipeline is down longer than this, the position is purged "
                           "and the tables need a fresh snapshot"));
  } else {
    out.push_back(pass("mysql binlog retention",
                       facts->binlog_expire_seconds == 0
                           ? "no expiry configured"
                           : std::to_string(facts->binlog_expire_seconds) + "s"));
  }

  auto findings = inspect_tables(*conn, cfg.tables);
  if (!findings) {
    out.push_back(fail("mysql tables", findings.error().message, findings.error().cls));
  } else {
    for (const auto& tf : *findings) {
      if (!tf.exists) {
        out.push_back(fail("mysql table " + tf.qualified_name,
                           "does not exist on the source", ErrorClass::config));
        continue;
      }
      if (!tf.has_primary_key) {
        out.push_back(fail("mysql table " + tf.qualified_name,
                           "has no primary key, so a change to it cannot be identified. Add "
                           "one, or exclude the table",
                           ErrorClass::source_privilege));
        continue;
      }
      if (!tf.undecodable_columns.empty()) {
        std::string cols;
        for (const auto& c : tf.undecodable_columns) {
          if (!cols.empty()) cols += ", ";
          cols += c;
        }
        out.push_back(fail("mysql table " + tf.qualified_name,
                           "uses types this source refuses rather than guessing at: " + cols,
                           ErrorClass::schema_drift));
        continue;
      }
      out.push_back(pass("mysql table " + tf.qualified_name, "primary key present, types "
                                                             "decodable"));
    }
    if (findings->empty()) {
      out.push_back(warn("mysql tables",
                         "every include pattern is a wildcard, so no table shape could be "
                         "checked ahead of time; a table without a primary key will fail "
                         "when its first change arrives"));
    }
  }

  // Sink-side preflights are the sink's business and identical for every source.
  check_sinks(cfg, out);
  return out;
}

}  // namespace lb::mysql
