// Parallel initial load from MySQL.
//
// MySQL has no `pg_export_snapshot`, so the consistency handoff has to be built. The
// whole design is one paragraph:
//
//   FLUSH TABLES WITH READ LOCK; read (file, pos, gtid_executed) = P; have every
//   pre-connected worker open START TRANSACTION WITH CONSISTENT SNAPSHOT **under that
//   same lock**; UNLOCK TABLES; seed the CDC watermark at P.
//
// The lock is held for milliseconds and the workers' snapshots are all taken at P, so the
// copy and the CDC start point are the same instant: no overlap to deduplicate and no gap
// to lose. The workers must already be connected before the lock is taken — opening a
// connection under a global read lock is what turns "milliseconds" into "however long the
// slowest TCP handshake takes".
//
// `--no-lock` exists for managed MySQL (RDS, Aurora) where FTWRL is unavailable or
// unwise. It records P *before* the workers open their snapshots, which means changes
// between P and each snapshot are delivered twice: once by the copy, once by CDC. That is
// absorbed by the keyed idempotent apply, and it is the same fence argument SQL Server's
// snapshot will use — stated once, so there is one story rather than two.
//
// Chunking uses integer-primary-key ranges where the key allows it and keyset pagination
// otherwise. There is no CTID equivalent: MySQL's InnoDB tables are clustered on the
// primary key, so a key range IS the physical order and reads sequentially, which is the
// same property the Postgres side gets from block ranges. Bounds are persisted rather
// than recomputed, for exactly the reason the Postgres plan is: they derive from
// statistics the server moves under us, and a re-plan on resume produces different ranges
// than the ones already recorded as done.

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <mutex>
#include <thread>

#include <libpq-fe.h>

#include "lb/mysql/binlog_stream.hpp"
#include "lb/mysql/preflight.hpp"
#include "lb/mysql/snapshot.hpp"
#include "lb/pg/conn.hpp"
#include "lb/sink/postgres.hpp"

namespace lb::mysql {
namespace {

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

std::string sql_quote(const std::string& s) {
  std::string q = "'";
  for (const char c : s) {
    if (c == '\'' || c == '\\') q.push_back('\\');
    q.push_back(c);
  }
  q.push_back('\'');
  return q;
}

// MySQL identifier quoting: backticks, doubled to escape.
std::string ident(const std::string& s) {
  std::string q = "`";
  for (const char c : s) {
    if (c == '`') q.push_back('`');
    q.push_back(c);
  }
  q.push_back('`');
  return q;
}

std::string pg_ident(const std::string& s) {
  std::string q = "\"";
  for (const char c : s) {
    if (c == '"') q.push_back('"');
    q.push_back(c);
  }
  q.push_back('"');
  return q;
}

// The escape rules for Postgres' COPY text format. Only five characters matter, and
// getting one wrong corrupts a row rather than failing, so this is deliberately explicit
// rather than clever.
void append_copy_escaped(std::string& out, const std::string& value) {
  for (const char c : value) {
    switch (c) {
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default: out.push_back(c);
    }
  }
}

// COPY ... FROM STDIN with a body already in memory. libpq only exposes this at the
// protocol level, which is why pg::Conn hands out its raw handle for exactly this.
std::expected<void, Error> copy_in(pg::Conn& dst, const std::string& sql,
                                  const std::string& body) {
  PGconn* d = dst.raw();
  PGresult* res = PQexec(d, sql.c_str());
  if (PQresultStatus(res) != PGRES_COPY_IN) {
    Error err{ErrorClass::sink_apply, PQresultErrorMessage(res)};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  PQclear(res);
  if (!body.empty() &&
      PQputCopyData(d, body.data(), static_cast<int>(body.size())) <= 0) {
    (void)PQputCopyEnd(d, "put failed");
    return std::unexpected(Error{ErrorClass::sink_apply, PQerrorMessage(d)});
  }
  if (PQputCopyEnd(d, nullptr) <= 0) {
    return std::unexpected(Error{ErrorClass::sink_apply, PQerrorMessage(d)});
  }
  std::expected<void, Error> out{};
  for (PGresult* r = PQgetResult(d); r != nullptr; r = PQgetResult(d)) {
    if (PQresultStatus(r) != PGRES_COMMAND_OK && out) {
      out = std::unexpected(Error{ErrorClass::sink_apply, PQresultErrorMessage(r)});
    }
    PQclear(r);
  }
  return out;
}

}  // namespace

std::expected<std::vector<TableColumns>, Error> read_table_columns(Conn& conn,
                                                                  const std::string& schema,
                                                                  const std::string& table) {
  auto res = conn.query(
      "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, NUMERIC_PRECISION, "
      "       NUMERIC_SCALE, CHARACTER_MAXIMUM_LENGTH, COLUMN_KEY, DATETIME_PRECISION "
      "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = " + sql_quote(schema) +
      " AND TABLE_NAME = " + sql_quote(table) + " ORDER BY ORDINAL_POSITION");
  if (!res) return std::unexpected(res.error());
  std::vector<TableColumns> out;
  for (std::size_t r = 0; r < res->size(); ++r) {
    TableColumns c;
    c.name = res->at(r, 0).value_or("");
    c.data_type = res->at(r, 1).value_or("");
    c.column_type = res->at(r, 2).value_or("");
    c.nullable = res->at(r, 3).value_or("YES") == "YES";
    c.precision = static_cast<std::int32_t>(
        std::strtol(res->at(r, 4).value_or("0").c_str(), nullptr, 10));
    c.scale =
        static_cast<std::int32_t>(std::strtol(res->at(r, 5).value_or("0").c_str(), nullptr, 10));
    c.char_length =
        std::strtoll(res->at(r, 6).value_or("0").c_str(), nullptr, 10);
    c.is_key = res->at(r, 7).value_or("") == "PRI";
    c.datetime_precision = static_cast<std::int32_t>(
        std::strtol(res->at(r, 8).value_or("0").c_str(), nullptr, 10));
    out.push_back(std::move(c));
  }
  return out;
}

// The SELECT expression that renders a column as the same text the binlog decoder
// produces. This is the load-bearing part of the whole file: a row copied here and the
// same row decoded from the binlog must be byte-identical, or the two halves of the
// pipeline disagree about their own data and every digest comparison is meaningless.
std::string snapshot_expression(const TableColumns& col) {
  const auto& t = col.data_type;
  const auto q = ident(col.name);
  if (t == "datetime" || t == "timestamp") {
    // The decoder renders these as YYYY-MM-DD HH:MM:SS with exactly the column's declared
    // fractional digits. DATE_FORMAT's %f is always six, so it is trimmed: 19 characters
    // of date and time, the '.', then `fsp` digits.
    //
    // The precision comes from DATETIME_PRECISION. NUMERIC_SCALE is NULL here, and reading
    // it instead gave 0 for every temporal column — so the snapshot wrote
    // `01:02:03.000000` where CDC wrote `01:02:03.456`, and the two halves of the pipeline
    // disagreed about the same row. Only a rig that loads and then re-delivers every row
    // catches that.
    //
    // A TIMESTAMP is stored as UTC seconds and the decoder has no session, so the whole
    // snapshot runs with time_zone = '+00:00' to match.
    const auto fsp = col.datetime_precision;
    return fsp > 0 ? "LEFT(DATE_FORMAT(" + q + ", '%Y-%m-%d %H:%i:%s.%f'), 20 + " +
                         std::to_string(fsp) + ")"
                   : "DATE_FORMAT(" + q + ", '%Y-%m-%d %H:%i:%s')";
  }
  if (t == "date") return "DATE_FORMAT(" + q + ", '%Y-%m-%d')";
  // TIME, DECIMAL, the integers, the floats and the strings all render identically
  // through CAST(... AS CHAR) and through the decoder, which is what the type-fidelity
  // probe established cell by cell.
  return q;
}

// MySQL column -> destination column type. The CDC path answers this from LogicalKind;
// here the full COLUMN_TYPE is available, which matters because `unsigned` changes the
// answer — BIGINT UNSIGNED tops out at 18446744073709551615 and does not fit int8. The two
// must agree, or the snapshot creates a table the CDC path then cannot write to.
std::string destination_type(const TableColumns& col) {
  const bool uns = col.column_type.find("unsigned") != std::string::npos;
  const auto& t = col.data_type;
  if (t == "tinyint" || t == "smallint") return uns ? "integer" : "smallint";
  if (t == "mediumint") return "integer";
  if (t == "int") return uns ? "bigint" : "integer";
  if (t == "bigint") return uns ? "numeric(20,0)" : "bigint";
  if (t == "float") return "real";
  if (t == "double") return "double precision";
  if (t == "decimal") {
    return col.precision > 0
               ? "numeric(" + std::to_string(col.precision) + "," + std::to_string(col.scale) + ")"
               : "numeric";
  }
  if (t == "date") return "date";
  if (t == "datetime") return "timestamp";
  if (t == "timestamp") return "timestamptz";
  // Not `time`: MySQL's TIME is a signed duration spanning -838:59:59..838:59:59, and a
  // time-of-day type rejects both the sign and anything past 24 hours.
  if (t == "time") return "interval";
  if (t == "year") return "smallint";
  if (t == "binary" || t == "varbinary" || t == "blob" || t == "tinyblob" ||
      t == "mediumblob" || t == "longblob") {
    return "bytea";
  }
  // Everything else lands in text. Widening is lossless; guessing a narrower type is not,
  // and `check` has already refused the types that cannot be rendered as text at all.
  return "text";
}

std::expected<SnapshotStats, Error> run_snapshot(const Config& cfg, const SnapshotOptions& opts,
                                                const std::atomic<bool>& stop) {
  SnapshotStats stats;
  if (!cfg.sink_postgres) {
    return std::unexpected(Error{ErrorClass::config,
                                 "snapshot from MySQL currently loads into a Postgres sink "
                                 "only; the file-staged sinks have no snapshot path yet"});
  }
  const auto& my = cfg.mysql_source();

  // Resolve the table list. Only exact `schema.table` entries can be snapshotted: a
  // wildcard is matched against whatever the binlog delivers, and there is nothing to
  // enumerate ahead of time without racing DDL.
  std::vector<std::pair<std::string, std::string>> tables;
  for (const auto& pattern : cfg.tables.include) {
    const auto dot = pattern.find('.');
    if (dot == std::string::npos || pattern.find('*') != std::string::npos) {
      return std::unexpected(Error{
          ErrorClass::config,
          "snapshot needs exact schema.table entries in [tables] include; '" + pattern +
              "' is a pattern, and enumerating it would race DDL against the position "
              "being recorded"});
    }
    tables.emplace_back(pattern.substr(0, dot), pattern.substr(dot + 1));
  }
  if (tables.empty()) {
    return std::unexpected(Error{ErrorClass::config, "no tables selected"});
  }

  // --- 1. workers connect FIRST ---
  //
  // Before the global read lock, never under it. A connection opened while FTWRL is held
  // adds its TCP handshake and authentication to the window during which the source
  // cannot accept writes.
  const int worker_count = std::max(1, opts.workers);
  std::vector<Conn> workers;
  workers.reserve(static_cast<std::size_t>(worker_count));
  for (int i = 0; i < worker_count; ++i) {
    auto c = Conn::connect(conn_config(my));
    if (!c) return std::unexpected(c.error());
    // REPEATABLE READ is what makes CONSISTENT SNAPSHOT mean anything; it is the default,
    // but a server with a different transaction_isolation would silently give each chunk
    // its own view of the data.
    if (auto r = c->exec("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"); !r) {
      return std::unexpected(r.error());
    }
    // Every value is rendered as UTC for the same reason the decoder does: a TIMESTAMP
    // read under a session zone would differ from the same row arriving over CDC.
    if (auto r = c->exec("SET SESSION time_zone = '+00:00'"); !r) {
      return std::unexpected(r.error());
    }
    workers.push_back(std::move(*c));
  }

  auto control = Conn::connect(conn_config(my));
  if (!control) return std::unexpected(control.error());
  if (auto r = control->exec("SET SESSION time_zone = '+00:00'"); !r) {
    return std::unexpected(r.error());
  }

  // --- 2. the consistency handshake ---
  std::string consistent_gtids;
  std::uint64_t consistent_ordinal = 0;

  const auto read_point = [&]() -> std::expected<void, Error> {
    auto facts = read_server_facts(*control);
    if (!facts) return std::unexpected(facts.error());
    consistent_gtids = facts->gtid_executed;
    consistent_ordinal =
        (static_cast<std::uint64_t>(binlog_file_sequence(facts->current_file)) << 40) |
        (facts->current_position & ((1ULL << 40) - 1));
    return {};
  };

  if (opts.no_lock) {
    // P is recorded BEFORE the snapshots open, so the window between them is delivered
    // twice rather than not at all. Doubly-delivered is absorbed by the keyed apply;
    // missing is not recoverable.
    if (auto r = read_point(); !r) return std::unexpected(r.error());
    for (auto& w : workers) {
      if (auto r = w.exec("START TRANSACTION WITH CONSISTENT SNAPSHOT"); !r) {
        return std::unexpected(r.error());
      }
    }
    if (opts.verbose) {
      std::printf("--no-lock: recorded the position before opening snapshots, so changes in "
                  "the window are delivered twice and deduplicated by the keyed apply\n");
    }
  } else {
    if (auto r = control->exec("FLUSH TABLES WITH READ LOCK"); !r) {
      return std::unexpected(Error{
          ErrorClass::source_privilege,
          "FLUSH TABLES WITH READ LOCK failed (" + r.error().message +
              "). It needs the RELOAD privilege and is unavailable on some managed "
              "MySQL. Use --no-lock, which records the position before the snapshots "
              "open and lets the keyed apply absorb the overlap."});
    }
    // Everything between here and UNLOCK TABLES runs with the source unable to accept
    // writes, so it is exactly two things: read the position, open the snapshots.
    auto point = read_point();
    std::expected<void, Error> snapshots{};
    if (point) {
      for (auto& w : workers) {
        snapshots = w.exec("START TRANSACTION WITH CONSISTENT SNAPSHOT");
        if (!snapshots) break;
      }
    }
    // Released whatever happened: leaving a global read lock behind on an error path
    // would freeze the customer's primary.
    (void)control->exec("UNLOCK TABLES");
    if (!point) return std::unexpected(point.error());
    if (!snapshots) return std::unexpected(snapshots.error());
    if (opts.verbose) {
      std::printf("consistent point %s under FLUSH TABLES WITH READ LOCK, %d worker "
                  "snapshot(s) opened, lock released\n",
                  consistent_gtids.c_str(), worker_count);
    }
  }
  stats.consistent_position = Position::mysql(consistent_ordinal, consistent_gtids);

  // --- 3. destination: schema, ledger, and the target tables ---
  auto ledger = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
  if (!ledger) return std::unexpected(ledger.error());
  if (auto r = ledger->query("CREATE SCHEMA IF NOT EXISTS lightbytes"); !r) {
    return std::unexpected(r.error());
  }
  if (auto r = ledger->query(
          "CREATE TABLE IF NOT EXISTS lightbytes.snapshot_progress ("
          "  pipeline_id text NOT NULL,"
          "  partition_id text NOT NULL,"
          "  rows_copied bigint NOT NULL,"
          "  finished_at timestamptz NOT NULL DEFAULT now(),"
          "  PRIMARY KEY (pipeline_id, partition_id))");
      !r) {
    return std::unexpected(r.error());
  }
  if (auto r = ledger->query(
          "CREATE TABLE IF NOT EXISTS lightbytes.snapshot_plan ("
          "  pipeline_id text NOT NULL,"
          "  partition_id text NOT NULL,"
          "  schema_name text NOT NULL,"
          "  table_name text NOT NULL,"
          "  low_key text,"
          "  high_key text,"
          "  PRIMARY KEY (pipeline_id, partition_id))");
      !r) {
    return std::unexpected(r.error());
  }

  // Per-table column metadata and DDL, read from the control connection. The control
  // connection is outside the workers' snapshots, which is fine: the schema was frozen
  // by the same lock, and a DDL race would have to have happened before P.
  struct TablePlan {
    std::string schema;
    std::string table;
    std::vector<TableColumns> columns;
    std::string key_column;   // empty when the key is not a single integer
    bool integer_key = false;
    std::string select_list;
    std::string column_list;  // destination side, quoted
  };
  std::vector<TablePlan> plans;
  for (const auto& [schema, table] : tables) {
    TablePlan tp;
    tp.schema = schema;
    tp.table = table;
    auto cols = read_table_columns(*control, schema, table);
    if (!cols) return std::unexpected(cols.error());
    if (cols->empty()) {
      return std::unexpected(Error{ErrorClass::config,
                                   schema + "." + table + " does not exist on the source"});
    }
    tp.columns = std::move(*cols);
    std::vector<const TableColumns*> keys;
    for (const auto& c : tp.columns) {
      if (c.is_key) keys.push_back(&c);
      if (!tp.select_list.empty()) tp.select_list += ", ";
      tp.select_list += snapshot_expression(c);
      if (!tp.column_list.empty()) tp.column_list += ", ";
      tp.column_list += pg_ident(c.name);
    }
    if (keys.empty()) {
      return std::unexpected(Error{
          ErrorClass::source_privilege,
          schema + "." + table +
              " has no primary key. Without one a chunk boundary cannot be expressed and "
              "a change to the table could not be identified over CDC either"});
    }
    if (keys.size() == 1) {
      const auto& t = keys[0]->data_type;
      tp.key_column = keys[0]->name;
      tp.integer_key = t == "int" || t == "bigint" || t == "smallint" || t == "tinyint" ||
                       t == "mediumint";
    }

    // Destination table, built from the logical types rather than asking the destination
    // to format a MySQL type code — the destination has never heard of one.
    std::string ddl = "CREATE TABLE IF NOT EXISTS " + pg_ident(schema) + "." +
                      pg_ident(table) + " (";
    for (std::size_t i = 0; i < tp.columns.size(); ++i) {
      if (i > 0) ddl += ", ";
      ddl += pg_ident(tp.columns[i].name) + " " + destination_type(tp.columns[i]);
      if (tp.columns[i].is_key) ddl += " NOT NULL";
    }
    std::string pk;
    for (const auto* k : keys) {
      if (!pk.empty()) pk += ", ";
      pk += pg_ident(k->name);
    }
    ddl += ", PRIMARY KEY (" + pk + "))";
    if (auto r = ledger->query("CREATE SCHEMA IF NOT EXISTS " + pg_ident(schema)); !r) {
      return std::unexpected(r.error());
    }
    if (auto r = ledger->query(ddl); !r) return std::unexpected(r.error());
    plans.push_back(std::move(tp));
  }

  // --- 4. the plan: persisted once, replayed on resume ---
  std::vector<SnapshotPartition> partitions;
  {
    auto stored = ledger->query(
        "SELECT partition_id, schema_name, table_name, low_key, high_key "
        "FROM lightbytes.snapshot_plan WHERE pipeline_id = $1 ORDER BY partition_id",
        {cfg.pipeline_id()});
    if (!stored) return std::unexpected(stored.error());
    if (stored->rows() > 0 && opts.resume) {
      for (int i = 0; i < stored->rows(); ++i) {
        SnapshotPartition p;
        p.partition_id = std::string(stored->get(i, 0));
        p.schema = std::string(stored->get(i, 1));
        p.table = std::string(stored->get(i, 2));
        p.low_key = std::string(stored->get(i, 3));
        p.high_key = std::string(stored->get(i, 4));
        partitions.push_back(std::move(p));
      }
      if (opts.verbose) {
        std::printf("resuming a persisted plan of %zu partition(s); NOT re-planning, "
                    "because the ranges recorded as done have to keep meaning the same "
                    "rows\n",
                    partitions.size());
      }
    } else {
      for (const auto& tp : plans) {
        if (tp.integer_key) {
          // Chunk from the KEY SPAN alone. No row estimate is consulted, deliberately.
          //
          // `information_schema.TABLES.TABLE_ROWS` is an InnoDB sampling estimate and it
          // is not trustworthy on a freshly loaded table — it reads 0, or a fraction of
          // the truth. Two attempts to use it both degenerated: driving the chunk count
          // from it collapsed 5000 rows into one partition, and using it to widen the step
          // over a sparse key did the same thing (an underestimate inflates the density
          // factor). Same lesson as "partition plans are persisted, not recomputed":
          // statistics the server moves are not a foundation.
          //
          // The span is exact and needs nothing. Because the key is unique, a range of
          // width W holds at most W rows, so a step of `rows_per_partition` is a hard upper
          // bound on rows per chunk whatever the data looks like — which is also the memory
          // bound for a chunk's result set.
          //
          // The cost is empty chunks over a sparse key. Each is one cheap indexed range
          // query returning nothing, which is the right trade against a chunk that does
          // not fit in memory.
          auto bounds = control->query("SELECT MIN(" + ident(tp.key_column) + "), MAX(" +
                                       ident(tp.key_column) + ") FROM " + ident(tp.schema) +
                                       "." + ident(tp.table));
          if (!bounds) return std::unexpected(bounds.error());
          const auto lo_text = bounds->at(0, 0);
          const auto hi_text = bounds->at(0, 1);
          if (!lo_text || !hi_text) continue;  // empty table
          const auto lo = std::strtoll(lo_text->c_str(), nullptr, 10);
          const auto hi = std::strtoll(hi_text->c_str(), nullptr, 10);
          const std::uint64_t span = static_cast<std::uint64_t>(hi - lo) + 1;

          stats.estimated_rows += span;
          const std::uint64_t step = std::max<std::uint64_t>(1, opts.rows_per_partition);

          std::size_t n = 0;
          for (std::int64_t start = lo; start <= hi;) {
            const std::int64_t end =
                (static_cast<std::uint64_t>(hi - start) < step)
                    ? hi
                    : start + static_cast<std::int64_t>(step) - 1;
            SnapshotPartition p;
            p.schema = tp.schema;
            p.table = tp.table;
            p.low_key = std::to_string(start);
            p.high_key = std::to_string(end);
            char buf[32];
            std::snprintf(buf, sizeof(buf), "%08zu", n++);
            p.partition_id = tp.schema + "." + tp.table + "#" + buf;
            partitions.push_back(std::move(p));
            if (end == hi) break;
            start = end + 1;
          }
        } else {
          // Keyset pagination: one partition, walked in key order inside the copy in
          // bounded pages. Splitting a non-integer or composite key into ranges up front
          // needs per-type ordering only the source can evaluate, so the parallelism here
          // is across tables rather than within one — but the memory bound is the same,
          // because the copy never holds more than one page.
          SnapshotPartition p;
          p.schema = tp.schema;
          p.table = tp.table;
          p.partition_id = tp.schema + "." + tp.table + "#keyset";
          partitions.push_back(std::move(p));
        }
      }
      for (const auto& p : partitions) {
        if (auto r = ledger->query(
                "INSERT INTO lightbytes.snapshot_plan (pipeline_id, partition_id, "
                "  schema_name, table_name, low_key, high_key) "
                "VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
                {cfg.pipeline_id(), p.partition_id, p.schema, p.table, p.low_key, p.high_key});
            !r) {
          return std::unexpected(r.error());
        }
      }
    }
  }
  stats.partitions_total = partitions.size();

  std::vector<std::string> done;
  {
    auto res = ledger->query(
        "SELECT partition_id FROM lightbytes.snapshot_progress WHERE pipeline_id = $1",
        {cfg.pipeline_id()});
    if (!res) return std::unexpected(res.error());
    for (int i = 0; i < res->rows(); ++i) done.push_back(std::string(res->get(i, 0)));
  }
  const auto already_done = [&](const std::string& id) {
    return std::find(done.begin(), done.end(), id) != done.end();
  };

  // --- 5. copy ---
  std::atomic<std::size_t> next_partition{0};
  std::atomic<std::uint64_t> rows_copied{0};
  std::atomic<std::size_t> partitions_done{0};
  std::atomic<std::size_t> partitions_skipped{0};
  std::atomic<bool> failed{false};
  Error first_error{};
  std::mutex error_mutex;

  const auto plan_for = [&](const SnapshotPartition& p) -> const TablePlan* {
    for (const auto& tp : plans) {
      if (tp.schema == p.schema && tp.table == p.table) return &tp;
    }
    return nullptr;
  };

  const auto worker_body = [&](std::size_t index) {
    auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (!dst) {
      std::lock_guard<std::mutex> g(error_mutex);
      if (!failed.exchange(true)) first_error = dst.error();
      return;
    }
    auto& src = workers[index];
    for (;;) {
      const auto i = next_partition.fetch_add(1);
      if (i >= partitions.size() || failed.load() || stop.load(std::memory_order_relaxed)) break;
      const auto& part = partitions[i];
      if (already_done(part.partition_id)) {
        partitions_skipped.fetch_add(1);
        continue;
      }
      const auto* tp = plan_for(part);
      if (tp == nullptr) continue;

      const auto die = [&](const Error& e) {
        std::lock_guard<std::mutex> g(error_mutex);
        if (!failed.exchange(true)) first_error = e;
      };
      const auto page_limit = std::max<std::uint64_t>(1, opts.rows_per_partition);
      const auto quoted_key = tp->key_column.empty() ? std::string() : ident(tp->key_column);
      const auto copy_sql = "COPY " + pg_ident(part.schema) + "." + pg_ident(part.table) +
                            " (" + tp->column_list + ") FROM STDIN";

      // Rows and the record of having copied them go in ONE destination transaction.
      // Invariant 2: a crash in the gap between them re-copies the partition and
      // duplicates every row in it. The page loop is inside that transaction, so a
      // keyset-paginated table is still all-or-nothing per partition.
      if (auto r = dst->query("BEGIN"); !r) return die(r.error());

      std::uint64_t partition_rows = 0;
      std::string cursor;  // last key seen, for the keyset path
      bool aborted = false;
      for (;;) {
        std::string sql = "SELECT " + tp->select_list + " FROM " + ident(part.schema) + "." +
                          ident(part.table);
        if (!part.low_key.empty()) {
          // A bounded key range: one page, because the range width already caps the row
          // count at rows_per_partition.
          sql += " WHERE " + quoted_key + " BETWEEN " + part.low_key + " AND " + part.high_key;
        } else {
          // Keyset pagination. `> last_key ORDER BY key LIMIT n` rather than OFFSET: OFFSET
          // rescans the skipped rows every page, so the cost of the last page is the cost
          // of the whole table.
          if (!cursor.empty()) sql += " WHERE " + quoted_key + " > " + sql_quote(cursor);
          sql += " ORDER BY " + quoted_key + " LIMIT " + std::to_string(page_limit);
        }
        auto res = src.query(sql);
        if (!res) {
          (void)dst->query("ROLLBACK");
          die(res.error());
          aborted = true;
          break;
        }
        if (res->size() == 0) break;

        // The key's position in the select list, needed to advance the cursor. Ordinal
        // position is stable because the select list is built from the same column order.
        std::size_t key_index = 0;
        for (std::size_t i = 0; i < tp->columns.size(); ++i) {
          if (tp->columns[i].name == tp->key_column) key_index = i;
        }

        std::string body;
        for (const auto& row : res->rows) {
          for (std::size_t c = 0; c < row.size(); ++c) {
            if (c > 0) body.push_back('\t');
            if (!row[c]) {
              body += "\\N";  // NULL, distinct from the empty string, which is two tabs
            } else {
              append_copy_escaped(body, *row[c]);
            }
          }
          body.push_back('\n');
        }
        if (auto r = copy_in(*dst, copy_sql, body); !r) {
          (void)dst->query("ROLLBACK");
          die(r.error());
          aborted = true;
          break;
        }
        partition_rows += res->size();
        if (!part.low_key.empty()) break;  // bounded range: one page and done
        cursor = res->rows.back()[key_index].value_or("");
        if (cursor.empty()) break;         // a NULL key cannot be paginated past
        if (res->size() < page_limit) break;
      }
      if (aborted) return;

      if (auto r = dst->query(
              "INSERT INTO lightbytes.snapshot_progress (pipeline_id, partition_id, "
              "  rows_copied) VALUES ($1,$2,$3) ON CONFLICT (pipeline_id, partition_id) "
              "DO UPDATE SET rows_copied = EXCLUDED.rows_copied",
              {cfg.pipeline_id(), part.partition_id, std::to_string(partition_rows)});
          !r) {
        (void)dst->query("ROLLBACK");
        return die(r.error());
      }
      if (auto r = dst->query("COMMIT"); !r) return die(r.error());
      rows_copied.fetch_add(partition_rows);
      partitions_done.fetch_add(1);
      if (opts.verbose) {
        std::printf("  %s: %llu row(s)\n", part.partition_id.c_str(),
                    static_cast<unsigned long long>(partition_rows));
      }
    }
    // The snapshot transaction is only released once every partition assigned to this
    // worker is durable at the destination.
    (void)src.exec("COMMIT");
  };

  std::vector<std::thread> threads;
  for (int i = 0; i < worker_count; ++i) {
    threads.emplace_back(worker_body, static_cast<std::size_t>(i));
  }
  for (auto& t : threads) t.join();

  stats.rows_copied = rows_copied.load();
  stats.partitions_done = partitions_done.load();
  stats.partitions_skipped = partitions_skipped.load();
  if (failed.load()) return std::unexpected(first_error);
  if (stop.load(std::memory_order_relaxed)) {
    return std::unexpected(
        Error{ErrorClass::internal, "snapshot interrupted; rerun with --resume"});
  }

  // --- 6. seed the CDC watermark at P ---
  //
  // Last, and only on success: this is what tells `run` that everything at or below P is
  // already in the destination. Written before the copy finished, a crash would leave the
  // watermark claiming rows that were never loaded.
  if (auto r = ledger->query(std::string(sink::apply_progress_ddl())); !r) {
    return std::unexpected(r.error());
  }
  if (auto r = ledger->query(
          "INSERT INTO lightbytes.apply_progress "
          "  (pipeline_id, position_kind, last_applied_position, last_applied_ordinal) "
          "VALUES ($1, 2, $2, $3::numeric) ON CONFLICT (pipeline_id) DO UPDATE SET "
          "  position_kind = 2,"
          "  last_applied_position = EXCLUDED.last_applied_position,"
          "  last_applied_ordinal = EXCLUDED.last_applied_ordinal",
          {cfg.pipeline_id(), stats.consistent_position.to_string(),
           std::to_string(consistent_ordinal)});
      !r) {
    return std::unexpected(r.error());
  }
  return stats;
}

}  // namespace lb::mysql
