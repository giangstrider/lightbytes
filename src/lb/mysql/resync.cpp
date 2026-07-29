// The MySQL source's half of a resync.
//
// Everything after this — the catch-up rounds, the lock ordering, the constraint-name
// dance, the swap — is source-agnostic and lives in `run_resync`. What differs is only how
// a consistent copy of one table is obtained, and what the catch-up streams from.
//
// Postgres uses a second replication slot with an exported snapshot, which both fixes the
// consistent point and pins the WAL the rounds will need. MySQL has neither: no exported
// snapshots, and no per-consumer retention at all. So:
//
//   * the consistent point comes from `START TRANSACTION WITH CONSISTENT SNAPSHOT` on the
//     copying connections plus the binlog position read under the same brief global read
//     lock — the identical handshake the initial snapshot uses, for the identical reason;
//   * nothing pins the binlog for the rounds. That is a real difference and it is not
//     papered over: if the source purges past the shadow's point mid-resync, the catch-up
//     fails loudly on the resume check rather than swapping in a table with a hole. The
//     window is the resync's own duration, which is why the rounds are bounded.
//
// There is no concurrent-resync guard equivalent to `DROP_REPLICATION_SLOT fails while in
// use`, so the destination provides one: a session-scoped advisory lock keyed on the
// progress id, which is exactly as strong (one holder, released on disconnect or crash)
// and does not depend on the source at all.

#include <libpq-fe.h>

#include <algorithm>
#include <cstdlib>
#include <atomic>
#include <cstdio>
#include <mutex>
#include <thread>

#include "lb/mysql/binlog_stream.hpp"
#include "lb/mysql/preflight.hpp"
#include "lb/mysql/resync.hpp"
#include "lb/mysql/snapshot.hpp"
#include "lb/check.hpp"
#include "lb/pg/conn.hpp"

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

std::string my_ident(const std::string& s) {
  std::string q = "`";
  for (const char c : s) {
    if (c == '`') q.push_back('`');
    q.push_back(c);
  }
  q.push_back('`');
  return q;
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

// A stable per-table id, standing in for the relation OID Postgres has. FNV-1a over the
// qualified name: stable across restarts (unlike an in-process counter), and the same
// table always gets the same shadow, so an abandoned resync's shadow is reused rather than
// accumulating.
std::string table_digest(const std::string& schema, const std::string& table) {
  std::uint64_t h = 0xcbf29ce484222325ULL;
  for (const char c : schema + "." + table) {
    h ^= static_cast<std::uint8_t>(c);
    h *= 0x100000001b3ULL;
  }
  char buf[24];
  std::snprintf(buf, sizeof(buf), "%016llx", static_cast<unsigned long long>(h));
  return buf;
}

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
  if (!body.empty() && PQputCopyData(d, body.data(), static_cast<int>(body.size())) <= 0) {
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

class MysqlResyncShadow final : public ResyncShadow {
 public:
  MysqlResyncShadow(std::string table, std::string capture)
      : table_(std::move(table)), capture_(std::move(capture)) {}

  Position consistent_point() const override { return point_; }
  std::uint64_t rows_copied() const override { return rows_; }
  // No slot, so the capture name is the resync's own progress identity. `make_source` for
  // MySQL ignores it — the resume position comes from the progress row, which is keyed on
  // exactly this — but `run_resync` still needs a name to put in the redirect target.
  std::string capture_name() const override { return capture_; }
  std::string shadow_table() const override { return table_; }

  void set_point(Position p) { point_ = std::move(p); }
  void add_rows(std::uint64_t n) { rows_ += n; }
  // Holds the advisory lock for the whole resync, including the rounds: releasing it when
  // the copy finished would let a second resync start mid-swap.
  void hold_guard(pg::Conn conn) { guard_ = std::make_unique<pg::Conn>(std::move(conn)); }

 private:
  std::string table_;
  std::string capture_;
  Position point_;
  std::uint64_t rows_ = 0;
  std::unique_ptr<pg::Conn> guard_;
};

}  // namespace

std::expected<std::unique_ptr<ResyncShadow>, Error> build_resync_shadow(
    const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
    const std::atomic<bool>& stop) {
  const auto dot = opts.table.find('.');
  const std::string schema = opts.table.substr(0, dot);
  const std::string table = opts.table.substr(dot + 1);
  const auto& my = cfg.mysql_source();

  // A table the pipeline does not capture would be swapped in correct and then drift
  // forever, which is worse than refusing. For Postgres this is publication membership;
  // here the selection is client-side, so it is the config that answers.
  if (!table_selected(cfg.tables, opts.table)) {
    return std::unexpected(Error{
        ErrorClass::config,
        opts.table + " is not selected by [tables] include, so nothing would keep it "
                     "current after the swap"});
  }

  const std::string shadow_table = "rs_" + table_digest(schema, table);
  const std::string shadow = quote_ident(shadow_ns) + "." + quote_ident(shadow_table);
  const std::string progress_id = cfg.pipeline_id() + ":resync:" + opts.table;

  auto control = Conn::connect(conn_config(my));
  if (!control) return std::unexpected(control.error());
  if (auto r = control->exec("SET SESSION time_zone = '+00:00'"); !r) {
    return std::unexpected(r.error());
  }

  auto columns = read_table_columns(*control, schema, table);
  if (!columns) return std::unexpected(columns.error());
  if (columns->empty()) {
    return std::unexpected(
        Error{ErrorClass::config, opts.table + " does not exist on the source"});
  }
  std::vector<const TableColumns*> keys;
  std::string select_list, column_list;
  for (const auto& c : *columns) {
    if (c.is_key) keys.push_back(&c);
    if (!select_list.empty()) select_list += ", ";
    select_list += snapshot_expression(c);
    if (!column_list.empty()) column_list += ", ";
    column_list += quote_ident(c.name);
  }
  if (keys.empty()) {
    return std::unexpected(Error{
        ErrorClass::config,
        opts.table + " has no primary key; resync needs one to catch the shadow up (the "
                     "CDC apply path needs it too)"});
  }
  const bool integer_key =
      keys.size() == 1 && (keys[0]->data_type == "int" || keys[0]->data_type == "bigint" ||
                           keys[0]->data_type == "smallint" ||
                           keys[0]->data_type == "tinyint" ||
                           keys[0]->data_type == "mediumint");
  const std::string key_column = keys.size() == 1 ? keys[0]->name : std::string();

  if (opts.dry_run) {
    std::printf("  shadow      %s\n  progress id %s\n  key         %s (%s)\n", shadow.c_str(),
                progress_id.c_str(), key_column.empty() ? "composite" : key_column.c_str(),
                integer_key ? "range chunks" : "keyset pages");
    return std::unique_ptr<ResyncShadow>(
        new MysqlResyncShadow(shadow_table, progress_id));
  }

  auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
  if (!dst) return std::unexpected(dst.error());
  if (auto r = dst->query("CREATE SCHEMA IF NOT EXISTS " + quote_ident(shadow_ns)); !r) {
    return std::unexpected(r.error());
  }

  auto built = std::make_unique<MysqlResyncShadow>(shadow_table, progress_id);

  // The concurrent-resync guard. Postgres gets one for free — DROP_REPLICATION_SLOT fails
  // while a slot is in use — and MySQL has no slot, so the destination supplies it. A
  // session advisory lock is exactly as strong: one holder, released on disconnect, so a
  // crashed resync does not wedge the next one.
  {
    auto guard = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (!guard) return std::unexpected(guard.error());
    auto got = guard->query_value("SELECT pg_try_advisory_lock(hashtext($1))::text",
                                  {progress_id});
    if (!got) return std::unexpected(got.error());
    if (*got != "true") {
      return std::unexpected(Error{ErrorClass::config,
                                   "another resync of " + opts.table +
                                       " is already running (advisory lock on '" +
                                       progress_id + "' is held)"});
    }
    built->hold_guard(std::move(*guard));
  }

  // --- shadow table, from the logical types -----------------------------------------
  //
  // Rebuilt from scratch, like the Postgres one: a resync is a one-table operation and
  // starting over is cheaper than reasoning about a half-built shadow.
  if (auto r = dst->query("DROP TABLE IF EXISTS " + shadow); !r) {
    return std::unexpected(r.error());
  }
  {
    std::string ddl = "CREATE TABLE " + shadow + " (";
    for (std::size_t i = 0; i < columns->size(); ++i) {
      if (i > 0) ddl += ", ";
      ddl += quote_ident((*columns)[i].name) + " " + destination_type((*columns)[i]);
      if ((*columns)[i].is_key) ddl += " NOT NULL";
    }
    std::string key_list;
    for (const auto* k : keys) {
      if (!key_list.empty()) key_list += ", ";
      key_list += quote_ident(k->name);
    }
    // The primary key is not decoration: it is what the catch-up's MERGE needs, and what
    // makes a re-copied chunk impossible to duplicate silently.
    ddl += ", PRIMARY KEY (" + key_list + "))";
    if (auto r = dst->query(ddl); !r) return std::unexpected(r.error());
  }

  // --- the consistency handshake ----------------------------------------------------
  //
  // The same one the initial snapshot uses. Workers connect first — a connection opened
  // under the global read lock adds its handshake to the window the source cannot accept
  // writes — then lock, read the position, open every snapshot, unlock.
  const int worker_count = std::max(1, opts.workers);
  std::vector<Conn> workers;
  workers.reserve(static_cast<std::size_t>(worker_count));
  for (int i = 0; i < worker_count; ++i) {
    auto c = Conn::connect(conn_config(my));
    if (!c) return std::unexpected(c.error());
    if (auto r = c->exec("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"); !r) {
      return std::unexpected(r.error());
    }
    if (auto r = c->exec("SET SESSION time_zone = '+00:00'"); !r) {
      return std::unexpected(r.error());
    }
    workers.push_back(std::move(*c));
  }

  const auto read_point = [&]() -> std::expected<Position, Error> {
    auto facts = read_server_facts(*control);
    if (!facts) return std::unexpected(facts.error());
    const auto ordinal =
        (static_cast<std::uint64_t>(binlog_file_sequence(facts->current_file)) << 40) |
        (facts->current_position & ((1ULL << 40) - 1));
    return Position::mysql(ordinal, facts->gtid_executed);
  };

  if (opts.no_lock) {
    auto point = read_point();
    if (!point) return std::unexpected(point.error());
    built->set_point(*point);
    for (auto& w : workers) {
      if (auto r = w.exec("START TRANSACTION WITH CONSISTENT SNAPSHOT"); !r) {
        return std::unexpected(r.error());
      }
    }
  } else {
    if (auto r = control->exec("FLUSH TABLES WITH READ LOCK"); !r) {
      return std::unexpected(Error{
          ErrorClass::source_privilege,
          "FLUSH TABLES WITH READ LOCK failed (" + r.error().message +
              "). It needs the RELOAD privilege and is unavailable on some managed "
              "MySQL. Use --no-lock, which records the position first and lets the keyed "
              "apply absorb the overlap."});
    }
    auto point = read_point();
    std::expected<void, Error> snapshots{};
    if (point) {
      built->set_point(*point);
      for (auto& w : workers) {
        snapshots = w.exec("START TRANSACTION WITH CONSISTENT SNAPSHOT");
        if (!snapshots) break;
      }
    }
    // Released whatever happened: a global read lock left behind freezes the customer's
    // primary.
    (void)control->exec("UNLOCK TABLES");
    if (!point) return std::unexpected(point.error());
    if (!snapshots) return std::unexpected(snapshots.error());
  }
  if (opts.verbose) {
    std::printf("resync consistent point %s%s\n",
                built->consistent_point().to_string().c_str(),
                opts.no_lock ? " (--no-lock: the window is delivered twice)"
                             : " under FLUSH TABLES WITH READ LOCK");
  }

  // --- chunk plan -------------------------------------------------------------------
  //
  // From the key span, never a row estimate: `TABLE_ROWS` is an InnoDB sample that reads 0
  // on a freshly loaded table, and a unique key makes the span an exact upper bound on
  // rows per chunk.
  struct Chunk {
    std::string low, high;
  };
  std::vector<Chunk> chunks;
  if (integer_key) {
    auto bounds = control->query("SELECT MIN(" + my_ident(key_column) + "), MAX(" +
                                 my_ident(key_column) + ") FROM " + my_ident(schema) + "." +
                                 my_ident(table));
    if (!bounds) return std::unexpected(bounds.error());
    const auto lo_text = bounds->at(0, 0);
    const auto hi_text = bounds->at(0, 1);
    if (lo_text && hi_text) {
      const auto lo = std::strtoll(lo_text->c_str(), nullptr, 10);
      const auto hi = std::strtoll(hi_text->c_str(), nullptr, 10);
      const std::uint64_t step = std::max<std::uint64_t>(1, opts.rows_per_partition);
      for (std::int64_t start = lo; start <= hi;) {
        const std::int64_t end = (static_cast<std::uint64_t>(hi - start) < step)
                                     ? hi
                                     : start + static_cast<std::int64_t>(step) - 1;
        chunks.push_back({std::to_string(start), std::to_string(end)});
        if (end == hi) break;
        start = end + 1;
      }
    }
  }
  if (chunks.empty()) chunks.push_back({std::string(), std::string()});

  // --- copy -------------------------------------------------------------------------
  //
  // Not per-chunk transactional the way the initial snapshot is: the shadow is discarded
  // wholesale on any failure (it is dropped at the top of the next attempt), so there is
  // no partial state worth resuming and therefore no progress ledger to keep in step.
  std::mutex mu;
  std::atomic<std::size_t> next_index{0};
  std::atomic<bool> failed{false};
  Error first_error{ErrorClass::internal, ""};

  const auto worker_body = [&](std::size_t index) {
    auto out = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (!out) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = out.error();
      return;
    }
    auto& src = workers[index];
    const auto copy_sql = "COPY " + shadow + " (" + column_list + ") FROM STDIN";
    const auto page_limit = std::max<std::uint64_t>(1, opts.rows_per_partition);
    for (;;) {
      if (failed.load() || stop.load(std::memory_order_relaxed)) break;
      const auto i = next_index.fetch_add(1);
      if (i >= chunks.size()) break;
      std::string cursor;
      std::uint64_t chunk_rows = 0;
      for (;;) {
        std::string sql = "SELECT " + select_list + " FROM " + my_ident(schema) + "." +
                          my_ident(table);
        if (!chunks[i].low.empty()) {
          sql += " WHERE " + my_ident(key_column) + " BETWEEN " + chunks[i].low + " AND " +
                 chunks[i].high;
        } else if (!key_column.empty()) {
          // Keyset pagination, bounded per page — a whole table in one result set is the
          // larger-than-memory north star broken in the smallest possible way.
          if (!cursor.empty()) sql += " WHERE " + my_ident(key_column) + " > " + sql_quote(cursor);
          sql += " ORDER BY " + my_ident(key_column) + " LIMIT " + std::to_string(page_limit);
        }
        auto res = src.query(sql);
        if (!res) {
          std::lock_guard lock(mu);
          if (!failed.exchange(true)) first_error = res.error();
          return;
        }
        if (res->size() == 0) break;
        std::size_t key_index = 0;
        for (std::size_t c = 0; c < columns->size(); ++c) {
          if ((*columns)[c].name == key_column) key_index = c;
        }
        std::string body;
        for (const auto& row : res->rows) {
          for (std::size_t c = 0; c < row.size(); ++c) {
            if (c > 0) body.push_back('\t');
            if (!row[c]) {
              body += "\\N";
            } else {
              append_copy_escaped(body, *row[c]);
            }
          }
          body.push_back('\n');
        }
        if (auto r = copy_in(*out, copy_sql, body); !r) {
          std::lock_guard lock(mu);
          if (!failed.exchange(true)) first_error = r.error();
          return;
        }
        chunk_rows += res->size();
        if (!chunks[i].low.empty() || key_column.empty()) break;
        cursor = res->rows.back()[key_index].value_or("");
        if (cursor.empty() || res->size() < page_limit) break;
      }
      std::lock_guard lock(mu);
      built->add_rows(chunk_rows);
      if (opts.verbose && chunk_rows > 0) {
        std::printf("  copied %s: %llu rows\n",
                    chunks[i].low.empty() ? "keyset" : (chunks[i].low + "-" + chunks[i].high).c_str(),
                    static_cast<unsigned long long>(chunk_rows));
      }
    }
    (void)src.exec("COMMIT");
  };

  {
    std::vector<std::thread> threads;
    threads.reserve(static_cast<std::size_t>(worker_count));
    for (int i = 0; i < worker_count; ++i) {
      threads.emplace_back(worker_body, static_cast<std::size_t>(i));
    }
    for (auto& t : threads) t.join();
  }
  if (failed.load()) return std::unexpected(first_error);
  if (stop.load(std::memory_order_relaxed)) {
    return std::unexpected(Error{ErrorClass::internal,
                                 "resync interrupted before the swap; nothing was swapped"});
  }
  if (opts.verbose) {
    std::printf("shadow built: %llu rows at %s\n",
                static_cast<unsigned long long>(built->rows_copied()),
                built->consistent_point().to_string().c_str());
  }
  return std::unique_ptr<ResyncShadow>(std::move(built));
}

}  // namespace lb::mysql
