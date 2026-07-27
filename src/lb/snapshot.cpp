#include "lb/snapshot.hpp"

#include <libpq-fe.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <mutex>
#include <thread>

#include "lb/check.hpp"
#include "lb/pg/conn.hpp"
#include "lb/pg/replication.hpp"

namespace lb {

namespace {

std::string quote_ident(std::string_view name) {
  std::string out = "\"";
  for (const char c : name) {
    out.push_back(c);
    if (c == '"') out.push_back('"');
  }
  out.push_back('"');
  return out;
}

std::string quote_literal(std::string_view s) {
  std::string out = "'";
  for (const char c : s) {
    out.push_back(c);
    if (c == '\'') out.push_back('\'');
  }
  out.push_back('\'');
  return out;
}

constexpr std::uint32_t kMaxBlock = 0xFFFFFFFFu;

// Streams one CTID range from source to target: COPY TO STDOUT piped straight
// into COPY FROM STDIN. Bytes move source -> client -> target without ever
// being parsed into rows — the "do no work" path for bulk load.
//
// The caller wraps this in a destination transaction together with the ledger
// insert, so a partition's rows and its "done" record commit or vanish
// together. Recording completion separately would be a dual write: a crash in
// the gap re-copies the partition and duplicates every row in it.
std::expected<std::uint64_t, Error> copy_partition(pg::Conn& src, pg::Conn& dst,
                                                   const Partition& part) {
  const std::string relation = quote_ident(part.schema) + "." + quote_ident(part.table);
  std::string predicate;
  if (part.end_block == kMaxBlock) {
    predicate = "ctid >= '(" + std::to_string(part.start_block) + ",0)'::tid";
  } else {
    predicate = "ctid >= '(" + std::to_string(part.start_block) + ",0)'::tid AND ctid < '(" +
                std::to_string(part.end_block) + ",0)'::tid";
  }
  const std::string src_sql =
      "COPY (SELECT * FROM " + relation + " WHERE " + predicate + ") TO STDOUT";
  const std::string dst_sql = "COPY " + relation + " FROM STDIN";

  PGconn* s = src.raw();
  PGconn* d = dst.raw();

  PGresult* sres = PQexec(s, src_sql.c_str());
  if (PQresultStatus(sres) != PGRES_COPY_OUT) {
    Error err{ErrorClass::source_connectivity, PQresultErrorMessage(sres)};
    PQclear(sres);
    return std::unexpected(std::move(err));
  }
  PQclear(sres);

  PGresult* dres = PQexec(d, dst_sql.c_str());
  if (PQresultStatus(dres) != PGRES_COPY_IN) {
    Error err{ErrorClass::sink_apply, PQresultErrorMessage(dres)};
    PQclear(dres);
    // Drain the source COPY so the connection stays usable.
    char* buf = nullptr;
    while (PQgetCopyData(s, &buf, 0) > 0) PQfreemem(buf);
    return std::unexpected(std::move(err));
  }
  PQclear(dres);

  std::uint64_t rows = 0;
  for (;;) {
    char* buf = nullptr;
    const int len = PQgetCopyData(s, &buf, /*async=*/0);
    if (len > 0) {
      const int rc = PQputCopyData(d, buf, len);
      PQfreemem(buf);
      if (rc <= 0) {
        return std::unexpected(Error{ErrorClass::sink_apply, PQerrorMessage(d)});
      }
      ++rows;
      continue;
    }
    if (len == -1) break;  // end of source data
    if (len == -2) {
      (void)PQputCopyEnd(d, "source COPY failed");
      return std::unexpected(Error{ErrorClass::source_connectivity, PQerrorMessage(s)});
    }
  }

  PGresult* send = PQgetResult(s);
  if (PQresultStatus(send) != PGRES_COMMAND_OK) {
    Error err{ErrorClass::source_connectivity, PQresultErrorMessage(send)};
    PQclear(send);
    (void)PQputCopyEnd(d, "source COPY failed");
    return std::unexpected(std::move(err));
  }
  PQclear(send);
  while ((send = PQgetResult(s)) != nullptr) PQclear(send);

  if (PQputCopyEnd(d, nullptr) <= 0) {
    return std::unexpected(Error{ErrorClass::sink_apply, PQerrorMessage(d)});
  }
  PGresult* dend = PQgetResult(d);
  if (PQresultStatus(dend) != PGRES_COMMAND_OK) {
    Error err{ErrorClass::sink_apply, PQresultErrorMessage(dend)};
    PQclear(dend);
    while ((dend = PQgetResult(d)) != nullptr) PQclear(dend);
    return std::unexpected(std::move(err));
  }
  PQclear(dend);
  while ((dend = PQgetResult(d)) != nullptr) PQclear(dend);
  return rows;
}

}  // namespace

std::string Partition::id() const {
  return schema + "." + table + ":" + std::to_string(start_block) + "-" +
         (end_block == kMaxBlock ? std::string("end") : std::to_string(end_block));
}

std::expected<SnapshotStats, Error> run_snapshot(const Config& cfg,
                                                 const SnapshotOptions& opts,
                                                 const std::atomic<bool>& stop) {
  SnapshotStats stats;
  if (!cfg.sink_postgres) {
    return std::unexpected(
        Error{ErrorClass::config, "snapshot currently targets [sink.postgres] only"});
  }

  // --- 1. slot with an exported snapshot; this connection then stays idle ---
  auto slot_conn = pg::ReplicationStream::connect(cfg.source.dsn);
  if (!slot_conn) return std::unexpected(slot_conn.error());

  auto slot = slot_conn->ensure_slot(cfg.source.slot);
  if (!slot) return std::unexpected(slot.error());
  if (!slot->created && !opts.resume) {
    return std::unexpected(Error{
        ErrorClass::slot,
        "slot '" + cfg.source.slot +
            "' already exists, so no consistent snapshot can be exported. "
            "Use --resume to finish an interrupted snapshot, or drop the slot to start over."});
  }
  stats.consistent_point = slot->consistent_point;
  if (opts.verbose) {
    std::printf("slot '%s' %s at %s%s\n", slot->name.c_str(),
                slot->created ? "created" : "reused", slot->consistent_point.to_string().c_str(),
                slot->snapshot_name.empty() ? "" : (" snapshot " + slot->snapshot_name).c_str());
  }

  // --- 2. plan partitions from relpages (never COUNT(*)) ---
  auto planner = pg::Conn::connect(cfg.source.dsn, ErrorClass::source_connectivity);
  if (!planner) return std::unexpected(planner.error());

  auto tables = planner->query(
      "SELECT n.nspname, c.relname, c.relpages, GREATEST(c.reltuples, 0)::bigint "
      "FROM pg_publication_tables pt "
      "JOIN pg_namespace n ON n.nspname = pt.schemaname "
      "JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename "
      "WHERE pt.pubname = $1 ORDER BY 1, 2",
      {cfg.source.publication});
  if (!tables) return std::unexpected(tables.error());

  SnapshotPlan plan;
  for (int i = 0; i < tables->rows(); ++i) {
    const std::string schema(tables->get(i, 0));
    const std::string table(tables->get(i, 1));
    if (!table_selected(cfg.tables, schema + "." + table)) continue;

    const auto relpages = static_cast<std::uint32_t>(std::stoul(std::string(tables->get(i, 2))));
    const auto reltuples = static_cast<std::uint64_t>(std::stoll(std::string(tables->get(i, 3))));
    plan.estimated_rows += reltuples;

    if (relpages == 0) {
      // Never analyzed or genuinely empty: one partition covering everything.
      plan.partitions.push_back({schema, table, 0, kMaxBlock});
      continue;
    }
    const double rows_per_block =
        reltuples > 0 ? static_cast<double>(reltuples) / relpages : 60.0;
    auto blocks_per_partition = static_cast<std::uint32_t>(
        rows_per_block > 0 ? static_cast<double>(opts.rows_per_partition) / rows_per_block
                           : relpages);
    if (blocks_per_partition == 0) blocks_per_partition = 1;

    for (std::uint32_t b = 0; b < relpages; b += blocks_per_partition) {
      const std::uint32_t end = b + blocks_per_partition;
      // The last partition runs to the end of the heap so rows written after
      // planning (but before the snapshot) are still inside some range.
      plan.partitions.push_back(
          {schema, table, b, end >= relpages ? kMaxBlock : end});
    }
  }
  stats.partitions_total = plan.partitions.size();
  if (opts.verbose) {
    std::printf("planned %zu partition(s) across %d table(s), ~%llu rows\n",
                plan.partitions.size(), tables->rows(),
                static_cast<unsigned long long>(plan.estimated_rows));
  }

  // --- 3. destination ledger: which partitions are already done ---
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

  // --- 3b. persist the plan; resume replays it verbatim ---
  //
  // Partition boundaries derive from relpages/reltuples, which autovacuum
  // moves under us. Re-planning on resume would produce DIFFERENT ranges than
  // the ones already recorded as done, so completed rows get copied again.
  // The plan is therefore written once and replayed, never recomputed.
  if (auto r = ledger->query(
          "CREATE TABLE IF NOT EXISTS lightbytes.snapshot_plan ("
          "  pipeline_id text NOT NULL,"
          "  partition_id text NOT NULL,"
          "  schema_name text NOT NULL,"
          "  table_name text NOT NULL,"
          "  start_block bigint NOT NULL,"
          "  end_block bigint NOT NULL,"
          "  PRIMARY KEY (pipeline_id, partition_id))");
      !r) {
    return std::unexpected(r.error());
  }

  {
    auto stored = ledger->query(
        "SELECT partition_id, schema_name, table_name, start_block, end_block "
        "FROM lightbytes.snapshot_plan WHERE pipeline_id = $1 ORDER BY partition_id",
        {cfg.source.slot});
    if (!stored) return std::unexpected(stored.error());

    if (stored->rows() > 0) {
      plan.partitions.clear();
      for (int i = 0; i < stored->rows(); ++i) {
        Partition p;
        p.schema = std::string(stored->get(i, 1));
        p.table = std::string(stored->get(i, 2));
        p.start_block = static_cast<std::uint32_t>(std::stoull(std::string(stored->get(i, 3))));
        p.end_block = static_cast<std::uint32_t>(std::stoull(std::string(stored->get(i, 4))));
        plan.partitions.push_back(std::move(p));
      }
      if (opts.verbose) {
        std::printf("replaying stored plan: %zu partition(s)\n", plan.partitions.size());
      }
    } else {
      for (const auto& p : plan.partitions) {
        if (auto r = ledger->query(
                "INSERT INTO lightbytes.snapshot_plan (pipeline_id, partition_id, "
                "schema_name, table_name, start_block, end_block) "
                "VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
                {cfg.source.slot, p.id(), p.schema, p.table, std::to_string(p.start_block),
                 std::to_string(p.end_block)});
            !r) {
          return std::unexpected(r.error());
        }
      }
    }
    stats.partitions_total = plan.partitions.size();
  }

  std::vector<Partition> todo;
  {
    auto done = ledger->query(
        "SELECT partition_id FROM lightbytes.snapshot_progress WHERE pipeline_id = $1",
        {cfg.source.slot});
    if (!done) return std::unexpected(done.error());
    std::vector<std::string> done_ids;
    for (int i = 0; i < done->rows(); ++i) done_ids.emplace_back(done->get(i, 0));
    for (const auto& p : plan.partitions) {
      const auto pid = p.id();
      if (std::find(done_ids.begin(), done_ids.end(), pid) != done_ids.end()) {
        ++stats.partitions_skipped;
        continue;
      }
      todo.push_back(p);
    }
  }
  if (opts.verbose && stats.partitions_skipped > 0) {
    std::printf("resuming: %zu partition(s) already complete\n", stats.partitions_skipped);
  }

  // --- 4. copy partitions in parallel, all pinned to the exported snapshot ---
  std::mutex mu;
  std::atomic<std::size_t> next_index{0};
  std::atomic<bool> failed{false};
  Error first_error{ErrorClass::internal, ""};

  const int worker_count =
      std::max(1, std::min<int>(opts.workers, static_cast<int>(todo.size())));

  const auto worker = [&](int id) {
    auto src = pg::Conn::connect(cfg.source.dsn, ErrorClass::source_connectivity);
    if (!src) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = src.error();
      return;
    }
    auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (!dst) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = dst.error();
      return;
    }

    // Pin this worker to the exported snapshot: every worker then sees exactly
    // the state at the slot's consistent point.
    if (auto r = src->query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); !r) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = r.error();
      return;
    }
    if (!slot->snapshot_name.empty()) {
      if (auto r = src->query("SET TRANSACTION SNAPSHOT " +
                              quote_literal(slot->snapshot_name));
          !r) {
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = r.error();
        return;
      }
    }

    for (;;) {
      if (failed.load() || stop.load(std::memory_order_relaxed)) break;
      const auto index = next_index.fetch_add(1);
      if (index >= todo.size()) break;
      const Partition& part = todo[index];

      // Data and its completion record commit together (see copy_partition).
      if (auto r = dst->query("BEGIN"); !r) {
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = r.error();
        break;
      }
      auto rows = copy_partition(*src, *dst, part);
      if (!rows) {
        (void)dst->query("ROLLBACK");
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = rows.error();
        break;
      }
      // Record completion in the destination: a killed snapshot resumes at
      // partition granularity instead of restarting a multi-hour copy.
      if (auto r = dst->query(
              "INSERT INTO lightbytes.snapshot_progress (pipeline_id, partition_id, "
              "rows_copied) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
              {cfg.source.slot, part.id(), std::to_string(*rows)});
          !r) {
        (void)dst->query("ROLLBACK");
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = r.error();
        break;
      }
      if (auto r = dst->query("COMMIT"); !r) {
        (void)dst->query("ROLLBACK");
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = r.error();
        break;
      }
      {
        std::lock_guard lock(mu);
        stats.rows_copied += *rows;
        ++stats.partitions_done;
        if (opts.verbose) {
          std::printf("  [w%d] %s: %llu rows (%zu/%zu)\n", id, part.id().c_str(),
                      static_cast<unsigned long long>(*rows), stats.partitions_done,
                      todo.size());
        }
      }
    }
    (void)src->query("COMMIT");
  };

  // The target tables must exist before workers start streaming into them.
  // The primary key is mirrored too, not just the columns: it is what makes a
  // re-copied partition impossible to silently duplicate, and what the CDC
  // apply path needs for MERGE/ON CONFLICT once the snapshot hands over.
  {
    auto src_meta = pg::Conn::connect(cfg.source.dsn, ErrorClass::source_connectivity);
    if (!src_meta) return std::unexpected(src_meta.error());
    std::vector<std::string> created;
    for (const auto& p : plan.partitions) {
      const std::string qualified = p.schema + "." + p.table;
      if (std::find(created.begin(), created.end(), qualified) != created.end()) continue;
      created.push_back(qualified);

      auto ddl = src_meta->query_value(
          "SELECT 'CREATE TABLE IF NOT EXISTS ' || quote_ident($1) || '.' || quote_ident($2) "
          "|| ' (' || string_agg(quote_ident(a.attname) || ' ' || "
          "   format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum) || ')' "
          "FROM pg_attribute a "
          "JOIN pg_class c ON c.oid = a.attrelid "
          "JOIN pg_namespace n ON n.oid = c.relnamespace "
          "WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped",
          {p.schema, p.table});
      if (!ddl) return std::unexpected(ddl.error());
      if (auto r = ledger->query("CREATE SCHEMA IF NOT EXISTS " + quote_ident(p.schema)); !r) {
        return std::unexpected(r.error());
      }
      if (auto r = ledger->query(*ddl); !r) return std::unexpected(r.error());

      auto pk = src_meta->query(
          "SELECT a.attname FROM pg_index i "
          "JOIN pg_class c ON c.oid = i.indrelid "
          "JOIN pg_namespace n ON n.oid = c.relnamespace "
          "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
          "WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary "
          "ORDER BY array_position(i.indkey, a.attnum)",
          {p.schema, p.table});
      if (!pk) return std::unexpected(pk.error());
      if (pk->rows() == 0) continue;
      std::string key_list;
      for (int k = 0; k < pk->rows(); ++k) {
        if (!key_list.empty()) key_list += ", ";
        key_list += quote_ident(pk->get(k, 0));
      }
      // Idempotent: adding the constraint twice is not an error we care about.
      (void)ledger->query("ALTER TABLE " + quote_ident(p.schema) + "." + quote_ident(p.table) +
                          " ADD PRIMARY KEY (" + key_list + ")");
    }
  }

  std::vector<std::thread> threads;
  threads.reserve(worker_count);
  for (int i = 0; i < worker_count; ++i) threads.emplace_back(worker, i);
  for (auto& t : threads) t.join();

  if (failed.load()) return std::unexpected(first_error);
  if (stop.load(std::memory_order_relaxed)) {
    return std::unexpected(Error{ErrorClass::internal, "snapshot interrupted; rerun with --resume"});
  }

  // Seed the CDC watermark at the consistent point: everything at or below it
  // is already in the destination, so CDC starts exactly where the copy ended.
  if (auto r = ledger->query(
          "CREATE TABLE IF NOT EXISTS lightbytes.apply_progress ("
          "  pipeline_id text PRIMARY KEY,"
          "  last_applied_commit_lsn pg_lsn NOT NULL,"
          "  last_batch_id bigint NOT NULL DEFAULT 0,"
          "  updated_at timestamptz NOT NULL DEFAULT now())");
      !r) {
    return std::unexpected(r.error());
  }
  if (auto r = ledger->query(
          "INSERT INTO lightbytes.apply_progress (pipeline_id, last_applied_commit_lsn) "
          "VALUES ($1, $2::pg_lsn) ON CONFLICT (pipeline_id) DO UPDATE SET "
          "  last_applied_commit_lsn = GREATEST(lightbytes.apply_progress"
          ".last_applied_commit_lsn, EXCLUDED.last_applied_commit_lsn)",
          {cfg.source.slot, stats.consistent_point.to_string()});
      !r) {
    return std::unexpected(r.error());
  }

  return stats;
}

}  // namespace lb
