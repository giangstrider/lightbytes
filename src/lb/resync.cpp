#include "lb/resync.hpp"

#include <algorithm>
#include <cctype>
#include <memory>
#include <atomic>
#include <cstdio>
#include <mutex>
#include <thread>
#include <vector>

#include "lb/pg/conn.hpp"
#include "lb/pg/replication.hpp"
#include "lb/pipeline.hpp"
#include "lb/position.hpp"
#include "lb/sink/postgres.hpp"
#include "lb/snapshot.hpp"
#include "lb/source/ops.hpp"

namespace lb {

namespace {

constexpr std::uint32_t kMaxBlock = 0xFFFFFFFFu;

std::string quote_literal(std::string_view s) {
  std::string out = "'";
  for (const char c : s) {
    out.push_back(c);
    if (c == '\'') out.push_back('\'');
  }
  out.push_back('\'');
  return out;
}

std::unexpected<Error> fail(ErrorClass cls, std::string msg) {
  return std::unexpected(Error{cls, std::move(msg)});
}

}  // namespace

// Public so the per-source shadow builders spell a name the same way the swap does.
std::string quote_ident(std::string_view name) {
  std::string out = "\"";
  for (const char c : name) {
    out.push_back(c);
    if (c == '"') out.push_back('"');
  }
  out.push_back('"');
  return out;
}

std::string resync_slot_name(const std::string& pipeline_slot) {
  static constexpr std::string_view kSuffix = "_rs";
  std::string base = pipeline_slot;
  if (base.size() + kSuffix.size() > 63) base.resize(63 - kSuffix.size());
  return base + std::string(kSuffix);
}


// The Postgres source's half of a resync: the resync slot with its exported snapshot, the
// shadow table built from the source catalog, and the CTID copy pinned to that snapshot.
//
// This is the code that used to live inline in `run_resync`, moved rather than rewritten.
// The resync rig is the only thing that can tell a correct swap from a lucky one, and a
// rewrite would have quietly changed what it was proving.
class PostgresResyncShadow final : public ResyncShadow {
 public:
  PostgresResyncShadow(pg::ReplicationStream conn, std::string slot, std::string table)
      : conn_(std::move(conn)), slot_(std::move(slot)), table_(std::move(table)) {}

  // The slot pins WAL on the customer's primary from the moment it is created, so owning
  // it here is what makes every error path safe: it cannot survive a failure.
  ~PostgresResyncShadow() override {
    if (!slot_.empty()) (void)conn_.drop_slot(slot_);
  }

  Position consistent_point() const override { return point_; }
  std::uint64_t rows_copied() const override { return rows_; }
  std::string capture_name() const override { return slot_; }
  std::string shadow_table() const override { return table_; }
  void release_snapshot() override {
    // Any command on the creating connection ends the transaction holding the exported
    // snapshot, releasing the xmin it pinned on the source. The catch-up rounds can take a
    // while and there is no reason to block vacuum for them.
    if (!slot_.empty()) (void)conn_.identify_system();
  }

  void set_point(Position p) { point_ = std::move(p); }
  void add_rows(std::uint64_t n) { rows_ += n; }

 private:
  pg::ReplicationStream conn_;
  std::string slot_;
  std::string table_;
  Position point_;
  std::uint64_t rows_ = 0;
};

std::expected<std::unique_ptr<ResyncShadow>, Error> build_postgres_shadow(
    const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
    const std::atomic<bool>& stop) {
  const auto dot = opts.table.find('.');
  const std::string schema = opts.table.substr(0, dot);
  const std::string table = opts.table.substr(dot + 1);

  auto src_meta = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
  if (!src_meta) return std::unexpected(src_meta.error());

  // A table outside the publication would be swapped in correct and then drift
  // forever, which is worse than refusing.
  auto published = src_meta->query_value(
      "SELECT count(*)::text FROM pg_publication_tables "
      "WHERE pubname = $1 AND schemaname = $2 AND tablename = $3",
      {cfg.pg_source().publication, schema, table});
  if (!published) return std::unexpected(published.error());
  if (*published == "0") {
    return fail(ErrorClass::config,
                opts.table + " is not in publication '" + cfg.pg_source().publication +
                    "'; nothing would keep it current after the swap");
  }

  auto meta = src_meta->query(
      "SELECT c.oid::text, c.relpages, GREATEST(c.reltuples, 0)::bigint "
      "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
      "WHERE n.nspname = $1 AND c.relname = $2",
      {schema, table});
  if (!meta) return std::unexpected(meta.error());
  if (meta->rows() == 0) {
    return fail(ErrorClass::config, opts.table + " does not exist on the source");
  }
  const std::string source_oid(meta->get(0, 0));
  const auto relpages = static_cast<std::uint32_t>(std::stoul(std::string(meta->get(0, 1))));
  const auto reltuples = static_cast<std::uint64_t>(std::stoll(std::string(meta->get(0, 2))));

  const std::string shadow_table = "rs_" + source_oid;
  const std::string shadow = quote_ident(shadow_ns) + "." + quote_ident(shadow_table);
  const std::string slot = resync_slot_name(cfg.pg_source().slot);

  // Partitions from relpages, never COUNT(*) — same heuristic as the snapshot.
  std::vector<Partition> partitions;
  if (relpages == 0) {
    partitions.push_back({schema, table, 0, kMaxBlock});
  } else {
    const double rows_per_block =
        reltuples > 0 ? static_cast<double>(reltuples) / relpages : 60.0;
    auto blocks = static_cast<std::uint32_t>(
        rows_per_block > 0 ? static_cast<double>(opts.rows_per_partition) / rows_per_block
                           : relpages);
    if (blocks == 0) blocks = 1;
    for (std::uint32_t b = 0; b < relpages; b += blocks) {
      const std::uint32_t end = b + blocks;
      partitions.push_back({schema, table, b, end >= relpages ? kMaxBlock : end});
    }
  }

  if (opts.dry_run) {
    std::printf("  resync slot %s\n  shadow      %s\n  partitions  %zu (~%llu rows)\n",
                slot.c_str(), shadow.c_str(), partitions.size(),
                static_cast<unsigned long long>(reltuples));
    // No slot was created, so the empty capture name is what keeps the destructor from
    // dropping one that belongs to a real resync running elsewhere.
    auto probe = pg::ReplicationStream::connect(cfg.pg_source().dsn);
    if (!probe) return std::unexpected(probe.error());
    return std::unique_ptr<ResyncShadow>(
        new PostgresResyncShadow(std::move(*probe), std::string(), shadow_table));
  }

  auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
  if (!dst) return std::unexpected(dst.error());
  if (auto r = dst->query("CREATE SCHEMA IF NOT EXISTS " + quote_ident(shadow_ns)); !r) {
    return std::unexpected(r.error());
  }

  // --- 1. resync slot with an exported snapshot ------------------------------
  //
  // A leftover slot from an abandoned resync carries a stale consistent point,
  // so it goes. DROP_REPLICATION_SLOT fails while a slot is in use, which is
  // exactly the guard we want against two resyncs running at once.
  auto slot_conn = pg::ReplicationStream::connect(cfg.pg_source().dsn);
  if (!slot_conn) return std::unexpected(slot_conn.error());
  {
    auto existing = src_meta->query_value(
        "SELECT count(*)::text FROM pg_replication_slots WHERE slot_name = $1", {slot});
    if (existing && *existing != "0") {
      if (auto r = slot_conn->drop_slot(slot); !r) {
        return fail(ErrorClass::slot,
                    "resync slot '" + slot + "' exists and could not be dropped (" +
                        r.error().message + ") — another resync may be running");
      }
    }
  }
  auto created = slot_conn->ensure_slot(slot);
  if (!created) return std::unexpected(created.error());

  // Ownership of the slot passes here, and its destructor drops it. That is what makes
  // every error path below safe: the slot pins WAL on the customer's primary from the
  // moment it exists, so it must not survive a failure.
  auto built = std::make_unique<PostgresResyncShadow>(std::move(*slot_conn), slot, shadow_table);
  built->set_point(Position::pg(created->consistent_point));

  if (opts.verbose) {
    std::printf("resync slot '%s' at %s (snapshot %s)\n", slot.c_str(),
                built->consistent_point().to_string().c_str(), created->snapshot_name.c_str());
  }

  // --- 2. shadow table, mirroring the source's columns and primary key -------
  //
  // Rebuilt from scratch: a resync is a one-table operation and starting over is
  // cheaper than reasoning about a half-built shadow from a previous attempt.
  if (auto r = dst->query("DROP TABLE IF EXISTS " + shadow); !r) {
    return std::unexpected(r.error());
  }
  {
    auto ddl = src_meta->query_value(
        "SELECT 'CREATE TABLE ' || quote_ident($3) || '.' || quote_ident($4) "
        "|| ' (' || string_agg(quote_ident(a.attname) || ' ' || "
        "   format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum) || ')' "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped",
        {schema, table, shadow_ns, shadow_table});
    if (!ddl) return std::unexpected(ddl.error());
    if (auto r = dst->query(*ddl); !r) return std::unexpected(r.error());

    // The primary key is not decoration: it is what the catch-up's MERGE needs,
    // and what makes a re-copied partition impossible to duplicate silently.
    auto pk = src_meta->query(
        "SELECT a.attname FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
        "WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary "
        "ORDER BY array_position(i.indkey, a.attnum)",
        {schema, table});
    if (!pk) return std::unexpected(pk.error());
    if (pk->rows() == 0) {
      return fail(ErrorClass::config,
                  opts.table + " has no primary key; resync needs one to catch the shadow "
                               "up (the CDC apply path needs it too)");
    }
    std::string key_list;
    for (int k = 0; k < pk->rows(); ++k) {
      if (!key_list.empty()) key_list += ", ";
      key_list += quote_ident(pk->get(k, 0));
    }
    if (auto r = dst->query("ALTER TABLE " + shadow + " ADD PRIMARY KEY (" + key_list + ")");
        !r) {
      return std::unexpected(r.error());
    }
  }

  // --- 3. parallel copy into the shadow, pinned to the exported snapshot -----
  std::mutex mu;
  std::atomic<std::size_t> next_index{0};
  std::atomic<bool> failed{false};
  Error first_error{ErrorClass::internal, ""};
  const int worker_count =
      std::max(1, std::min<int>(opts.workers, static_cast<int>(partitions.size())));

  const auto worker = [&]() {
    auto src = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
    if (!src) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = src.error();
      return;
    }
    auto out = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (!out) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = out.error();
      return;
    }
    if (auto r = src->query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); !r) {
      std::lock_guard lock(mu);
      if (!failed.exchange(true)) first_error = r.error();
      return;
    }
    if (!created->snapshot_name.empty()) {
      if (auto r = src->query("SET TRANSACTION SNAPSHOT " +
                              quote_literal(created->snapshot_name));
          !r) {
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = r.error();
        return;
      }
    }
    for (;;) {
      if (failed.load() || stop.load(std::memory_order_relaxed)) break;
      const auto index = next_index.fetch_add(1);
      if (index >= partitions.size()) break;
      auto rows = copy_partition(*src, *out, partitions[index], shadow);
      if (!rows) {
        std::lock_guard lock(mu);
        if (!failed.exchange(true)) first_error = rows.error();
        break;
      }
      std::lock_guard lock(mu);
      built->add_rows(*rows);
      if (opts.verbose) {
        std::printf("  copied %s: %llu rows\n", partitions[index].id().c_str(),
                    static_cast<unsigned long long>(*rows));
      }
    }
    (void)src->query("COMMIT");
  };

  {
    std::vector<std::thread> threads;
    threads.reserve(worker_count);
    for (int i = 0; i < worker_count; ++i) threads.emplace_back(worker);
    for (auto& t : threads) t.join();
  }
  if (failed.load()) return std::unexpected(first_error);
  if (stop.load(std::memory_order_relaxed)) {
    return fail(ErrorClass::internal, "resync interrupted before the swap; nothing was swapped");
  }
  if (opts.verbose) {
    std::printf("shadow built: %llu rows at %s\n",
                static_cast<unsigned long long>(built->rows_copied()),
                built->consistent_point().to_string().c_str());
  }
  return std::unique_ptr<ResyncShadow>(std::move(built));
}

std::expected<ResyncStats, Error> run_resync(const Config& cfg, const ResyncOptions& opts,
                                            const std::atomic<bool>& stop) {
  ResyncStats stats;
  if (!cfg.sink_postgres) {
    return fail(ErrorClass::config, "resync currently targets [sink.postgres] only");
  }
  const auto dot = opts.table.find('.');
  if (dot == std::string::npos || dot == 0 || dot + 1 >= opts.table.size()) {
    return fail(ErrorClass::config,
                "--table must be schema-qualified, e.g. --table public.orders (got '" +
                    opts.table + "')");
  }
  const std::string schema = opts.table.substr(0, dot);
  const std::string table = opts.table.substr(dot + 1);
  const std::string shadow_ns = "lightbytes";
  const std::string live = quote_ident(schema) + "." + quote_ident(table);
  const std::string progress_id = cfg.pipeline_id() + ":resync:" + opts.table;

  if (opts.dry_run) std::printf("resync %s\n", opts.table.c_str());

  // Steps 1-2 are the source's: a shadow table populated at a consistent point, plus the
  // capture the rounds below stream from. Everything after this point is the same whatever
  // the source was, which is the whole reason it is split here.
  auto shadow_obj =
      source::ops_for(cfg.source_kind).build_shadow(cfg, opts, shadow_ns, stop);
  if (!shadow_obj) return std::unexpected(shadow_obj.error());
  const std::string shadow_table = (*shadow_obj)->shadow_table();
  const std::string shadow = quote_ident(shadow_ns) + "." + quote_ident(shadow_table);

  if (opts.dry_run) {
    std::printf("  progress id %s\n  replaced    kept as %s.%s_old_<pos>%s\n",
                progress_id.c_str(), shadow_ns.c_str(), shadow_table.c_str(),
                opts.drop_replaced ? " (dropped: --drop-replaced)" : "");
    return stats;
  }

  stats.shadow_point = (*shadow_obj)->consistent_point();
  stats.rows_copied = (*shadow_obj)->rows_copied();
  const std::string slot = (*shadow_obj)->capture_name();

  auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
  if (!dst) return std::unexpected(dst.error());

  (*shadow_obj)->release_snapshot();

  // The shadow reflects the source at the consistent point, so that is where its CDC
  // starts — same handover as the initial snapshot's. The position carries its kind,
  // because a MySQL ordinal stored in the typed pg_lsn column reads back as an LSN and
  // then satisfies the replay guard for every real ordinal below it.
  if (auto r = dst->query(std::string(sink::apply_progress_ddl())); !r) {
    return std::unexpected(r.error());
  }
  if (stats.shadow_point.kind() == PositionKind::pg_lsn) {
    if (auto r = dst->query(
            "INSERT INTO lightbytes.apply_progress "
            "  (pipeline_id, last_applied_commit_lsn, position_kind, last_applied_position, "
            "   last_applied_ordinal) "
            "VALUES ($1, $2::pg_lsn, 1, $2, $3::numeric) "
            "ON CONFLICT (pipeline_id) DO UPDATE SET "
            "  last_applied_commit_lsn = EXCLUDED.last_applied_commit_lsn,"
            "  position_kind = 1,"
            "  last_applied_position = EXCLUDED.last_applied_position,"
            "  last_applied_ordinal = EXCLUDED.last_applied_ordinal",
            {progress_id, stats.shadow_point.to_string(),
             std::to_string(stats.shadow_point.ordinal())});
        !r) {
      return std::unexpected(r.error());
    }
  } else {
    if (auto r = dst->query(
            "INSERT INTO lightbytes.apply_progress "
            "  (pipeline_id, position_kind, last_applied_position, last_applied_ordinal) "
            "VALUES ($1, $2, $3, $4::numeric) ON CONFLICT (pipeline_id) DO UPDATE SET "
            "  position_kind = EXCLUDED.position_kind,"
            "  last_applied_position = EXCLUDED.last_applied_position,"
            "  last_applied_ordinal = EXCLUDED.last_applied_ordinal",
            {progress_id, std::to_string(static_cast<int>(stats.shadow_point.kind())),
             stats.shadow_point.to_string(),
             std::to_string(stats.shadow_point.ordinal())});
        !r) {
      return std::unexpected(r.error());
    }
  }

  // --- 4. catch up, then swap while the live watermark is held still ---------
  ResyncTarget target{.slot = slot,
                      .progress_id = progress_id,
                      .source_table = opts.table,
                      .shadow_ns = shadow_ns,
                      .shadow_table = shadow_table};

  const auto live_exists = [&]() -> std::expected<bool, Error> {
    auto res = dst->query_value(
        "SELECT count(*)::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2",
        {schema, table});
    if (!res) return std::unexpected(res.error());
    return *res != "0";
  };

  for (int round = 1; round <= opts.max_rounds && !stop.load(std::memory_order_relaxed);
       ++round) {
    stats.rounds = round;

    PipelineOptions popts;
    popts.verbose = opts.verbose;
    popts.stop_when_caught_up = true;
    popts.admin_port = 0;  // the live pipeline owns the admin port
    popts.resync = target;
    auto caught = run_pipeline(cfg, popts, stop);
    if (!caught) return std::unexpected(caught.error());
    if (opts.verbose) {
      std::printf("round %d: shadow caught up to %s (%llu rows applied)\n", round,
                  caught->watermark.to_string().c_str(),
                  static_cast<unsigned long long>(caught->rows_applied));
    }

    if (auto r = dst->query("BEGIN"); !r) return std::unexpected(r.error());
    const auto rollback = [&] { (void)dst->query("ROLLBACK"); };

    // Order matters. Taking the table lock first means any apply transaction
    // already in flight finishes (and records its watermark) before we read it,
    // and no later one can commit changes to this table. Taking the progress row
    // first instead would deadlock against exactly that in-flight transaction.
    auto have_live = live_exists();
    if (!have_live) {
      rollback();
      return std::unexpected(have_live.error());
    }
    if (*have_live) {
      if (auto r = dst->query("LOCK TABLE " + live + " IN ACCESS EXCLUSIVE MODE"); !r) {
        rollback();
        return std::unexpected(r.error());
      }
    }

    // The live pipeline's position, read through the kind-tagged columns rather than the
    // typed pg_lsn one. This comparison is the entire safety argument for the swap, and a
    // MySQL ordinal read as an LSN answers it wrongly in the direction that loses data:
    // `0/5FA` compares below almost every real ordinal, so the shadow would look current
    // when it was behind.
    Position live_watermark;
    {
      auto res = dst->query(
          "SELECT position_kind, last_applied_position FROM lightbytes.apply_progress "
          "WHERE pipeline_id = $1 FOR UPDATE",
          {cfg.pipeline_id()});
      if (!res) {
        rollback();
        return std::unexpected(res.error());
      }
      if (res->rows() > 0 && !res->is_null(0, 1)) {
        const auto kind = static_cast<PositionKind>(std::stoi(std::string(res->get(0, 0))));
        auto parsed = Position::parse(kind, std::string(res->get(0, 1)));
        if (!parsed) {
          // A progress row that does not parse must stop the swap. Treating it as zero
          // would make the shadow look current and discard whatever the live pipeline had
          // already applied above it.
          rollback();
          return fail(ErrorClass::sink_apply,
                      "the live pipeline's recorded position '" + std::string(res->get(0, 1)) +
                          "' did not parse, so the swap cannot be shown to be safe");
        }
        live_watermark = *parsed;
      }
    }
    if (!live_watermark.unset() && !caught->watermark.unset() &&
        caught->watermark.kind() != live_watermark.kind()) {
      rollback();
      return fail(ErrorClass::internal,
                  "the shadow and the live pipeline recorded positions of different kinds, "
                  "which cannot be ordered against each other");
    }

    if (caught->watermark < live_watermark) {
      // The live pipeline moved on while we were copying. Everything it applied
      // to the old table above our position would be lost by swapping now, and
      // it will never be re-delivered, so go round again from where we are.
      rollback();
      if (opts.verbose) {
        std::printf("round %d: live pipeline at %s, shadow at %s — catching up again\n", round,
                    live_watermark.to_string().c_str(), caught->watermark.to_string().c_str());
      }
      continue;
    }

    // `rs_old_<table id>_<position>`. The prefix is load-bearing: it is how an operator
    // (and the rig) finds kept copies, and keeping it distinct from the shadow's own
    // `rs_<id>` prefix is what makes a stale shadow index distinguishable from a
    // legitimately-kept one. The id comes from the shadow's name rather than a Postgres
    // OID, so it works for a source that has no OIDs.
    const std::string table_id =
        shadow_table.starts_with("rs_") ? shadow_table.substr(3) : shadow_table;
    const std::string replaced = "rs_old_" + table_id + "_" + live_watermark.to_string();
    // A position's text is not an identifier: a Postgres LSN carries '/', and a MySQL
    // position carries '|', ':', '-' and a UUID. Anything but alphanumerics becomes '_' so
    // the name is legal whatever the source was, and the length is capped because Postgres
    // truncates identifiers at 63 bytes — silently, which would collide two kept copies.
    std::string replaced_ident;
    for (const char c : replaced) {
      replaced_ident.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
    }
    if (replaced_ident.size() > 60) replaced_ident.resize(60);

    // Constraint names have to be moved deliberately. RENAME TO does not touch a
    // table's indexes and SET SCHEMA drags them along, so a naive swap leaves the
    // shadow's `rs_<oid>_pkey` sitting on the operator's table and marches the
    // old `<table>_pkey` into the lightbytes schema — where the next resync
    // collides with it. Both names are therefore handled explicitly, and the
    // table that comes out the other side keeps the primary key name it had.
    const auto pk_name = [&](const std::string& ns,
                             const std::string& name) -> std::expected<std::string, Error> {
      auto res = dst->query(
          "SELECT c.conname FROM pg_constraint c "
          "JOIN pg_class t ON t.oid = c.conrelid "
          "JOIN pg_namespace n ON n.oid = t.relnamespace "
          "WHERE n.nspname = $1 AND t.relname = $2 AND c.contype = 'p'",
          {ns, name});
      if (!res) return std::unexpected(res.error());
      return res->rows() > 0 ? std::string(res->get(0, 0)) : std::string();
    };

    auto live_pk = pk_name(schema, table);
    if (!live_pk) {
      rollback();
      return std::unexpected(live_pk.error());
    }
    auto shadow_pk = pk_name(shadow_ns, shadow_table);
    if (!shadow_pk) {
      rollback();
      return std::unexpected(shadow_pk.error());
    }
    const std::string final_pk = live_pk->empty() ? table + "_pkey" : *live_pk;

    if (*have_live) {
      if (!live_pk->empty()) {
        if (auto r = dst->query("ALTER TABLE " + live + " RENAME CONSTRAINT " +
                                quote_ident(*live_pk) + " TO " +
                                quote_ident(replaced_ident + "_pkey"));
            !r) {
          rollback();
          return std::unexpected(r.error());
        }
      }
      if (auto r = dst->query("ALTER TABLE " + live + " RENAME TO " +
                              quote_ident(replaced_ident));
          !r) {
        rollback();
        return std::unexpected(r.error());
      }
      if (auto r = dst->query("ALTER TABLE " + quote_ident(schema) + "." +
                              quote_ident(replaced_ident) + " SET SCHEMA " +
                              quote_ident(shadow_ns));
          !r) {
        rollback();
        return std::unexpected(r.error());
      }
    }
    if (auto r = dst->query("ALTER TABLE " + shadow + " SET SCHEMA " + quote_ident(schema)); !r) {
      rollback();
      return std::unexpected(r.error());
    }
    if (auto r = dst->query("ALTER TABLE " + quote_ident(schema) + "." +
                            quote_ident(shadow_table) + " RENAME TO " + quote_ident(table));
        !r) {
      rollback();
      return std::unexpected(r.error());
    }
    if (!shadow_pk->empty() && *shadow_pk != final_pk) {
      if (auto r = dst->query("ALTER TABLE " + live + " RENAME CONSTRAINT " +
                              quote_ident(*shadow_pk) + " TO " + quote_ident(final_pk));
          !r) {
        rollback();
        return std::unexpected(r.error());
      }
    }
    // The shadow's progress row has served its purpose; leaving it behind would
    // make the next resync of this table resume from a stale position.
    if (auto r = dst->query("DELETE FROM lightbytes.apply_progress WHERE pipeline_id = $1",
                            {progress_id});
        !r) {
      rollback();
      return std::unexpected(r.error());
    }
    if (opts.drop_replaced && *have_live) {
      if (auto r = dst->query("DROP TABLE " + quote_ident(shadow_ns) + "." +
                              quote_ident(replaced_ident));
          !r) {
        rollback();
        return std::unexpected(r.error());
      }
    }
    if (auto r = dst->query("COMMIT"); !r) {
      rollback();
      return std::unexpected(r.error());
    }

    stats.swapped = true;
    stats.swapped_at = live_watermark;
    if (*have_live && !opts.drop_replaced) {
      stats.replaced_table = shadow_ns + "." + replaced_ident;
    }
    return stats;
  }

  if (stop.load(std::memory_order_relaxed)) {
    return fail(ErrorClass::internal,
                "resync interrupted before the swap; the destination table is untouched");
  }
  return fail(ErrorClass::internal,
              "resync could not catch up to the live pipeline in " +
                  std::to_string(opts.max_rounds) +
                  " round(s); the shadow is built and left in place. Retry, or stop the "
                  "pipeline briefly so the swap can win the race.");
}

}  // namespace lb
