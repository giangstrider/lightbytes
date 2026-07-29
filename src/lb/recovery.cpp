#include "lb/recovery.hpp"

#include <cstdio>

#include "lb/check.hpp"
#include "lb/pg/replication.hpp"
#include "lb/resync.hpp"

namespace lb {

SlotAssessment assess_slot(const std::string& slot, const SlotFacts& facts, Lsn watermark) {
  // Nothing applied means nothing to be inconsistent with. `snapshot` seeds the
  // watermark at the slot's consistent point, so this is genuinely the
  // never-run case, not a lost one.
  if (watermark.value == 0) {
    return {SlotHealth::fresh, "nothing applied yet"};
  }

  if (!facts.exists) {
    // Without this the pipeline would helpfully create a fresh slot and then
    // resume from the old watermark — which START_REPLICATION silently clamps up
    // to the new slot's position, skipping every change in between.
    return {SlotHealth::invalidated,
            "replication slot '" + slot + "' no longer exists, but the destination is at " +
                watermark.to_string() +
                ": the WAL needed to carry on from there has not been retained"};
  }
  if (facts.wal_status == "lost") {
    return {SlotHealth::invalidated,
            "slot '" + slot + "' has wal_status=lost" +
                (facts.invalidation_reason.empty() ? ""
                                                   : " (" + facts.invalidation_reason + ")") +
                ": Postgres has removed WAL this pipeline still needed"};
  }
  if (!facts.invalidation_reason.empty()) {
    return {SlotHealth::invalidated,
            "slot '" + slot + "' was invalidated: " + facts.invalidation_reason};
  }
  // We only ever report a flush position the destination has already recorded, so
  // the slot cannot legitimately be ahead of the watermark. If it is, something
  // outside this pipeline moved it — a slot dropped and recreated under the same
  // name, or pg_replication_slot_advance — and START_REPLICATION would clamp us
  // forward over the gap without a word.
  if (facts.confirmed_flush.value > watermark.value) {
    return {SlotHealth::invalidated,
            "slot '" + slot + "' has confirmed_flush " + facts.confirmed_flush.to_string() +
                " ahead of the destination watermark " + watermark.to_string() +
                ": something outside this pipeline moved the slot, and resuming would skip "
                "the WAL in between"};
  }
  return {SlotHealth::ok, ""};
}

std::string invalidation_reason_expr(int server_version_num) {
  if (server_version_num >= 170000) return "coalesce(invalidation_reason::text, '')";
  // PG16's column is named for recovery conflicts and documented that way, but
  // it is observably true for a WAL-removal invalidation as well — which is why
  // PG17 renamed it. So it means "invalidated", with no reason attached; saying
  // "conflicting with recovery" here would report the wrong cause. NULL for
  // physical slots and for healthy ones, which the CASE handles without a
  // coalesce.
  if (server_version_num >= 160000) {
    return "CASE WHEN conflicting THEN 'invalidated, reason not reported before PG17' "
           "ELSE '' END";
  }
  return "''::text";
}

std::expected<SlotFacts, Error> read_slot_facts(const pg::Conn& src, const std::string& slot) {
  const std::string sql = "SELECT wal_status, coalesce(confirmed_flush_lsn::text, '0/0'), " +
                          invalidation_reason_expr(src.server_version_num()) +
                          " FROM pg_replication_slots WHERE slot_name = $1";
  auto res = src.query(sql, {slot});
  if (!res) return std::unexpected(res.error());

  SlotFacts facts;
  if (res->rows() == 0) return facts;  // exists = false
  facts.exists = true;
  facts.wal_status = std::string(res->get(0, 0));
  facts.confirmed_flush = Lsn::parse(std::string(res->get(0, 1))).value_or(Lsn{});
  facts.invalidation_reason = std::string(res->get(0, 2));
  return facts;
}

std::expected<RecoveryStats, Error> recover_from_invalidation(const Config& cfg, bool verbose,
                                                              const std::atomic<bool>& stop) {
  RecoveryStats stats;
  if (!cfg.sink_postgres) {
    // Belt and braces. `Config::validate()` refuses an explicit `resnapshot` on a
    // non-Postgres sink at LOAD, and defaults the un-asked-for case to "fail", so
    // this is not reachable through the ordinary path any more — which is the
    // point: an operator used to discover the policy could not run at the exact
    // moment they were relying on it, mid-outage. It stays as a guard because a
    // future caller could reach it another way, and a wrong answer here rebuilds
    // nothing while reporting success.
    return std::unexpected(Error{
        ErrorClass::config,
        "slot-invalidation recovery rebuilds tables by COPYing into [sink.postgres]; "
        "this pipeline has no Postgres destination. Use on_slot_invalidation = "
        "\"fail\", which is the default for this sink."});
  }

  auto src = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
  if (!src) return std::unexpected(src.error());
  auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
  if (!dst) return std::unexpected(dst.error());

  // Which tables have to be rebuilt: everything published and selected. Read
  // before the new slot exists, because this list is what the rest of recovery
  // is measured against.
  auto tables = src->query(
      "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = $1 "
      "ORDER BY 1, 2",
      {cfg.pg_source().publication});
  if (!tables) return std::unexpected(tables.error());
  std::vector<std::string> todo;
  for (int i = 0; i < tables->rows(); ++i) {
    const std::string qualified =
        std::string(tables->get(i, 0)) + "." + std::string(tables->get(i, 1));
    if (table_selected(cfg.tables, qualified)) todo.push_back(qualified);
  }
  if (todo.empty()) {
    return std::unexpected(Error{ErrorClass::source_privilege,
                                 "publication '" + cfg.pg_source().publication +
                                     "' covers no selected tables; there is nothing to rebuild"});
  }

  // --- 1. a slot we can actually stream from -------------------------------
  auto slot_conn = pg::ReplicationStream::connect(cfg.pg_source().dsn);
  if (!slot_conn) return std::unexpected(slot_conn.error());
  {
    auto facts = read_slot_facts(*src, cfg.pg_source().slot);
    if (!facts) return std::unexpected(facts.error());
    if (facts->exists) {
      if (auto r = slot_conn->drop_slot(cfg.pg_source().slot); !r) {
        return std::unexpected(Error{
            ErrorClass::slot,
            "could not drop the invalidated slot '" + cfg.pg_source().slot + "': " + r.error().message +
                " — if another process holds it, stop that first"});
      }
    }
  }
  auto fresh = slot_conn->ensure_slot(cfg.pg_source().slot);
  if (!fresh) return std::unexpected(fresh.error());
  stats.new_start = fresh->consistent_point;
  if (verbose) {
    std::printf("recovery: new slot '%s' at %s; rebuilding %zu table(s)\n",
                cfg.pg_source().slot.c_str(), stats.new_start.to_string().c_str(), todo.size());
  }
  // From here the WAL we need is pinned, so releasing the exported snapshot's
  // xmin costs nothing and unblocks vacuum for what may be a long rebuild.
  (void)slot_conn->identify_system();

  // --- 2. rebuild each table -----------------------------------------------
  //
  // Each resync swaps under the live pipeline's progress row, which still holds
  // the old unreachable watermark. That is exactly what makes every swap win
  // here: the shadow is at a position past it by construction.
  for (const auto& qualified : todo) {
    if (stop.load(std::memory_order_relaxed)) {
      return std::unexpected(Error{ErrorClass::internal,
                                   "recovery interrupted after " +
                                       std::to_string(stats.tables_resynced) + " of " +
                                       std::to_string(todo.size()) +
                                       " table(s); rerun to resume — the watermark has not "
                                       "moved, so the next start picks recovery back up"});
    }
    ResyncOptions ropts;
    ropts.table = qualified;
    ropts.verbose = verbose;
    auto r = run_resync(cfg, ropts, stop);
    if (!r) {
      return std::unexpected(Error{r.error().cls,
                                   "recovery failed rebuilding " + qualified + ": " +
                                       r.error().message});
    }
    ++stats.tables_resynced;
    stats.rows_copied += r->rows_copied;
    if (!r->replaced_table.empty()) stats.replaced_tables.push_back(r->replaced_table);
    if (verbose) {
      std::printf("recovery: %s rebuilt (%llu rows)\n", qualified.c_str(),
                  static_cast<unsigned long long>(r->rows_copied));
    }
  }

  // --- 3. and only now is the pipeline allowed to resume from P -------------
  //
  // A plain assignment rather than the GREATEST used everywhere else: recovery is
  // authoritative about where the destination now stands. It happens to be a
  // forward move in every case — P is the source's WAL position at slot creation,
  // so it is past anything that was ever applied — but the intent here is "this
  // is the truth now", not "raise it if higher".
  if (auto r = dst->query(
          "INSERT INTO lightbytes.apply_progress "
          "  (pipeline_id, last_applied_commit_lsn, position_kind, last_applied_position) "
          "VALUES ($1, $2::pg_lsn, 1, $2) ON CONFLICT (pipeline_id) DO UPDATE SET "
          "  last_applied_commit_lsn = EXCLUDED.last_applied_commit_lsn, "
          "  last_applied_position = EXCLUDED.last_applied_position, updated_at = now()",
          {cfg.pipeline_id(), stats.new_start.to_string()});
      !r) {
    return std::unexpected(r.error());
  }
  return stats;
}

}  // namespace lb
