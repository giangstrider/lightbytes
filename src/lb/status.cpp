#include "lb/status.hpp"

#include <cstdio>

#include "lb/pg/conn.hpp"
#include "lb/recovery.hpp"

namespace lb {

namespace {

// Default alert thresholds. Slot-induced WAL growth is the single most common
// CDC-caused production outage, so it gets the loudest ladder.
constexpr std::uint64_t kLagWarnBytes = 256ull << 20;   // 256 MiB
constexpr std::uint64_t kLagCritBytes = 4ull << 30;     // 4 GiB
constexpr std::uint64_t kRetainedWarnBytes = 1ull << 30;
constexpr std::uint64_t kRetainedCritBytes = 16ull << 30;

}  // namespace

std::string human_bytes(std::uint64_t bytes) {
  char buf[32];
  if (bytes >= (1ull << 30)) {
    std::snprintf(buf, sizeof(buf), "%.1f GiB", static_cast<double>(bytes) / (1ull << 30));
  } else if (bytes >= (1ull << 20)) {
    std::snprintf(buf, sizeof(buf), "%.1f MiB", static_cast<double>(bytes) / (1ull << 20));
  } else if (bytes >= (1ull << 10)) {
    std::snprintf(buf, sizeof(buf), "%.1f KiB", static_cast<double>(bytes) / (1ull << 10));
  } else {
    std::snprintf(buf, sizeof(buf), "%llu B", static_cast<unsigned long long>(bytes));
  }
  return buf;
}

std::expected<PipelineStatus, Error> read_status(const Config& cfg) {
  PipelineStatus st;

  auto src = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
  if (!src) return std::unexpected(src.error());

  // The invalidation-reason column differs by version and asking the wrong one
  // errors rather than degrading, so the expression comes from one shared place
  // (recovery.hpp) — this was gated at PG16 and broke `status` outright there.
  const std::string slot_sql =
      "SELECT active, wal_status, restart_lsn::text, confirmed_flush_lsn::text, "
      "       pg_current_wal_lsn()::text, "
      "       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, "
      "       coalesce(pg_size_pretty(safe_wal_size), ''), " +
      invalidation_reason_expr(src->server_version_num()) +
      " FROM pg_replication_slots WHERE slot_name = $1";

  auto slot = src->query(slot_sql, {cfg.pg_source().slot});
  if (!slot) return std::unexpected(slot.error());
  if (slot->rows() > 0) {
    st.slot_exists = true;
    st.slot_active = slot->get(0, 0) == "t";
    st.wal_status = std::string(slot->get(0, 1));
    if (!slot->is_null(0, 2)) st.restart_lsn = Lsn::parse(std::string(slot->get(0, 2))).value_or(Lsn{});
    if (!slot->is_null(0, 3)) {
      st.confirmed_flush_lsn = Lsn::parse(std::string(slot->get(0, 3))).value_or(Lsn{});
    }
    st.current_wal_end = Lsn::parse(std::string(slot->get(0, 4))).value_or(Lsn{});
    if (!slot->is_null(0, 5)) {
      const auto diff = std::stoll(std::string(slot->get(0, 5)));
      st.retained_wal_bytes = diff > 0 ? static_cast<std::uint64_t>(diff) : 0;
    }
    st.safe_wal_size = std::string(slot->get(0, 6));
    st.invalidation_reason = std::string(slot->get(0, 7));
  } else {
    auto now = src->query_value("SELECT pg_current_wal_lsn()::text");
    if (now) st.current_wal_end = Lsn::parse(*now).value_or(Lsn{});
  }

  if (auto tables = src->query_value(
          "SELECT count(*)::text FROM pg_publication_tables WHERE pubname = $1",
          {cfg.pg_source().publication});
      tables) {
    st.published_tables = static_cast<std::size_t>(std::stoul(*tables));
  }

  if (cfg.sink_postgres) {
    auto dst = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (dst) {
      st.sink_reachable = true;
      if (auto wm = dst->query(
              "SELECT last_applied_commit_lsn::text FROM lightbytes.apply_progress "
              "WHERE pipeline_id = $1",
              {cfg.pipeline_id()});
          wm && wm->rows() > 0) {
        st.sink_watermark = Lsn::parse(std::string(wm->get(0, 0))).value_or(Lsn{});
      }
      if (auto parts = dst->query(
              "SELECT count(*)::text FROM lightbytes.snapshot_progress WHERE pipeline_id = $1",
              {cfg.pipeline_id()});
          parts && parts->rows() > 0) {
        st.snapshot_partitions_done = std::stoull(std::string(parts->get(0, 0)));
      }
    }
  }

  // Lag is measured against the destination watermark, not the slot's
  // confirmed_flush: the destination is the authority on what is really applied.
  if (st.current_wal_end.value > st.sink_watermark.value && st.sink_watermark.value > 0) {
    st.lag_bytes = st.current_wal_end.value - st.sink_watermark.value;
  }
  return st;
}

namespace {

// MySQL's failure modes are not the Postgres ones with different words. A slot pins WAL
// until we acknowledge, so the Postgres risk is filling the SOURCE's disk and every
// finding above is about retention we caused. A binlog expires on the server's own
// schedule whatever we do, so the risk is the opposite: falling behind a clock we do not
// control, with no warning state between "fine" and "the position is gone".
std::vector<Finding> diagnose_mysql(const PipelineStatus& st) {
  std::vector<Finding> out;

  if (!st.slot_exists) {
    out.push_back({Severity::critical, "the recorded position is no longer in the binlog",
                   st.invalidation_reason.empty()
                       ? "The destination's watermark names transactions the source has "
                         "already purged."
                       : st.invalidation_reason,
                   "This is not recoverable by waiting: the transactions are gone. Run "
                   "`lightbytes snapshot` for a fresh load. To prevent recurrence, raise "
                   "binlog_expire_logs_seconds or keep the pipeline running."});
  }
  if (st.lag_bytes >= kLagCritBytes) {
    out.push_back({Severity::critical, "destination is far behind",
                   human_bytes(st.lag_bytes) + " of binlog has not reached the destination.",
                   "Check that `lightbytes run` is alive. Unlike a replication slot, nothing "
                   "holds the binlog open for us — if the lag exceeds retention the position "
                   "is purged and the tables need a fresh snapshot."});
  } else if (st.lag_bytes >= kLagWarnBytes) {
    out.push_back({Severity::warning, "destination is behind",
                   human_bytes(st.lag_bytes) + " of lag.",
                   "Expected during catch-up. Compare it against the source's binlog "
                   "retention: that, not the lag itself, is the deadline."});
  }
  if (!st.sink_reachable) {
    out.push_back({Severity::critical, "destination is unreachable",
                   "Could not connect to the configured sink.",
                   "Check the [sink.*] configuration and network reachability."});
  }
  if (st.published_tables == 0) {
    out.push_back({Severity::warning, "no source tables matched the selection",
                   "The binlog is server-wide and filtering is client-side, so an include "
                   "pattern matching nothing silently replicates nothing.",
                   "Check [tables] include against the source's actual schema names."});
  }
  if (out.empty()) {
    out.push_back({Severity::info, "pipeline is healthy",
                   "Position still within the binlog, destination reachable, lag within "
                   "thresholds.",
                   ""});
  }
  return out;
}

}  // namespace

std::vector<Finding> diagnose(const PipelineStatus& st) {
  if (st.source == SourceKind::mysql) return diagnose_mysql(st);

  std::vector<Finding> out;

  if (!st.slot_exists) {
    out.push_back({Severity::critical, "replication slot is missing",
                   "No slot means no CDC, and any WAL written since it vanished is gone.",
                   "Run `lightbytes snapshot` to create the slot and reload, or recreate the "
                   "slot if the destination is already current."});
  } else if (st.wal_status == "lost" || !st.invalidation_reason.empty()) {
    out.push_back({Severity::critical, "replication slot has been invalidated",
                   "wal_status=" + st.wal_status +
                       (st.invalidation_reason.empty() ? ""
                                                       : ", reason=" + st.invalidation_reason) +
                       ". The WAL this pipeline still needed has been removed.",
                   "The only recovery is a fresh load: drop the slot and run "
                   "`lightbytes snapshot`. To prevent recurrence, raise "
                   "max_slot_wal_keep_size or keep the pipeline running."});
  } else if (st.wal_status == "unreserved") {
    out.push_back({Severity::critical, "slot is about to be invalidated",
                   "wal_status=unreserved: the slot has fallen behind far enough that "
                   "Postgres will drop the WAL it needs at the next checkpoint.",
                   "Get the pipeline running now. If it cannot catch up, plan a resnapshot."});
  } else if (st.wal_status == "extended") {
    out.push_back({Severity::warning, "slot is beyond its reserved WAL",
                   "wal_status=extended: retention is now bounded by "
                   "max_slot_wal_keep_size.",
                   "Check why the pipeline is behind; `safe_wal_size` shows the remaining "
                   "headroom before invalidation."});
  }

  if (st.retained_wal_bytes >= kRetainedCritBytes) {
    out.push_back({Severity::critical, "slot is pinning a large amount of WAL",
                   human_bytes(st.retained_wal_bytes) +
                       " of WAL is retained on the SOURCE because of this slot.",
                   "This fills the source's disk if left alone. Start the pipeline, or drop "
                   "the slot if the pipeline is abandoned."});
  } else if (st.retained_wal_bytes >= kRetainedWarnBytes) {
    out.push_back({Severity::warning, "slot WAL retention is growing",
                   human_bytes(st.retained_wal_bytes) + " retained on the source.",
                   "Normal while catching up; investigate if it keeps climbing."});
  }

  if (st.lag_bytes >= kLagCritBytes) {
    out.push_back({Severity::critical, "destination is far behind",
                   human_bytes(st.lag_bytes) + " of WAL has not reached the destination.",
                   "Check that `lightbytes run` is alive and the sink is accepting writes."});
  } else if (st.lag_bytes >= kLagWarnBytes) {
    out.push_back({Severity::warning, "destination is behind",
                   human_bytes(st.lag_bytes) + " of lag.",
                   "Expected during catch-up; the drain controller widens batches "
                   "automatically. Investigate if it does not shrink."});
  }

  if (st.slot_exists && !st.slot_active) {
    out.push_back({Severity::warning, "no consumer attached to the slot",
                   "The slot exists but nothing is streaming from it, so WAL accumulates.",
                   "Start `lightbytes run`, or drop the slot if this pipeline is retired."});
  }

  if (!st.sink_reachable) {
    out.push_back({Severity::critical, "destination is unreachable",
                   "Could not connect to the configured Postgres sink.",
                   "Check [sink.postgres].dsn and network reachability."});
  }

  if (st.published_tables == 0) {
    out.push_back({Severity::warning, "publication covers no tables",
                   "Nothing will ever be replicated.",
                   "Add tables to the publication (ALTER PUBLICATION ... ADD TABLE)."});
  }

  if (out.empty()) {
    out.push_back({Severity::info, "pipeline is healthy",
                   "Slot reserved, destination reachable, lag within thresholds.", ""});
  }
  return out;
}

}  // namespace lb
