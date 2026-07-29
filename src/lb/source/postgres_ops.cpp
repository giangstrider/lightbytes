#include "lb/pg/conn.hpp"
#include "lb/source/ops.hpp"
#include "lb/mysql/preflight.hpp"
#include "lb/mysql/resync.hpp"
#include "lb/mysql/snapshot.hpp"
#include "lb/mysql/source.hpp"
#include "lb/source/postgres.hpp"

namespace lb::source {
namespace {

// Adapter, deliberately thin. Every verb below already exists as a free function
// that is exercised by a rig, so this file adds dispatch and nothing else — no
// reordering, no rewording, no new decisions. That is what makes it safe to
// introduce with the rigs as the only gate.
class PostgresSourceOps final : public SourceOps {
 public:
  std::vector<CheckResult> preflight(const Config& cfg, bool offline) const override {
    return run_preflights(cfg, offline);
  }

  std::expected<SetupResult, Error> setup(const Config& cfg, bool dry_run) const override {
    return setup_source(cfg, dry_run);
  }

  std::expected<SnapshotStats, Error> snapshot(const Config& cfg, const SnapshotOptions& opts,
                                              const std::atomic<bool>& stop) const override {
    return run_snapshot(cfg, opts, stop);
  }

  std::expected<PipelineStatus, Error> status(const Config& cfg) const override {
    return read_status(cfg);
  }

  std::expected<ResyncStats, Error> resync(const Config& cfg, const ResyncOptions& opts,
                                          const std::atomic<bool>& stop) const override {
    return run_resync(cfg, opts, stop);
  }

  std::expected<ResumeAssessment, Error> assess_resume(const Config& cfg,
                                                       const std::string& capture_name,
                                                       const Position& watermark) const override {
    auto probe = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
    if (!probe) return std::unexpected(probe.error());
    auto facts = read_slot_facts(*probe, capture_name);
    if (!facts) return std::unexpected(facts.error());
    const auto verdict = assess_slot(capture_name, *facts, watermark.as_lsn());
    ResumeAssessment out;
    out.reason = verdict.reason;
    switch (verdict.health) {
      case SlotHealth::ok: out.health = ResumeHealth::ok; break;
      case SlotHealth::fresh: out.health = ResumeHealth::fresh; break;
      case SlotHealth::invalidated: out.health = ResumeHealth::history_lost; break;
    }
    return out;
  }

  std::expected<RecoveryStats, Error> recover(const Config& cfg, bool verbose,
                                              const std::atomic<bool>& stop) const override {
    return recover_from_invalidation(cfg, verbose, stop);
  }

  std::expected<std::unique_ptr<ResyncShadow>, Error> build_shadow(
      const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
      const std::atomic<bool>& stop) const override {
    return build_postgres_shadow(cfg, opts, shadow_ns, stop);
  }

  std::expected<std::unique_ptr<ISource>, Error> make_source(const Config& cfg,
                                                            const std::string& capture_name,
                                                            bool for_resync,
                                                            bool verbose) const override {
    PostgresSourceConfig src_cfg;
    src_cfg.dsn = cfg.pg_source().dsn;
    src_cfg.publication = cfg.pg_source().publication;
    src_cfg.slot = capture_name;
    src_cfg.pipeline_id = cfg.pipeline_id();
    // An unusable interval is the only fatal case here (config.validate() catches
    // it first; this keeps the caller correct when invoked directly). A resync
    // skips the heartbeat: the live pipeline is already keeping the source
    // moving, and a second emitter would only add WAL.
    const auto interval = parse_duration(cfg.heartbeat.interval, "heartbeat.interval");
    if (!interval) return std::unexpected(interval.error());
    src_cfg.heartbeat_interval = for_resync ? std::chrono::seconds{0} : *interval;
    src_cfg.verbose = verbose;

    auto src = PostgresSource::open(std::move(src_cfg));
    if (!src) return std::unexpected(src.error());
    return std::make_unique<PostgresSource>(std::move(*src));
  }
};

// MySQL. `run`, `check`, `status` and `doctor` are implemented; `snapshot` and `resync`
// are not, and refuse by name rather than answering wrongly.
class MysqlSourceOps final : public SourceOps {
 public:
  std::vector<CheckResult> preflight(const Config& cfg, bool offline) const override {
    return mysql::run_preflights(cfg, offline);
  }
  std::expected<SetupResult, Error> setup(const Config& cfg, bool dry_run) const override {
    // There is genuinely nothing to create: the binlog is server-wide and table
    // selection is client-side. So this verb is validate-only, and says so — the
    // alternative would be printing "created" about work that did not happen.
    SetupResult r;
    r.dry_run = dry_run;
    const auto results = mysql::run_preflights(cfg, /*offline=*/false);
    for (const auto& c : results) {
      if (c.status == CheckStatus::fail) {
        return std::unexpected(Error{c.error_class,
                                     "setup-source is validate-only for MySQL (the binlog is "
                                     "server-wide; there is no publication to create), and "
                                     "validation failed: " + c.name + " — " + c.detail});
      }
    }
    // No SQL, because none is run. The reason line carries the whole message: an empty
    // action list plus a note is how this verb says "nothing to do" without implying it
    // did something.
    r.actions.push_back({"", "MySQL has nothing to create: the binlog is server-wide and "
                             "table selection is client-side via [tables]. Validated the "
                             "server settings instead — `lightbytes check` prints them all.",
                         /*applied=*/false});
    return r;
  }
  std::expected<SnapshotStats, Error> snapshot(const Config& cfg, const SnapshotOptions& opts,
                                              const std::atomic<bool>& stop) const override {
    mysql::SnapshotOptions mo;
    mo.workers = opts.workers;
    mo.rows_per_partition = opts.rows_per_partition;
    mo.resume = opts.resume;
    mo.verbose = opts.verbose;
    mo.no_lock = opts.no_lock;
    auto r = mysql::run_snapshot(cfg, mo, stop);
    if (!r) return std::unexpected(r.error());
    // The shared shape carries a Postgres LSN, so the MySQL consistent point is reported
    // through the neutral field and the LSN is left alone rather than filled with an
    // ordinal that would read as a WAL position.
    SnapshotStats out;
    out.partitions_total = r->partitions_total;
    out.partitions_done = r->partitions_done;
    out.partitions_skipped = r->partitions_skipped;
    out.rows_copied = r->rows_copied;
    out.consistent_point_text = r->consistent_position.to_string();
    return out;
  }
  std::expected<PipelineStatus, Error> status(const Config& cfg) const override {
    return mysql::read_status(cfg);
  }
  std::expected<ResyncStats, Error> resync(const Config& cfg, const ResyncOptions& opts,
                                          const std::atomic<bool>& stop) const override {
    // The rounds and the swap are source-agnostic; only `build_shadow` below is ours.
    return run_resync(cfg, opts, stop);
  }
  std::expected<std::unique_ptr<ResyncShadow>, Error> build_shadow(
      const Config& cfg, const ResyncOptions& opts, const std::string& shadow_ns,
      const std::atomic<bool>& stop) const override {
    return mysql::build_resync_shadow(cfg, opts, shadow_ns, stop);
  }
  std::expected<ResumeAssessment, Error> assess_resume(const Config& cfg, const std::string&,
                                                       const Position& watermark) const override {
    // Answered against the server's own gtid_purged, because the question is set
    // containment: after a failover the applied set names several servers with gaps and
    // no single number can express it.
    mysql::ConnConfig cc;
    const auto& my = cfg.mysql_source();
    cc.host = my.host;
    cc.port = my.port;
    cc.user = my.user;
    cc.password = my.password;
    cc.database = my.database;
    cc.tls = net::parse_tls_mode(my.tls).value_or(net::TlsMode::preferred);
    cc.tls_ca_file = my.tls_ca_file;
    auto conn = mysql::Conn::connect(cc);
    if (!conn) return std::unexpected(conn.error());
    auto facts = mysql::read_server_facts(*conn);
    if (!facts) return std::unexpected(facts.error());
    const auto verdict =
        mysql::assess_binlog(watermark.detail(), facts->gtid_executed, facts->gtid_purged);
    ResumeAssessment out;
    out.reason = verdict.reason;
    switch (verdict.health) {
      case mysql::BinlogHealth::ok: out.health = ResumeHealth::ok; break;
      case mysql::BinlogHealth::fresh: out.health = ResumeHealth::fresh; break;
      case mysql::BinlogHealth::history_lost:
      case mysql::BinlogHealth::foreign: out.health = ResumeHealth::history_lost; break;
    }
    return out;
  }
  std::expected<RecoveryStats, Error> recover(const Config&, bool,
                                              const std::atomic<bool>&) const override {
    return std::unexpected(Error{ErrorClass::config,
                                 "automatic recovery is not implemented for MySQL yet; set "
                                 "[recovery] on_slot_invalidation = \"fail\""});
  }
  std::expected<std::unique_ptr<ISource>, Error> make_source(const Config& cfg,
                                                            const std::string&,
                                                            bool for_resync,
                                                            bool verbose) const override {
    auto src = mysql::MySqlSource::open(cfg.mysql_source(), cfg.tables, verbose, for_resync);
    if (!src) return std::unexpected(src.error());
    return std::unique_ptr<ISource>(src->release());
  }
};

const PostgresSourceOps kPostgresOps;
const MysqlSourceOps kMysqlOps;

}  // namespace

const SourceOps& ops_for(SourceKind kind) {
  switch (kind) {
    case SourceKind::postgres: return kPostgresOps;
    case SourceKind::mysql: return kMysqlOps;
  }
  return kPostgresOps;
}

}  // namespace lb::source
