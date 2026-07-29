#include "lb/pipeline.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <thread>
#include <optional>
#include <vector>

#include "lb/drain.hpp"
#include "lb/http.hpp"
#include "lb/metrics.hpp"
#include "lb/sink/sink.hpp"
#include "lb/source/ops.hpp"

namespace lb {

namespace {

constexpr auto kPollTimeout = std::chrono::milliseconds(100);

// How often the idle path persists the watermark to the destination. Frequent
// enough that `status` lag stays honest while a publication is quiet, rare
// enough to be invisible next to the apply traffic it replaces.

struct Counters {
  Counter& frames;
  Counter& batches;
  Counter& rows_in;
  Counter& rows_applied;
  Gauge& watermark;
  Gauge& slot_lag;
  Counter& idle_watermark_advances;
  Counter& idle_watermark_failures;
};

Counters make_counters() {
  auto& reg = MetricsRegistry::global();
  return Counters{
      .frames = reg.counter("lb_frames_total"),
      .batches = reg.counter("lb_batches_applied_total"),
      .rows_in = reg.counter("lb_rows_received_total"),
      .rows_applied = reg.counter("lb_rows_applied_total"),
      .watermark = reg.gauge("lb_watermark_lsn"),
      .slot_lag = reg.gauge("lb_slot_lag_bytes"),
      .idle_watermark_advances = reg.counter("lb_idle_watermark_advances_total"),
      .idle_watermark_failures = reg.counter("lb_idle_watermark_advance_failures_total"),
  };
}

}  // namespace

std::expected<PipelineStats, Error> run_pipeline(const Config& cfg,
                                                 const PipelineOptions& opts,
                                                 const std::atomic<bool>& stop) {
  PipelineStats stats;
  // Called for its side effect, not its value: `MetricsRegistry` registration is idempotent, and
  // doing it here means /metrics exports all eight series — at zero — from the moment the admin
  // thread starts, rather than only once the loop is reached. A scraper that saw a metric appear
  // mid-run could not tell "no frames yet" from "this build has no such metric".
  (void)make_counters();

  const auto& ops = source::ops_for(cfg.source_kind);
  // The capture this run streams from. A Postgres slot name, or for a source with no
  // per-consumer capture state the pipeline's own identity — reaching for
  // `cfg.pg_source().slot` unconditionally would hand a MySQL run an empty string and make
  // every message that names the capture say nothing.
  const std::string slot_name = opts.resync ? opts.resync->slot
                                : cfg.source_kind == SourceKind::postgres
                                    ? cfg.pg_source().slot
                                    : cfg.pipeline_id();
  const std::string progress_id = opts.resync ? opts.resync->progress_id : cfg.pipeline_id();

  // --- sink first: its watermark decides where we resume from ---
  auto sink_or = sink::make_sink(cfg, progress_id);
  if (!sink_or) return std::unexpected(sink_or.error());
  auto& sink = *sink_or;
  if (opts.resync) {
    if (!sink->set_redirect(sink::RelationRedirect{.source_qualified = opts.resync->source_table,
                                                   .dst_ns = opts.resync->shadow_ns,
                                                   .dst_name = opts.resync->shadow_table})) {
      return std::unexpected(Error{ErrorClass::config,
                                   "this sink cannot redirect a relation, so it cannot resync"});
    }
  }
  if (auto r = sink->ensure_metadata(); !r) return std::unexpected(r.error());
  auto watermark = sink->read_watermark();
  if (!watermark) return std::unexpected(watermark.error());
  // The source's own position type, for everything below that speaks Postgres.
  stats.watermark = *watermark;

  if (opts.verbose) {
    // "none" rather than an empty string, and rather than the "0/0" this used to
    // print: a pipeline that has never applied anything does not have position
    // zero, it has no position, and the operator reading this should see that.
    std::printf("sink: %s, watermark %s\n", sink->describe().c_str(),
                watermark->unset() ? "none" : watermark->to_string().c_str());
  }

  // --- is the WAL we need still there? -------------------------------------
  //
  // Startup is the only place this can be caught, and it has to happen before
  // ensure_slot: a vanished slot would otherwise be helpfully recreated at the
  // current WAL position, and resuming from the old watermark then means
  // START_REPLICATION clamps us forward over everything in between, silently.
  //
  // Skipped for a resync catch-up, whose slot was created moments ago by the
  // resync itself and whose shadow watermark was seeded from it.
  if (!opts.resync) {
    auto verdict_or = ops.assess_resume(cfg, slot_name, *watermark);
    if (!verdict_or) return std::unexpected(verdict_or.error());
    const auto& verdict = *verdict_or;
    if (verdict.health == source::ResumeHealth::history_lost) {
      if (cfg.recovery.on_slot_invalidation != "resnapshot") {
        return std::unexpected(Error{
            ErrorClass::slot,
            verdict.reason +
                ". Rebuild with `lightbytes resync --table <name>` per table, or set "
                "[recovery] on_slot_invalidation = \"resnapshot\" to have `run` do it."});
      }
      std::printf("slot invalidated: %s\n  recovering: rebuilding every published table "
                  "from a fresh slot\n",
                  verdict.reason.c_str());
      auto recovered = ops.recover(cfg, opts.verbose, stop);
      if (!recovered) return std::unexpected(recovered.error());
      std::printf("recovered: %d table(s), %llu rows, resuming from %s\n",
                  recovered->tables_resynced,
                  static_cast<unsigned long long>(recovered->rows_copied),
                  recovered->new_start.to_string().c_str());
      if (!recovered->replaced_tables.empty()) {
        // Invariant 6: every previous copy is still there. Say so, with the count,
        // because after a whole-database rebuild that is real disk.
        std::printf("  %zu previous table copy(ies) kept in the lightbytes schema; "
                    "drop them once you are satisfied\n",
                    recovered->replaced_tables.size());
      }
      auto again = sink->read_watermark();
      if (!again) return std::unexpected(again.error());
      watermark = again;
      stats.watermark = *watermark;
      stats.recovered = true;
    }
  }

  // --- source ---
  auto source_or = ops.make_source(cfg, slot_name, opts.resync.has_value(), opts.verbose);
  if (!source_or) return std::unexpected(source_or.error());
  auto& source = *source_or;

  // The source is handed its OWN position, not a Postgres-shaped one: for MySQL the
  // GTID set lives in the position's detail and is what a resume actually uses.
  auto start_info = source->start(*watermark, stop);
  if (!start_info) return std::unexpected(start_info.error());
  const Position catch_up_target = start_info->end_position;
  if (opts.verbose) {
    for (const auto& note : start_info->notes) std::printf("%s\n", note.c_str());
  }

  // Admin surface: /metrics and /healthz on loopback. Optional — a bind
  // failure must never stop replication, only lose observability.
  std::optional<AdminServer> admin;
  if (opts.admin_port > 0) {
    AdminServer::Options admin_opts;
    admin_opts.port = opts.admin_port;
    auto server = AdminServer::start(admin_opts, [](const HttpServerRequest& req) {
      // Byte for byte what this served before the listener grew a control API:
      // these two are a shipped Prometheus contract.
      if (req.path == "/metrics") {
        return HttpServerResponse{200, "text/plain; version=0.0.4",
                                  MetricsRegistry::global().render(), {}};
      }
      if (req.path == "/healthz") return HttpServerResponse::text(200, "ok\n");
      return HttpServerResponse::text(404, "no such endpoint\n");
    });
    if (server) {
      admin = std::move(*server);
      if (opts.verbose) std::printf("admin listening on 127.0.0.1:%u\n", opts.admin_port);
    } else if (opts.verbose) {
      std::printf("admin listener disabled: %s\n", server.error().message.c_str());
    }
  }

  return run_pipeline_loop(*source, *sink, opts, stop, catch_up_target, std::move(stats));
}

std::expected<PipelineStats, Error> run_pipeline_loop(source::ISource& source, sink::ISink& sink,
                                                     const PipelineOptions& opts,
                                                     const std::atomic<bool>& stop,
                                                     Position catch_up_target,
                                                     PipelineStats stats) {
  auto counters = make_counters();
  // The loop drives the seam and nothing else: no connection setup, no recovery,
  // no admin listener. That is what lets it be exercised against fakes, where the
  // ordering rules it enforces — apply before acknowledge, never advance on a
  // source still holding rows — are actually observable.
  DrainController drain;
  if (opts.static_sizing) drain.pin_tail();
  source.set_seal_policy(drain.sizing().seal);
  auto& regime_gauge = MetricsRegistry::global().gauge("lb_drain_regime");
  auto& seal_rows_gauge = MetricsRegistry::global().gauge("lb_seal_max_rows");

  std::vector<BatchPtr> pending;
  std::size_t pending_rows = 0;
  auto pending_since = std::chrono::steady_clock::now();
  auto last_flush_check = std::chrono::steady_clock::now();
  // Epoch, so the first caught-up moment records a watermark instead of waiting
  // out an interval that has no work in it.
  std::chrono::steady_clock::time_point last_idle_watermark{};

  const auto apply_pending = [&]() -> std::expected<void, Error> {
    if (pending.empty()) return {};
    auto applied = sink.apply(pending);
    if (!applied) return std::unexpected(applied.error());
    stats.batches_applied += applied->batches;
    stats.rows_applied += applied->rows_applied;
    stats.rows_in += applied->rows_in;
    stats.watermark = applied->watermark;
    counters.batches.add(applied->batches);
    counters.rows_applied.add(applied->rows_applied);
    counters.rows_in.add(applied->rows_in);
    counters.watermark.set(static_cast<std::int64_t>(stats.watermark.ordinal()));
    // Only now may the slot advance: the data is durable in the destination.
    source.acknowledge(applied->watermark);
    pending.clear();
    pending_rows = 0;
    pending_since = std::chrono::steady_clock::now();
    return {};
  };

  // Group commit: hold sealed batches until the size or linger trigger fires,
  // so many source transactions land in one target transaction. Under drain
  // the window widens, which is where per-PK dedup pays off most.
  const auto maybe_apply = [&](bool force) -> std::expected<void, Error> {
    if (pending.empty()) return {};
    const auto& sizing = drain.sizing();
    const bool by_size = pending_rows >= sizing.group_commit_rows;
    const bool by_time =
        std::chrono::steady_clock::now() - pending_since >= sizing.group_commit_linger;
    if (force || by_size || by_time) return apply_pending();
    return {};
  };

  // Retunes sizing from observed lag; logs and meters regime transitions.
  const auto retune = [&](std::uint64_t lag_bytes) {
    if (drain.observe(lag_bytes)) {
      const auto& sizing = drain.sizing();
      source.set_seal_policy(sizing.seal);
      regime_gauge.set(drain.regime() == Regime::drain ? 1 : 0);
      seal_rows_gauge.set(static_cast<std::int64_t>(sizing.seal.max_rows));
      if (opts.verbose) {
        std::printf("regime -> %s (lag %llu MiB): seal %zu rows / group commit %zu rows\n",
                    std::string(to_string(drain.regime())).c_str(),
                    static_cast<unsigned long long>(lag_bytes >> 20), sizing.seal.max_rows,
                    sizing.group_commit_rows);
      }
    }
  };

  while (!stop.load(std::memory_order_relaxed)) {
    auto event = source.poll(kPollTimeout);
    if (!event) return std::unexpected(event.error());

    if (event->frames > 0) {
      counters.frames.add(event->frames);
      stats.frames += event->frames;

      for (const auto* rel : event->truncated) {
        if (auto r = apply_pending(); !r) return std::unexpected(r.error());
        if (auto r = sink.ensure_target_table(*rel); !r) return std::unexpected(r.error());
      }
      for (auto& b : event->sealed) {
        pending_rows += b->rows();
        pending.push_back(std::move(b));
      }
      // How far behind the source's end-of-log are we? That is the signal the
      // whole controller keys off.
      // Lag in bytes only where the source's position space defines it; a GTID set
      // has no byte distance, so those sources keep tail sizing rather than being fed
      // a fabricated number.
      const auto lag = source.end_position().distance_bytes(stats.watermark);
      if (lag) retune(*lag);
      if (auto r = maybe_apply(/*force=*/false); !r) return std::unexpected(r.error());
      continue;
    }

    // No frame this poll: honour the linger timer, then consider idle advance.
    const auto now = std::chrono::steady_clock::now();
    if (now - last_flush_check >= std::chrono::milliseconds(50)) {
      last_flush_check = now;
      auto flushed = source.flush();
      for (auto& b : flushed.sealed) {
        pending_rows += b->rows();
        pending.push_back(std::move(b));
      }
      // Nothing is arriving, so there is no throughput left to win by waiting:
      // apply whatever is held rather than sitting on it.
      if (auto r = maybe_apply(/*force=*/true); !r) return std::unexpected(r.error());
    }

    // Only on the idle path: if frames are arriving then the source is already
    // generating the traffic a heartbeat exists to fake.
    source.on_idle(now);

    // `pending` alone is not enough: the source can hold committed rows in an
    // open batch between flush checks, and treating that as caught up would
    // report a flush position covering rows that are still only in memory.
    const bool caught_up =
        pending.empty() && source.buffered_rows() == 0 && !source.in_transaction();
    if (caught_up) {
      // Quiet source: move forward to where its log ends, so a replication slot does
      // not pin WAL generated by unrelated activity. A source with nothing to pin (a
      // MySQL binlog is retained on the server's own schedule) still records progress,
      // which is what keeps `status` lag honest.
      const auto end_position = source.end_position();
      if (const auto lag = end_position.distance_bytes(stats.watermark)) {
        counters.slot_lag.set(static_cast<std::int64_t>(*lag));
        retune(*lag);
      }
      // Destination first, slot second, and the slot only ever to what the
      // destination has recorded. Invariant 1 is not just about data: a slot
      // that sits ahead of the progress row makes "someone else moved my slot"
      // indistinguishable from normal operation, and that is the one signal
      // slot-invalidation recovery has to be able to trust (recovery.hpp).
      //
      // Both positions come from the server — a keepalive's end-of-WAL or a
      // frame's — never computed here, the same discipline as feedback LSNs,
      // which are sent as-is and never +1. Safe because nothing is in flight,
      // so everything at or below is durable.
      const bool ahead = !end_position.unset() &&
                         (stats.watermark.unset() ||
                          end_position.ordinal() > stats.watermark.ordinal());
      if (ahead && now - last_idle_watermark >= sink.idle_watermark_interval()) {
        last_idle_watermark = now;
        if (auto r = sink.advance_watermark(end_position); r) {
          stats.watermark = end_position;
          counters.watermark.set(static_cast<std::int64_t>(end_position.ordinal()));
          counters.idle_watermark_advances.add();
          source.acknowledge(stats.watermark);
        } else {
          // Bookkeeping, not data: a sink blip must not kill an otherwise idle
          // pipeline. The next real batch reports the sink failure loudly. The
          // slot simply does not move, which is the correct answer when the
          // destination has not confirmed anything.
          counters.idle_watermark_failures.add();
          if (opts.verbose) {
            std::printf("watermark advance deferred: %s\n", r.error().message.c_str());
          }
        }
      }
      // Caught up = everything that existed when we started has been consumed.
      //
      // For a source whose end position is a set rather than a scalar, "consumed
      // everything that existed" is containment, not a comparison — so the ordinal
      // check only applies where the kinds agree and both are ordinals.
      if (opts.stop_when_caught_up) {
        const bool reached = catch_up_target.unset() ||
                             (end_position.kind() == catch_up_target.kind() &&
                              end_position.ordinal() >= catch_up_target.ordinal());
        if (reached) break;
      }
    }
    if (opts.stop_after_rows > 0 && stats.rows_applied >= opts.stop_after_rows) break;
  }

  auto final_flush = source.flush();
  for (auto& b : final_flush.sealed) {
    pending_rows += b->rows();
    pending.push_back(std::move(b));
  }
  if (auto r = apply_pending(); !r) return std::unexpected(r.error());
  (void)source.finish();

  return stats;
}

}  // namespace lb
