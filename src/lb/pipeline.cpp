#include "lb/pipeline.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <thread>
#include <optional>
#include <vector>

#include "lb/drain.hpp"
#include "lb/heartbeat.hpp"
#include "lb/http.hpp"
#include "lb/metrics.hpp"
#include "lb/pg/replication.hpp"
#include "lb/pgoutput/parser.hpp"
#include "lb/pivot.hpp"
#include "lb/recovery.hpp"
#include "lb/sink/postgres.hpp"

namespace lb {

namespace {

constexpr auto kPollTimeout = std::chrono::milliseconds(100);

// How often the idle path persists the watermark to the destination. Frequent
// enough that `status` lag stays honest while a publication is quiet, rare
// enough to be invisible next to the apply traffic it replaces.
constexpr auto kIdleWatermarkInterval = std::chrono::seconds(10);

struct Counters {
  Counter& frames;
  Counter& batches;
  Counter& rows_in;
  Counter& rows_applied;
  Gauge& watermark;
  Gauge& slot_lag;
  Gauge& heartbeat_enabled;
  Counter& heartbeat_emitted;
  Counter& heartbeat_failures;
  Counter& heartbeat_roundtrips;
  Gauge& heartbeat_rtt_ms;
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
      .heartbeat_enabled = reg.gauge("lb_heartbeat_enabled"),
      .heartbeat_emitted = reg.counter("lb_heartbeat_emitted_total"),
      .heartbeat_failures = reg.counter("lb_heartbeat_failures_total"),
      .heartbeat_roundtrips = reg.counter("lb_heartbeat_roundtrips_total"),
      .heartbeat_rtt_ms = reg.gauge("lb_heartbeat_rtt_ms"),
      .idle_watermark_advances = reg.counter("lb_idle_watermark_advances_total"),
      .idle_watermark_failures = reg.counter("lb_idle_watermark_advance_failures_total"),
  };
}

}  // namespace

std::expected<PipelineStats, Error> run_pipeline(const Config& cfg,
                                                 const PipelineOptions& opts,
                                                 const std::atomic<bool>& stop) {
  PipelineStats stats;
  auto counters = make_counters();

  if (!cfg.sink_postgres) {
    return std::unexpected(Error{ErrorClass::config,
                                 "v0.1 requires [sink.postgres]; the Snowflake sink is v0.3"});
  }

  const std::string slot_name = opts.resync ? opts.resync->slot : cfg.source.slot;
  const std::string progress_id = opts.resync ? opts.resync->progress_id : cfg.source.slot;

  // --- sink first: its watermark decides where we resume from ---
  auto sink = sink::PostgresSink::open(cfg.sink_postgres->dsn, progress_id);
  if (!sink) return std::unexpected(sink.error());
  if (opts.resync) {
    sink->set_redirect(sink::RelationRedirect{.source_qualified = opts.resync->source_table,
                                              .dst_ns = opts.resync->shadow_ns,
                                              .dst_name = opts.resync->shadow_table});
  }
  if (auto r = sink->ensure_metadata(); !r) return std::unexpected(r.error());
  auto watermark = sink->read_watermark();
  if (!watermark) return std::unexpected(watermark.error());
  stats.watermark = *watermark;

  if (opts.verbose) {
    std::printf("sink: PostgreSQL %d (%s), watermark %s\n", sink->server_version_num() / 10000,
                sink->uses_merge() ? "MERGE" : "DELETE/UPDATE/INSERT",
                watermark->to_string().c_str());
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
    auto probe = pg::Conn::connect(cfg.source.dsn, ErrorClass::source_connectivity);
    if (!probe) return std::unexpected(probe.error());
    auto facts = read_slot_facts(*probe, slot_name);
    if (!facts) return std::unexpected(facts.error());
    const auto verdict = assess_slot(slot_name, *facts, *watermark);
    if (verdict.health == SlotHealth::invalidated) {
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
      auto recovered = recover_from_invalidation(cfg, opts.verbose, stop);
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
  auto stream = pg::ReplicationStream::connect(cfg.source.dsn);
  if (!stream) return std::unexpected(stream.error());
  auto slot = stream->ensure_slot(slot_name);
  if (!slot) return std::unexpected(slot.error());
  if (opts.verbose) {
    std::printf("slot '%s': %s, consistent point %s\n", slot->name.c_str(),
                slot->created ? "created" : "exists", slot->consistent_point.to_string().c_str());
  }

  // Where the WAL ends right now: the target for --until-caught-up, captured
  // before streaming starts so it cannot chase a moving tail forever.
  auto identity = stream->identify_system();
  if (!identity) return std::unexpected(identity.error());
  const Lsn catch_up_target = identity->current_wal_end;

  pg::StreamOptions stream_opts;
  stream_opts.slot = slot_name;
  stream_opts.publication = cfg.source.publication;
  // Protocol v2 (PG14+): large in-progress transactions arrive as interleaved
  // per-xid chunks instead of being buffered whole on the publisher. That
  // bounds the publisher's logical_decoding_work_mem spill and moves the
  // buffering here, where we control it.
  if (stream->server_version_num() >= 140000) {
    stream_opts.proto_version = 2;
    stream_opts.streaming = true;
  }
  // Resume from the destination watermark — never from what the slot believes,
  // which can rewind after a publisher crash (DESIGN §8).
  stream_opts.start_lsn = *watermark;

  // A hard-killed predecessor can leave its walsender attached for a few
  // seconds; the slot is "active" until the backend is reaped. Retrying here is
  // what makes restart-after-crash hands-free.
  std::expected<void, Error> started;
  for (int attempt = 0; attempt < 30; ++attempt) {
    started = stream->start_replication(stream_opts);
    if (started) break;
    if (started.error().message.find("is active for PID") == std::string::npos) break;
    if (stop.load(std::memory_order_relaxed)) return std::unexpected(started.error());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  if (!started) return std::unexpected(started.error());
  stream->set_flushed_lsn(*watermark);

  // Admin surface: /metrics and /healthz on loopback. Optional — a bind
  // failure must never stop replication, only lose observability.
  std::optional<AdminServer> admin;
  if (opts.admin_port > 0) {
    auto server = AdminServer::start(opts.admin_port, [](std::string_view path) -> std::string {
      if (path == "/metrics") return MetricsRegistry::global().render();
      if (path == "/healthz") return "ok\n";
      return {};
    });
    if (server) {
      admin = std::move(*server);
      if (opts.verbose) std::printf("admin listening on 127.0.0.1:%u\n", opts.admin_port);
    } else if (opts.verbose) {
      std::printf("admin listener disabled: %s\n", server.error().message.c_str());
    }
  }

  // Heartbeat: writes a decodable record into the source so a quiet publication
  // still advances the slot. Degrading is always preferable to stopping, so an
  // unusable interval is the only fatal case here (config.validate() catches it
  // first; this keeps run_pipeline correct when called directly).
  const auto hb_interval = parse_duration(cfg.heartbeat.interval, "heartbeat.interval");
  if (!hb_interval) return std::unexpected(hb_interval.error());
  auto heartbeat = Heartbeat::create(cfg.source.dsn, cfg.source.slot,
                                     opts.resync ? std::chrono::seconds{0} : *hb_interval);
  counters.heartbeat_enabled.set(heartbeat.enabled() ? 1 : 0);
  if (opts.verbose) {
    if (heartbeat.enabled()) {
      std::printf("heartbeat every %llds\n",
                  static_cast<long long>(heartbeat.interval().count()));
    } else {
      std::puts("heartbeat disabled (heartbeat.interval = 0)");
    }
  }
  // The LSN of the last emitted record, until the stream reports it is past it.
  struct PendingHeartbeat {
    Lsn lsn;
    std::chrono::steady_clock::time_point at;
  };
  std::optional<PendingHeartbeat> pending_heartbeat;

  DrainController drain;
  if (opts.static_sizing) drain.pin_tail();
  Pivot pivot(drain.sizing().seal);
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
    auto applied = sink->apply(pending);
    if (!applied) return std::unexpected(applied.error());
    stats.batches_applied += applied->batches;
    stats.rows_applied += applied->rows_applied;
    stats.rows_in += applied->rows_in;
    stats.watermark = applied->watermark;
    counters.batches.add(applied->batches);
    counters.rows_applied.add(applied->rows_applied);
    counters.rows_in.add(applied->rows_in);
    counters.watermark.set(static_cast<std::int64_t>(applied->watermark.value));
    // Only now may the slot advance: the data is durable in the destination.
    stream->set_flushed_lsn(applied->watermark);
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
      pivot.set_policy(sizing.seal);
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

  // A heartbeat has round-tripped once the server has told us it is past the LSN
  // it wrote — which proves the whole source-to-client path is live regardless of
  // whether this server version forwards the message itself or only the
  // transaction around it.
  const auto observe_heartbeat = [&](std::chrono::steady_clock::time_point now) {
    if (!pending_heartbeat) return;
    if (stream->received_lsn().value < pending_heartbeat->lsn.value) return;
    counters.heartbeat_roundtrips.add();
    counters.heartbeat_rtt_ms.set(
        std::chrono::duration_cast<std::chrono::milliseconds>(now - pending_heartbeat->at)
            .count());
    pending_heartbeat.reset();
  };

  while (!stop.load(std::memory_order_relaxed)) {
    auto frame = stream->next(kPollTimeout);
    if (!frame) return std::unexpected(frame.error());
    observe_heartbeat(std::chrono::steady_clock::now());

    if (frame->has_value()) {
      counters.frames.add();
      ++stats.frames;
      // The parser needs our stream state: inside a stream every data message
      // carries an xid prefix that is absent outside one.
      const auto msg = pgoutput::parse((*frame)->data, pivot.in_stream());
      if (!msg) return std::unexpected(msg.error());

      auto out = pivot.consume(*msg);
      if (!out) return std::unexpected(out.error());

      for (const auto& oid : out->truncated) {
        if (const auto* rel = pivot.relations().find(oid)) {
          if (auto r = apply_pending(); !r) return std::unexpected(r.error());
          if (auto r = sink->ensure_target_table(*rel); !r) return std::unexpected(r.error());
          (void)rel;  // TRUNCATE apply lands with the schema-evolution work (v0.4)
        }
      }
      for (auto& b : out->sealed) {
        pending_rows += b->rows();
        pending.push_back(std::move(b));
      }
      // How far behind the server's end-of-WAL are we? That is the signal the
      // whole controller keys off.
      const auto end_of_wal =
          std::max(stream->idle_end_of_wal().value, (*frame)->wal_end.value);
      retune(end_of_wal > stats.watermark.value ? end_of_wal - stats.watermark.value : 0);
      if (auto r = maybe_apply(/*force=*/false); !r) return std::unexpected(r.error());
      continue;
    }

    // No frame this poll: honour the linger timer, then consider idle advance.
    const auto now = std::chrono::steady_clock::now();
    if (now - last_flush_check >= std::chrono::milliseconds(50)) {
      last_flush_check = now;
      auto flushed = pivot.flush();
      for (auto& b : flushed.sealed) {
        pending_rows += b->rows();
        pending.push_back(std::move(b));
      }
      // Nothing is arriving, so there is no throughput left to win by waiting:
      // apply whatever is held rather than sitting on it.
      if (auto r = maybe_apply(/*force=*/true); !r) return std::unexpected(r.error());
    }

    // Only on the idle path: if frames are arriving then the publication is
    // already generating the traffic a heartbeat exists to fake.
    if (auto emitted = heartbeat.maybe_emit(now); emitted) {
      if (emitted->has_value()) {
        counters.heartbeat_emitted.add();
        pending_heartbeat = PendingHeartbeat{**emitted, now};
      }
    } else {
      // Never fatal — the slot keeps advancing from real traffic, and `doctor`
      // reports the WAL retention this was meant to prevent.
      counters.heartbeat_failures.add();
      counters.heartbeat_enabled.set(heartbeat.enabled() ? 1 : 0);
      if (opts.verbose) {
        std::printf("heartbeat: %s%s\n", emitted.error().message.c_str(),
                    heartbeat.enabled() ? "" : " (heartbeat disabled)");
      }
    }

    // `pending` alone is not enough: the pivot can hold committed rows in an
    // open batch between flush checks, and treating that as caught up would
    // report a flush position covering rows that are still only in memory.
    const bool caught_up =
        pending.empty() && pivot.buffered_rows() == 0 && !pivot.in_transaction();
    if (caught_up) {
      // Quiet publication: move forward to the server's end-of-WAL so the slot
      // does not pin WAL generated by unrelated activity.
      const auto end_of_wal = std::max(stream->idle_end_of_wal().value,
                                       stream->received_lsn().value);
      const auto lag = end_of_wal > stats.watermark.value ? end_of_wal - stats.watermark.value : 0;
      counters.slot_lag.set(static_cast<std::int64_t>(lag));
      retune(lag);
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
      if (end_of_wal > stats.watermark.value &&
          now - last_idle_watermark >= kIdleWatermarkInterval) {
        last_idle_watermark = now;
        if (auto r = sink->advance_watermark(Lsn{end_of_wal}); r) {
          stats.watermark = Lsn{end_of_wal};
          counters.watermark.set(static_cast<std::int64_t>(end_of_wal));
          counters.idle_watermark_advances.add();
          stream->set_flushed_lsn(stats.watermark);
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
      if (opts.stop_when_caught_up && end_of_wal >= catch_up_target.value) break;
    }
    if (opts.stop_after_rows > 0 && stats.rows_applied >= opts.stop_after_rows) break;
  }

  auto final_flush = pivot.flush();
  for (auto& b : final_flush.sealed) {
    pending_rows += b->rows();
    pending.push_back(std::move(b));
  }
  if (auto r = apply_pending(); !r) return std::unexpected(r.error());
  (void)stream->send_feedback();

  return stats;
}

}  // namespace lb
