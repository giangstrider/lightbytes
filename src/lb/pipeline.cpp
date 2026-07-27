#include "lb/pipeline.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

#include "lb/metrics.hpp"
#include "lb/pg/replication.hpp"
#include "lb/pgoutput/parser.hpp"
#include "lb/pivot.hpp"
#include "lb/sink/postgres.hpp"

namespace lb {

namespace {

constexpr auto kPollTimeout = std::chrono::milliseconds(100);

struct Counters {
  Counter& frames;
  Counter& batches;
  Counter& rows_in;
  Counter& rows_applied;
  Gauge& watermark;
  Gauge& slot_lag;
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

  // --- sink first: its watermark decides where we resume from ---
  auto sink = sink::PostgresSink::open(cfg.sink_postgres->dsn, cfg.source.slot);
  if (!sink) return std::unexpected(sink.error());
  if (auto r = sink->ensure_metadata(); !r) return std::unexpected(r.error());
  auto watermark = sink->read_watermark();
  if (!watermark) return std::unexpected(watermark.error());
  stats.watermark = *watermark;

  if (opts.verbose) {
    std::printf("sink: PostgreSQL %d (%s), watermark %s\n", sink->server_version_num() / 10000,
                sink->uses_merge() ? "MERGE" : "DELETE/UPDATE/INSERT",
                watermark->to_string().c_str());
  }

  // --- source ---
  auto stream = pg::ReplicationStream::connect(cfg.source.dsn);
  if (!stream) return std::unexpected(stream.error());
  auto slot = stream->ensure_slot(cfg.source.slot);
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
  stream_opts.slot = cfg.source.slot;
  stream_opts.publication = cfg.source.publication;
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

  Pivot pivot;
  std::vector<BatchPtr> pending;
  auto last_flush_check = std::chrono::steady_clock::now();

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
    return {};
  };

  while (!stop.load(std::memory_order_relaxed)) {
    auto frame = stream->next(kPollTimeout);
    if (!frame) return std::unexpected(frame.error());

    if (frame->has_value()) {
      counters.frames.add();
      ++stats.frames;
      const auto msg = pgoutput::parse((*frame)->data);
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
      for (auto& b : out->sealed) pending.push_back(std::move(b));
      if (!pending.empty()) {
        if (auto r = apply_pending(); !r) return std::unexpected(r.error());
      }
      continue;
    }

    // No frame this poll: honour the linger timer, then consider idle advance.
    const auto now = std::chrono::steady_clock::now();
    if (now - last_flush_check >= std::chrono::milliseconds(50)) {
      last_flush_check = now;
      auto flushed = pivot.flush();
      for (auto& b : flushed.sealed) pending.push_back(std::move(b));
      if (auto r = apply_pending(); !r) return std::unexpected(r.error());
    }

    const bool caught_up = pending.empty() && !pivot.in_transaction();
    if (caught_up) {
      // Quiet publication: advance to the server's end-of-WAL so the slot does
      // not pin WAL generated by unrelated activity.
      stream->note_idle_end_of_wal();
      const auto end_of_wal = std::max(stream->idle_end_of_wal().value,
                                       stream->received_lsn().value);
      const auto lag = end_of_wal > stats.watermark.value ? end_of_wal - stats.watermark.value : 0;
      counters.slot_lag.set(static_cast<std::int64_t>(lag));
      // Caught up = everything that existed when we started has been consumed.
      if (opts.stop_when_caught_up && end_of_wal >= catch_up_target.value) break;
    }
    if (opts.stop_after_rows > 0 && stats.rows_applied >= opts.stop_after_rows) break;
  }

  auto flushed = pivot.flush();
  for (auto& b : flushed.sealed) pending.push_back(std::move(b));
  if (auto r = apply_pending(); !r) return std::unexpected(r.error());
  (void)stream->send_feedback();

  return stats;
}

}  // namespace lb
