#include "lb/source/postgres.hpp"

#include <algorithm>
#include <cstdio>
#include <thread>
#include <utility>

#include "lb/pgoutput/parser.hpp"

namespace lb::source {

PostgresSource::PostgresSource(PostgresSourceConfig cfg, pg::ReplicationStream stream,
                               Heartbeat heartbeat)
    : cfg_(std::move(cfg)),
      stream_(std::move(stream)),
      heartbeat_(std::move(heartbeat)),
      hb_enabled_(MetricsRegistry::global().gauge("lb_heartbeat_enabled")),
      hb_emitted_(MetricsRegistry::global().counter("lb_heartbeat_emitted_total")),
      hb_failures_(MetricsRegistry::global().counter("lb_heartbeat_failures_total")),
      hb_roundtrips_(MetricsRegistry::global().counter("lb_heartbeat_roundtrips_total")),
      hb_rtt_ms_(MetricsRegistry::global().gauge("lb_heartbeat_rtt_ms")) {
  hb_enabled_.set(heartbeat_.enabled() ? 1 : 0);
}

std::expected<PostgresSource, Error> PostgresSource::open(PostgresSourceConfig cfg) {
  auto stream = pg::ReplicationStream::connect(cfg.dsn);
  if (!stream) return std::unexpected(stream.error());
  // Writes a decodable record into the source so a quiet publication still
  // advances the slot. Degrading is always preferable to stopping, so nothing
  // here is fatal.
  auto heartbeat = Heartbeat::create(cfg.dsn, cfg.pipeline_id, cfg.heartbeat_interval);
  return PostgresSource(std::move(cfg), std::move(*stream), std::move(heartbeat));
}

std::expected<StartInfo, Error> PostgresSource::start(const Position& resume_from,
                                                     const std::atomic<bool>& stop) {
  StartInfo info;

  auto slot = stream_.ensure_slot(cfg_.slot);
  if (!slot) return std::unexpected(slot.error());
  if (cfg_.verbose) {
    char line[256];
    std::snprintf(line, sizeof(line), "slot '%s': %s, consistent point %s", slot->name.c_str(),
                  slot->created ? "created" : "exists", slot->consistent_point.to_string().c_str());
    info.notes.emplace_back(line);
  }

  // Where the WAL ends right now: the target for --until-caught-up, captured
  // before streaming starts so it cannot chase a moving tail forever.
  auto identity = stream_.identify_system();
  if (!identity) return std::unexpected(identity.error());
  info.end_position = Position::pg(identity->current_wal_end);

  pg::StreamOptions stream_opts;
  stream_opts.slot = cfg_.slot;
  stream_opts.publication = cfg_.publication;
  // Protocol v2 (PG14+): large in-progress transactions arrive as interleaved
  // per-xid chunks instead of being buffered whole on the publisher. That bounds
  // the publisher's logical_decoding_work_mem spill and moves the buffering here,
  // where we control it.
  if (stream_.server_version_num() >= 140000) {
    stream_opts.proto_version = 2;
    stream_opts.streaming = true;
  }
  // Resume from the destination watermark — never from what the slot believes,
  // which can rewind after a publisher crash (DESIGN §8).
  const Lsn resume_lsn = resume_from.as_lsn();
  stream_opts.start_lsn = resume_lsn;

  // A hard-killed predecessor can leave its walsender attached for a few seconds;
  // the slot is "active" until the backend is reaped. Retrying here is what makes
  // restart-after-crash hands-free.
  std::expected<void, Error> started;
  for (int attempt = 0; attempt < 30; ++attempt) {
    started = stream_.start_replication(stream_opts);
    if (started) break;
    if (started.error().message.find("is active for PID") == std::string::npos) break;
    if (stop.load(std::memory_order_relaxed)) return std::unexpected(started.error());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  if (!started) return std::unexpected(started.error());
  stream_.set_flushed_lsn(resume_lsn);

  if (cfg_.verbose) {
    if (heartbeat_.enabled()) {
      char line[128];
      std::snprintf(line, sizeof(line), "heartbeat every %llds",
                    static_cast<long long>(heartbeat_.interval().count()));
      info.notes.emplace_back(line);
    } else {
      info.notes.emplace_back("heartbeat disabled (heartbeat.interval = 0)");
    }
  }
  return info;
}

SourceEvent PostgresSource::collect(Pivot::Output&& out, std::uint64_t frames) {
  SourceEvent ev;
  ev.frames = frames;
  ev.sealed = std::move(out.sealed);
  for (const auto oid : out.truncated) {
    if (const auto* rel = pivot_.relations().find(oid)) ev.truncated.push_back(rel);
  }
  return ev;
}

std::expected<SourceEvent, Error> PostgresSource::poll(std::chrono::milliseconds timeout) {
  auto frame = stream_.next(timeout);
  if (!frame) return std::unexpected(frame.error());
  observe_heartbeat(std::chrono::steady_clock::now());
  if (!frame->has_value()) return SourceEvent{};

  // The parser needs our stream state: inside a stream every data message carries
  // an xid prefix that is absent outside one.
  const auto msg = pgoutput::parse((*frame)->data, pivot_.in_stream());
  if (!msg) return std::unexpected(msg.error());
  auto out = pivot_.consume(*msg);
  if (!out) return std::unexpected(out.error());
  return collect(std::move(*out), /*frames=*/1);
}

SourceEvent PostgresSource::flush() { return collect(pivot_.flush(), /*frames=*/0); }

void PostgresSource::acknowledge(const Position& durable) {
  stream_.set_flushed_lsn(durable.as_lsn());
}

void PostgresSource::observe_heartbeat(std::chrono::steady_clock::time_point now) {
  if (!pending_heartbeat_) return;
  if (stream_.received_lsn().value < pending_heartbeat_->lsn.value) return;
  hb_roundtrips_.add();
  hb_rtt_ms_.set(
      std::chrono::duration_cast<std::chrono::milliseconds>(now - pending_heartbeat_->at).count());
  pending_heartbeat_.reset();
}

void PostgresSource::on_idle(std::chrono::steady_clock::time_point now) {
  // Only on the idle path: if frames are arriving then the publication is already
  // generating the traffic a heartbeat exists to fake.
  if (auto emitted = heartbeat_.maybe_emit(now); emitted) {
    if (emitted->has_value()) {
      hb_emitted_.add();
      pending_heartbeat_ = PendingHeartbeat{**emitted, now};
    }
  } else {
    // Never fatal — the slot keeps advancing from real traffic, and `doctor`
    // reports the WAL retention this was meant to prevent.
    hb_failures_.add();
    hb_enabled_.set(heartbeat_.enabled() ? 1 : 0);
    if (cfg_.verbose) {
      std::printf("heartbeat: %s%s\n", emitted.error().message.c_str(),
                  heartbeat_.enabled() ? "" : " (heartbeat disabled)");
    }
  }
}

Position PostgresSource::end_position() const {
  // Both positions come from the server — a keepalive's end-of-WAL or a frame's —
  // never computed here, the same discipline as feedback LSNs. `received_lsn` is
  // raised by frames and keepalives alike, so this one expression serves the
  // arriving-frame path and the idle path identically.
  return Position::pg(
      Lsn{std::max(stream_.idle_end_of_wal().value, stream_.received_lsn().value)});
}

std::expected<void, Error> PostgresSource::finish() { return stream_.send_feedback(); }

}  // namespace lb::source
