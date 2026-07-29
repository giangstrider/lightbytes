#pragma once

#include <chrono>
#include <expected>
#include <memory>
#include <optional>
#include <string>

#include "lb/heartbeat.hpp"
#include "lb/metrics.hpp"
#include "lb/pg/replication.hpp"
#include "lb/pivot.hpp"
#include "lb/source/source.hpp"

namespace lb::source {

struct PostgresSourceConfig {
  std::string dsn;
  std::string publication;
  std::string slot;
  // Identity for the heartbeat's message payload; the pipeline's name, which is
  // not necessarily the slot name.
  std::string pipeline_id;
  // Zero disables the heartbeat.
  std::chrono::seconds heartbeat_interval{0};
  bool verbose = false;
};

// Postgres logical-replication source.
//
// Owns the CopyBoth receiver, the pgoutput decoder, the pivot that turns messages
// into batches, and the heartbeat — everything between the wire and a sealed
// batch. That grouping is deliberate: the decoder hands out cells that point into
// the receive buffer and die on the next read, and the pivot's arena is where
// those bytes are copied, so the zero-copy contract begins and ends inside this
// class and never reaches the pipeline.
//
// It also means the no-partial-transaction rule (invariant 4) is enforced once
// per source, by the thing that knows where its own commit boundaries are.
class PostgresSource final : public ISource {
 public:
  static std::expected<PostgresSource, Error> open(PostgresSourceConfig cfg);

  std::expected<StartInfo, Error> start(const Position& resume_from,
                                        const std::atomic<bool>& stop) override;
  std::expected<SourceEvent, Error> poll(std::chrono::milliseconds timeout) override;
  SourceEvent flush() override;
  void acknowledge(const Position& durable) override;
  void on_idle(std::chrono::steady_clock::time_point now) override;
  Position end_position() const override;
  std::uint64_t buffered_rows() const override { return pivot_.buffered_rows(); }
  bool in_transaction() const override { return pivot_.in_transaction(); }
  void set_seal_policy(const SealPolicy& policy) override { pivot_.set_policy(policy); }
  std::expected<void, Error> finish() override;

 private:
  PostgresSource(PostgresSourceConfig cfg, pg::ReplicationStream stream, Heartbeat heartbeat);

  // A heartbeat has round-tripped once the server reports it is past the LSN it
  // wrote, which proves the whole source-to-client path is live regardless of
  // whether this version forwards the message itself or only the transaction
  // around it.
  void observe_heartbeat(std::chrono::steady_clock::time_point now);

  SourceEvent collect(Pivot::Output&& out, std::uint64_t frames);

  PostgresSourceConfig cfg_;
  pg::ReplicationStream stream_;
  Pivot pivot_;
  Heartbeat heartbeat_;

  // The LSN of the last emitted heartbeat, until the stream reports it is past it.
  struct PendingHeartbeat {
    Lsn lsn;
    std::chrono::steady_clock::time_point at;
  };
  std::optional<PendingHeartbeat> pending_heartbeat_;

  Gauge& hb_enabled_;
  Counter& hb_emitted_;
  Counter& hb_failures_;
  Counter& hb_roundtrips_;
  Gauge& hb_rtt_ms_;
};

}  // namespace lb::source
