#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>

#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/pg/conn.hpp"

namespace lb {

// Keeps a quiet publication from pinning WAL (DESIGN §6.3).
//
// A slot only releases WAL up to what the client has confirmed, and the client
// can only confirm what it has been sent. When the published tables are idle but
// the rest of the cluster is busy, there is nothing to send — so restart_lsn
// sits still while WAL accumulates on the source. Slot-induced WAL bloat is the
// most common CDC-caused production outage, so the pipeline writes its own
// traffic rather than hoping for the customer's.
//
// The record is a transactional logical message. Transactional matters: it wraps
// the message in a real commit, and pgoutput only learned to forward the message
// itself in PG14 (`messages` option). Whether a given server forwards the
// message, or just the transaction around it, is not something this class needs
// to care about — pg_logical_emit_message returns the LSN it wrote, and the
// round trip is complete once the stream has been told it is past that LSN.
// That test holds on every supported version and is what the heartbeat rig pins
// down across PG 13-17.
//
// This is an availability aid, never a correctness mechanism: no failure here
// may stop replication. Emitting runs on the pipeline thread, which is safe for
// the same reason a sink apply is — see the threading note in pipeline.hpp.
class Heartbeat {
 public:
  // Prefix carried by every record we emit; `pg_logical_emit_message` requires
  // one, and it makes our records identifiable in a WAL dump.
  static constexpr std::string_view kPrefix = "lightbytes";

  // An interval of zero yields a disabled heartbeat rather than an error, so
  // callers need no branch. Connecting is deferred to the first emit: at pipeline
  // start the source is obviously reachable, and a heartbeat that cannot connect
  // must degrade rather than fail.
  static Heartbeat create(std::string dsn, std::string pipeline_id,
                          std::chrono::seconds interval);

  Heartbeat(Heartbeat&&) noexcept = default;
  Heartbeat& operator=(Heartbeat&&) noexcept = default;
  Heartbeat(const Heartbeat&) = delete;
  Heartbeat& operator=(const Heartbeat&) = delete;

  // Emits if the interval has elapsed, returning the LSN of the record written.
  // nullopt means nothing was due (or the heartbeat is off) — not a failure.
  std::expected<std::optional<Lsn>, Error> maybe_emit(
      std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());

  bool enabled() const { return interval_.count() > 0 && disabled_reason_.empty(); }
  std::chrono::seconds interval() const { return interval_; }

  // Non-empty once the heartbeat has given up: a standby source, a missing
  // EXECUTE privilege, or repeated failures. Reported, never thrown.
  const std::string& disabled_reason() const { return disabled_reason_; }

  // Test seam: the SQL is worth asserting on without a live server.
  static std::string emit_sql();
  std::string content(std::uint64_t seq) const;

 private:
  Heartbeat(std::string dsn, std::string pipeline_id, std::chrono::seconds interval)
      : dsn_(std::move(dsn)), pipeline_id_(std::move(pipeline_id)), interval_(interval) {}

  std::expected<void, Error> ensure_conn();

  std::string dsn_;
  std::string pipeline_id_;
  std::chrono::seconds interval_{0};
  std::optional<pg::Conn> conn_;
  std::chrono::steady_clock::time_point last_emit_{};  // epoch: first call is due
  std::uint64_t seq_ = 0;
  int consecutive_failures_ = 0;
  std::string disabled_reason_;
};

}  // namespace lb
