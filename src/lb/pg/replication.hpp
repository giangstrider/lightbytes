#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/lsn.hpp"

struct pg_conn;

namespace lb::pg {

struct SystemIdentity {
  std::string system_id;
  Lsn current_wal_end;  // where the WAL ends right now — a catch-up target
};

struct SlotInfo {
  std::string name;
  Lsn consistent_point;
  std::string snapshot_name;  // exported snapshot, valid while this conn is idle
  bool created = false;       // false = slot already existed
};

struct StreamOptions {
  std::string slot;
  std::string publication;
  int proto_version = 1;          // v0.1 speaks v1; streaming lands in v0.2
  bool binary = false;            // binary=true gated on the type suite (v0.2)
  bool messages = true;           // surface pg_logical_emit_message heartbeats
  bool streaming = false;         // proto v2+: stream large in-progress txns
  Lsn start_lsn;                  // 0 = resume from the slot's confirmed_flush
  std::chrono::seconds feedback_interval{10};
};

// One XLogData payload: a single complete pgoutput message. `data` points into
// the connection's receive buffer and is invalidated by the next next() call —
// consume or copy it before advancing (this is the zero-copy contract).
struct Frame {
  std::span<const std::byte> data;
  Lsn wal_start;
  Lsn wal_end;
  std::int64_t server_time_us = 0;
};

// The T0 receiver: owns the one long-lived replication connection and does I/O
// only. Reconnecting forces the walsender to re-read from restart_lsn (the
// documented latency cliff), so this connection is never dropped voluntarily.
class ReplicationStream {
 public:
  // Opens a replication connection (replication=database).
  static std::expected<ReplicationStream, Error> connect(const std::string& dsn);

  ReplicationStream(ReplicationStream&& other) noexcept;
  ReplicationStream& operator=(ReplicationStream&& other) noexcept;
  ReplicationStream(const ReplicationStream&) = delete;
  ReplicationStream& operator=(const ReplicationStream&) = delete;
  ~ReplicationStream();

  std::expected<SystemIdentity, Error> identify_system();

  // Creates the slot if absent; returns its consistent point either way.
  std::expected<SlotInfo, Error> ensure_slot(const std::string& slot, bool temporary = false);
  std::expected<void, Error> drop_slot(const std::string& slot);

  std::expected<void, Error> start_replication(const StreamOptions& opts);

  // Waits up to `timeout` for the next XLogData frame. Returns nullopt when the
  // wait expired or only protocol traffic (keepalives) arrived — keepalives are
  // answered internally, so a caller that keeps polling can never trip
  // wal_sender_timeout.
  std::expected<std::optional<Frame>, Error> next(std::chrono::milliseconds timeout);

  // Durable-in-destination position. The slot is only ever advanced to this —
  // never to what we have merely received (DESIGN §8 invariant).
  void set_flushed_lsn(Lsn lsn) { flushed_lsn_.store(lsn.value, std::memory_order_relaxed); }
  Lsn flushed_lsn() const { return Lsn{flushed_lsn_.load(std::memory_order_relaxed)}; }
  Lsn received_lsn() const { return received_lsn_; }

  // End-of-WAL as last reported by a server keepalive.
  Lsn idle_end_of_wal() const { return idle_end_of_wal_; }

  // Called by the pipeline when nothing is in flight: advances the reported
  // flush position to the server's end-of-WAL so a quiet publication does not
  // pin WAL that unrelated activity generated. Safe only when every received
  // change is durable in every sink.
  void note_idle_end_of_wal() {
    if (idle_end_of_wal_.value > flushed_lsn_.load(std::memory_order_relaxed)) {
      set_flushed_lsn(idle_end_of_wal_);
    }
  }

  // Sends a Standby Status Update now (also called internally on the timer).
  std::expected<void, Error> send_feedback(bool request_reply = false);

  int server_version_num() const;

 private:
  explicit ReplicationStream(pg_conn* conn) : conn_(conn) {}

  void free_pending();
  std::expected<void, Error> maybe_send_feedback();

  pg_conn* conn_ = nullptr;
  char* pending_ = nullptr;  // libpq-owned buffer for the current frame
  Lsn received_lsn_;
  Lsn idle_end_of_wal_;
  std::atomic<std::uint64_t> flushed_lsn_{0};
  std::chrono::seconds feedback_interval_{10};
  std::chrono::steady_clock::time_point last_feedback_{};
  bool streaming_ = false;
};

// µs since the Postgres epoch (2000-01-01 UTC) — the protocol's time unit.
std::int64_t pg_now_us();

}  // namespace lb::pg
