#include "lb/heartbeat.hpp"

namespace lb {

namespace {

// A stalled emit blocks the poll loop, which is also what answers keepalives, so
// the statement is bounded well inside wal_sender_timeout.
constexpr const char* kStatementTimeout = "SET statement_timeout = '5s'";

// After this many consecutive failures the heartbeat stops trying. A missing
// EXECUTE privilege on pg_logical_emit_message looks exactly like this, and
// retrying it every interval forever would only fill the log.
constexpr int kMaxConsecutiveFailures = 3;

}  // namespace

Heartbeat Heartbeat::create(std::string dsn, std::string pipeline_id,
                            std::chrono::seconds interval) {
  return Heartbeat(std::move(dsn), std::move(pipeline_id), interval);
}

std::string Heartbeat::emit_sql() {
  return "SELECT pg_logical_emit_message(true, $1, $2)::text";
}

std::string Heartbeat::content(std::uint64_t seq) const {
  return pipeline_id_ + ":" + std::to_string(seq);
}

std::expected<void, Error> Heartbeat::ensure_conn() {
  if (conn_) return {};
  auto conn = pg::Conn::connect(dsn_, ErrorClass::source_connectivity);
  if (!conn) return std::unexpected(conn.error());

  // A standby cannot write WAL, so there is nothing to emit. Logical decoding
  // from a standby is legitimate (PG16+), so this is a supported configuration
  // to degrade in, not an error to report.
  auto in_recovery = conn->query_value("SELECT pg_is_in_recovery()::text");
  if (in_recovery && *in_recovery == "true") {
    disabled_reason_ = "source is in recovery (standby): a standby cannot write WAL";
    return std::unexpected(Error{ErrorClass::source_privilege, disabled_reason_});
  }
  (void)conn->query(kStatementTimeout);  // best effort; a default timeout still works
  conn_ = std::move(*conn);
  return {};
}

std::expected<std::optional<Lsn>, Error> Heartbeat::maybe_emit(
    std::chrono::steady_clock::time_point now) {
  if (!enabled()) return std::nullopt;
  if (now - last_emit_ < interval_) return std::nullopt;
  // Stamped before the attempt: a failing heartbeat must back off to the same
  // interval rather than retry on every poll.
  last_emit_ = now;

  const auto fail = [&](Error err) -> std::expected<std::optional<Lsn>, Error> {
    conn_.reset();  // force a reconnect next time; the socket may be the problem
    if (++consecutive_failures_ >= kMaxConsecutiveFailures && disabled_reason_.empty()) {
      disabled_reason_ = err.message;
    }
    return std::unexpected(std::move(err));
  };

  if (auto ok = ensure_conn(); !ok) return fail(ok.error());

  auto lsn_text = conn_->query_value(emit_sql(), {std::string(kPrefix), content(seq_ + 1)});
  if (!lsn_text) return fail(lsn_text.error());
  const auto lsn = Lsn::parse(*lsn_text);
  if (!lsn) {
    return fail(Error{ErrorClass::internal,
                      "pg_logical_emit_message returned an unparsable LSN '" + *lsn_text + "'"});
  }

  ++seq_;
  consecutive_failures_ = 0;
  return *lsn;
}

}  // namespace lb
