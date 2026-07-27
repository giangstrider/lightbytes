#include "lb/pg/replication.hpp"

#include <libpq-fe.h>
#include <poll.h>

#include <cstring>

#include "lb/pgoutput/frame.hpp"

namespace lb::pg {

namespace {

constexpr std::int64_t kPgEpochOffsetSec = 946684800;  // 2000-01-01 - 1970-01-01
constexpr char kXLogData = 'w';
constexpr char kKeepalive = 'k';
constexpr char kStandbyStatusUpdate = 'r';

std::string trimmed(const char* msg) {
  std::string out = msg ? msg : "unknown libpq error";
  while (!out.empty() && (out.back() == '\n' || out.back() == '\r')) out.pop_back();
  return out;
}

std::unexpected<Error> conn_error(PGconn* c, ErrorClass cls = ErrorClass::source_connectivity) {
  return std::unexpected(Error{cls, trimmed(c ? PQerrorMessage(c) : nullptr)});
}

void put_be64(char* dst, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) dst[i] = static_cast<char>((v >> (56 - 8 * i)) & 0xFF);
}

// Doubles single quotes for a literal inside a walsender command.
std::string quote_literal(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 2);
  for (const char c : s) {
    out.push_back(c);
    if (c == '\'') out.push_back('\'');
  }
  return out;
}

// Appends replication=database to a DSN (URI or keyword form).
std::string replication_dsn(const std::string& dsn) {
  if (dsn.find("replication=") != std::string::npos) return dsn;
  if (dsn.rfind("postgres://", 0) == 0 || dsn.rfind("postgresql://", 0) == 0) {
    return dsn + (dsn.find('?') == std::string::npos ? "?" : "&") + "replication=database";
  }
  return dsn + " replication=database";
}

}  // namespace

std::int64_t pg_now_us() {
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  const auto us = std::chrono::duration_cast<std::chrono::microseconds>(now).count();
  return us - kPgEpochOffsetSec * 1000000LL;
}

std::expected<ReplicationStream, Error> ReplicationStream::connect(const std::string& dsn) {
  const std::string rdsn = replication_dsn(dsn);
  PGconn* conn = PQconnectdb(rdsn.c_str());
  if (conn == nullptr || PQstatus(conn) != CONNECTION_OK) {
    Error err{ErrorClass::source_connectivity, trimmed(conn ? PQerrorMessage(conn) : nullptr)};
    if (conn) PQfinish(conn);
    return std::unexpected(std::move(err));
  }
  return ReplicationStream(conn);
}

ReplicationStream::ReplicationStream(ReplicationStream&& o) noexcept
    : conn_(o.conn_),
      pending_(o.pending_),
      received_lsn_(o.received_lsn_),
      idle_end_of_wal_(o.idle_end_of_wal_),
      flushed_lsn_(o.flushed_lsn_.load(std::memory_order_relaxed)),
      feedback_interval_(o.feedback_interval_),
      last_feedback_(o.last_feedback_),
      streaming_(o.streaming_) {
  o.conn_ = nullptr;
  o.pending_ = nullptr;
}

ReplicationStream& ReplicationStream::operator=(ReplicationStream&& o) noexcept {
  if (this != &o) {
    free_pending();
    if (conn_) PQfinish(conn_);
    conn_ = o.conn_;
    pending_ = o.pending_;
    received_lsn_ = o.received_lsn_;
    idle_end_of_wal_ = o.idle_end_of_wal_;
    flushed_lsn_.store(o.flushed_lsn_.load(std::memory_order_relaxed),
                       std::memory_order_relaxed);
    feedback_interval_ = o.feedback_interval_;
    last_feedback_ = o.last_feedback_;
    streaming_ = o.streaming_;
    o.conn_ = nullptr;
    o.pending_ = nullptr;
  }
  return *this;
}

ReplicationStream::~ReplicationStream() {
  free_pending();
  if (conn_) PQfinish(conn_);
}

void ReplicationStream::free_pending() {
  if (pending_ != nullptr) {
    PQfreemem(pending_);
    pending_ = nullptr;
  }
}

int ReplicationStream::server_version_num() const {
  return conn_ ? PQserverVersion(conn_) : 0;
}

std::expected<SystemIdentity, Error> ReplicationStream::identify_system() {
  PGresult* res = PQexec(conn_, "IDENTIFY_SYSTEM");
  if (PQresultStatus(res) != PGRES_TUPLES_OK || PQntuples(res) < 1) {
    Error err{ErrorClass::source_privilege, trimmed(PQresultErrorMessage(res))};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  SystemIdentity id;
  id.system_id = PQgetvalue(res, 0, 0);
  if (PQnfields(res) > 2 && !PQgetisnull(res, 0, 2)) {
    if (const auto lsn = Lsn::parse(PQgetvalue(res, 0, 2))) id.current_wal_end = *lsn;
  }
  PQclear(res);
  return id;
}

std::expected<SlotInfo, Error> ReplicationStream::ensure_slot(const std::string& slot,
                                                              bool temporary) {
  // Does it already exist? (A plain SQL query is legal on a walsender
  // connection opened with replication=database.)
  {
    const std::string sql =
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '" +
        quote_literal(slot) + "'";
    PGresult* res = PQexec(conn_, sql.c_str());
    const bool found = PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0;
    SlotInfo info;
    if (found) {
      info.name = slot;
      info.created = false;
      if (!PQgetisnull(res, 0, 0)) {
        if (const auto lsn = Lsn::parse(PQgetvalue(res, 0, 0))) info.consistent_point = *lsn;
      }
    }
    PQclear(res);
    if (found) return info;
  }

  std::string sql = "CREATE_REPLICATION_SLOT \"" + slot + "\" ";
  if (temporary) sql += "TEMPORARY ";
  sql += "LOGICAL pgoutput";
  // PG15+ spells slot options with parentheses; older servers use bare words.
  if (server_version_num() >= 150000) {
    sql += " (SNAPSHOT 'export')";
  } else {
    sql += " EXPORT_SNAPSHOT";
  }

  PGresult* res = PQexec(conn_, sql.c_str());
  if (PQresultStatus(res) != PGRES_TUPLES_OK || PQntuples(res) < 1) {
    Error err{ErrorClass::slot, "CREATE_REPLICATION_SLOT failed: " +
                                    trimmed(PQresultErrorMessage(res))};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  SlotInfo info;
  info.name = slot;
  info.created = true;
  if (PQnfields(res) > 1 && !PQgetisnull(res, 0, 1)) {
    if (const auto lsn = Lsn::parse(PQgetvalue(res, 0, 1))) info.consistent_point = *lsn;
  }
  if (PQnfields(res) > 2 && !PQgetisnull(res, 0, 2)) {
    info.snapshot_name = PQgetvalue(res, 0, 2);
  }
  PQclear(res);
  return info;
}

std::expected<void, Error> ReplicationStream::drop_slot(const std::string& slot) {
  const std::string sql = "DROP_REPLICATION_SLOT \"" + slot + "\"";
  PGresult* res = PQexec(conn_, sql.c_str());
  const auto status = PQresultStatus(res);
  if (status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK) {
    Error err{ErrorClass::slot, trimmed(PQresultErrorMessage(res))};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  PQclear(res);
  return {};
}

std::expected<void, Error> ReplicationStream::start_replication(const StreamOptions& opts) {
  feedback_interval_ = opts.feedback_interval;

  // Option availability is version-gated: binary and messages arrived in PG14,
  // streaming in PG14 (proto v2), two_phase in PG15 (v3). Sending an option the
  // server does not know aborts the stream in the plugin startup callback.
  const int version = server_version_num();
  std::string sql = "START_REPLICATION SLOT \"" + opts.slot + "\" LOGICAL " +
                    opts.start_lsn.to_string() + " (";
  sql += "proto_version '" + std::to_string(opts.proto_version) + "'";
  sql += ", publication_names '" + quote_literal("\"" + opts.publication + "\"") + "'";
  if (opts.binary && version >= 140000) sql += ", binary 'true'";
  if (opts.messages && version >= 140000) sql += ", messages 'true'";
  if (opts.streaming && version >= 140000) sql += ", streaming 'on'";
  sql += ")";

  PGresult* res = PQexec(conn_, sql.c_str());
  if (PQresultStatus(res) != PGRES_COPY_BOTH) {
    Error err{ErrorClass::slot,
              "START_REPLICATION failed: " + trimmed(PQresultErrorMessage(res))};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  PQclear(res);
  streaming_ = true;
  last_feedback_ = std::chrono::steady_clock::now();
  return {};
}

std::expected<void, Error> ReplicationStream::send_feedback(bool request_reply) {
  if (!streaming_) return {};
  const std::uint64_t flushed = flushed_lsn_.load(std::memory_order_relaxed);
  // LSNs are reported as received from the server, NOT incremented: walEnd is
  // already an end-of-record position. Reporting flushed+1 would push
  // confirmed_flush past a real record boundary, and since START_REPLICATION
  // silently clamps up to confirmed_flush, that can skip data on restart.
  const std::uint64_t written = received_lsn_.value > flushed ? received_lsn_.value : flushed;

  char buf[1 + 8 * 4 + 1];
  buf[0] = kStandbyStatusUpdate;
  put_be64(buf + 1, written);
  put_be64(buf + 9, flushed);
  put_be64(buf + 17, flushed);
  put_be64(buf + 25, static_cast<std::uint64_t>(pg_now_us()));
  buf[33] = request_reply ? 1 : 0;

  if (PQputCopyData(conn_, buf, sizeof(buf)) <= 0 || PQflush(conn_) < 0) {
    return conn_error(conn_);
  }
  last_feedback_ = std::chrono::steady_clock::now();
  return {};
}

std::expected<void, Error> ReplicationStream::maybe_send_feedback() {
  if (std::chrono::steady_clock::now() - last_feedback_ < feedback_interval_) return {};
  return send_feedback();
}

std::expected<std::optional<Frame>, Error> ReplicationStream::next(
    std::chrono::milliseconds timeout) {
  free_pending();
  if (!streaming_) {
    return std::unexpected(Error{ErrorClass::internal, "next() before start_replication()"});
  }

  if (auto fb = maybe_send_feedback(); !fb) return std::unexpected(fb.error());

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  for (;;) {
    char* buf = nullptr;
    const int len = PQgetCopyData(conn_, &buf, /*async=*/1);

    if (len > 0) {
      pending_ = buf;
      const auto* bytes = reinterpret_cast<const std::byte*>(buf);
      const auto tag = static_cast<char>(buf[0]);

      if (tag == kXLogData) {
        // 'w' + startLSN(8) + endLSN(8) + timestamp(8) + one pgoutput message
        if (len < 25) {
          return std::unexpected(Error{ErrorClass::decode, "short XLogData frame"});
        }
        Frame frame;
        frame.wal_start = Lsn{pgoutput::load_be64(bytes + 1)};
        frame.wal_end = Lsn{pgoutput::load_be64(bytes + 9)};
        frame.server_time_us =
            static_cast<std::int64_t>(pgoutput::load_be64(bytes + 17));
        frame.data = std::span<const std::byte>(bytes + 25, static_cast<std::size_t>(len) - 25);
        if (frame.wal_end.value > received_lsn_.value) received_lsn_ = frame.wal_end;
        return frame;
      }

      if (tag == kKeepalive) {
        // 'k' + endLSN(8) + timestamp(8) + replyRequested(1)
        if (len < 18) {
          return std::unexpected(Error{ErrorClass::decode, "short keepalive frame"});
        }
        const Lsn end{pgoutput::load_be64(bytes + 1)};
        if (end.value > received_lsn_.value) received_lsn_ = end;
        const bool reply_requested = buf[17] != 0;
        // Idle advance is deliberately NOT done here: only the caller knows
        // whether everything received is durable downstream. It calls
        // note_idle_end_of_wal() when it has nothing in flight, which is what
        // keeps a quiet publication from pinning WAL that unrelated activity
        // generated (the classic RDS disk-full).
        idle_end_of_wal_ = end;
        if (reply_requested) {
          if (auto fb = send_feedback(); !fb) return std::unexpected(fb.error());
        }
        free_pending();
        continue;  // keepalives are protocol traffic, not data
      }

      free_pending();
      continue;  // unknown CopyData tag: ignore, stay in the stream
    }

    if (len == 0) {
      // Nothing buffered: wait on the socket until data, feedback time, or the
      // caller's deadline — whichever comes first.
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) return std::nullopt;
      const auto until_feedback = feedback_interval_ - (now - last_feedback_);
      auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
      const auto fb_ms = std::chrono::duration_cast<std::chrono::milliseconds>(until_feedback);
      if (fb_ms.count() > 0 && fb_ms < wait) wait = fb_ms;

      struct pollfd pfd{.fd = PQsocket(conn_), .events = POLLIN, .revents = 0};
      const int rc = ::poll(&pfd, 1, static_cast<int>(wait.count() < 0 ? 0 : wait.count()));
      if (rc < 0) {
        if (errno == EINTR) continue;
        return std::unexpected(Error{ErrorClass::source_connectivity,
                                     std::string("poll failed: ") + std::strerror(errno)});
      }
      if (rc > 0 && PQconsumeInput(conn_) == 0) return conn_error(conn_);
      if (auto fb = maybe_send_feedback(); !fb) return std::unexpected(fb.error());
      if (rc == 0 && std::chrono::steady_clock::now() >= deadline) return std::nullopt;
      continue;
    }

    if (len == -1) {
      streaming_ = false;
      return std::unexpected(
          Error{ErrorClass::source_connectivity, "replication stream ended by server"});
    }
    return conn_error(conn_);  // len == -2
  }
}

}  // namespace lb::pg
