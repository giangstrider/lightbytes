#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "lb/mysql/conn.hpp"
#include "lb/mysql/gtid.hpp"
#include "lb/mysql_binlog/event.hpp"

namespace lb::mysql {

// Reads a binlog stream from a live server.
//
// Registers as a replica and asks for events from a GTID set onwards. GTID
// positioning rather than file-and-offset is deliberate: it survives a failover,
// and it makes "is the history we need still here?" a set operation against
// `gtid_purged` rather than a guess about file names.
class BinlogStream {
 public:
  // `server_id` must be unique among everything replicating from this server —
  // a collision makes the server disconnect one of them, intermittently.
  static std::expected<BinlogStream, Error> start(Conn conn, std::uint32_t server_id,
                                                  const GtidSet& from,
                                                  std::chrono::seconds heartbeat);

  // The next event. Blocks until one arrives, or until a heartbeat does — the
  // server sends those on an idle stream, which is how an idle position advances
  // without any writes on the source.
  // The next event, or an empty optional when the deadline passed with none. The
  // deadline is not optional politeness: the pipeline's flush timer, idle-watermark
  // advance and caught-up check all run between polls.
  std::expected<std::optional<mysql_binlog::Event>, Error> next(
      std::chrono::milliseconds timeout);
  // Blocks until an event arrives. Used by tools, not by the pipeline.
  std::expected<mysql_binlog::Event, Error> next();

  const mysql_binlog::StreamContext& context() const { return ctx_; }
  // The file the stream is currently reading, tracked from ROTATE events.
  const std::string& current_file() const { return current_file_; }
  // Offset of the next event, from the last event's header. Together with the file
  // this is the "distance" a lag figure is computed from.
  std::uint64_t position() const { return position_; }
  // The current file's sequence number — the numeric suffix MySQL always appends
  // (`binlog.000003` -> 3) and always increments. 0 before the first ROTATE.
  std::uint32_t file_sequence() const { return file_sequence_; }
  // The two packed into one orderable integer, which is what a Position needs: an
  // offset alone repeats on every rotation, so ordinal 100 in the new file would sort
  // below ordinal 5000 in the old one and a replay guard would drop live rows.
  //
  // 24 bits of sequence (MySQL refuses past 999999) over 40 bits of offset (max
  // max_binlog_size is 1 GiB, so 1 TiB of headroom).
  std::uint64_t ordinal() const;

 private:
  explicit BinlogStream(Conn conn) : conn_(std::move(conn)) {}

  // Decodes one already-read packet and updates the stream's position.
  std::expected<mysql_binlog::Event, Error> consume(std::span<const std::byte> packet);

  Conn conn_;
  mysql_binlog::StreamContext ctx_;
  std::string current_file_;
  std::uint32_t file_sequence_ = 0;
  std::uint64_t position_ = 4;  // events start after the file's magic number
};

// The numeric suffix of a binlog file name. MySQL names them `<basename>.<NNNNNN>`
// and increments on every rotation, so this — not the byte offset — is what orders
// two positions from different files. A name with no numeric suffix yields 0, which
// keeps ordering total (everything unnamed sorts first) rather than throwing.
std::uint32_t binlog_file_sequence(std::string_view file);

// The one place a file sequence and an offset become an orderable position.
//
// It was open-coded in four: the stream, the snapshot's handoff, the resync's, and —
// not at all — `status`, which stored a bare within-file OFFSET in the same field the
// Postgres path fills with an end-of-log position. Nothing compared the two yet, so it
// was latent; the moment anything did, it would have been the fourth instance of "a
// position is a number plus the space it lives in". A named function is what stops the
// fifth.
std::uint64_t binlog_ordinal(std::uint32_t file_sequence, std::uint64_t offset);
inline std::uint64_t binlog_ordinal(std::string_view file, std::uint64_t offset) {
  return binlog_ordinal(binlog_file_sequence(file), offset);
}

// The COM_BINLOG_DUMP_GTID body, exposed for testing: it is fiddly, and a wrong
// offset makes the server either refuse or silently send from the wrong place.
std::string encode_dump_gtid(std::uint32_t server_id, const GtidSet& from);

}  // namespace lb::mysql
