#include "lb/mysql/binlog_stream.hpp"

#include <utility>

namespace lb::mysql {
namespace {

enum Command : std::uint8_t {
  kComBinlogDumpGtid = 0x1E,
  kComRegisterSlave = 0x15,
};

// Dump flags. NON_BLOCK (0x01) is deliberately NOT among them: it makes the server send EOF and
// hang up once the binlog is exhausted, which would turn every caught-up moment into a reconnect.
// The pipeline decides for itself when it is caught up, and a blocking dump is what lets a
// HEARTBEAT event prove liveness on an idle server.
constexpr std::uint16_t kBinlogThroughGtid = 0x04;

}  // namespace

std::string encode_dump_gtid(std::uint32_t server_id, const GtidSet& from) {
  Writer w;
  w.u8(kComBinlogDumpGtid);
  // Blocking, and positioned by GTID rather than by file name.
  w.u16(kBinlogThroughGtid);
  w.u32(server_id);
  // The file name is empty when positioning by GTID: the server works out where to
  // start from the set below.
  w.u32(0);   // binlog file name length
  w.u64(4);   // position, ignored in GTID mode but must be past the magic number

  // The GTID set in its binary form: 8-byte source count, then per source a 16-byte
  // UUID, an 8-byte interval count, and each interval as two 8-byte numbers. The
  // interval end is EXCLUSIVE here, which happens to match how the set is stored
  // internally — the text form's `1-5` is {1,6} both places.
  Writer sets;
  sets.u64(from.sources().size());
  for (const auto& [uuid, intervals] : from.sources()) {
    // Hex pairs back to raw bytes, skipping the hyphens.
    std::string raw;
    for (std::size_t i = 0; i < uuid.size(); ++i) {
      if (uuid[i] == '-') continue;
      const auto hex_value = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return 0;
      };
      const int hi = hex_value(uuid[i]);
      ++i;
      const int lo = i < uuid.size() ? hex_value(uuid[i]) : 0;
      raw.push_back(static_cast<char>((hi << 4) | lo));
    }
    sets.bytes(raw);
    sets.u64(intervals.size());
    for (const auto& iv : intervals) {
      sets.u64(iv.start);
      sets.u64(iv.end);
    }
  }
  const auto encoded = sets.data();
  w.u32(static_cast<std::uint32_t>(encoded.size()));
  w.bytes(encoded);
  return w.take();
}

std::expected<BinlogStream, Error> BinlogStream::start(Conn conn, std::uint32_t server_id,
                                                       const GtidSet& from,
                                                       std::chrono::seconds heartbeat) {
  // Ask for checksummed events explicitly. Without this the server assumes an old
  // replica and sends none, and then the FORMAT_DESCRIPTION event's algorithm byte
  // says CRC32 while the events carry no trailer — which desynchronises the parse.
  if (auto r = conn.exec("SET @master_binlog_checksum = @@GLOBAL.binlog_checksum"); !r) {
    return std::unexpected(r.error());
  }
  // And find out which algorithm that is BEFORE streaming. The server sends an
  // artificial ROTATE ahead of the FORMAT_DESCRIPTION event, so waiting for the
  // format to announce itself leaves the first event's trailer unstripped — its file
  // name then carries four bytes of checksum on the end.
  auto algorithm = mysql_binlog::Checksum::none;
  {
    auto rs = conn.query("SELECT @@GLOBAL.binlog_checksum");
    if (!rs) return std::unexpected(rs.error());
    const auto value = rs->scalar().value_or("NONE");
    if (value == "CRC32") algorithm = mysql_binlog::Checksum::crc32;
  }
  if (heartbeat.count() > 0) {
    // Nanoseconds. A heartbeat on an idle stream is what lets an idle position
    // advance with no writes on the source, and it also proves the connection is
    // alive rather than merely open.
    const auto ns = static_cast<std::uint64_t>(heartbeat.count()) * 1000000000ULL;
    if (auto r = conn.exec("SET @master_heartbeat_period = " + std::to_string(ns)); !r) {
      return std::unexpected(r.error());
    }
  }

  BinlogStream stream(std::move(conn));
  stream.ctx_.checksum = algorithm;
  stream.conn_.reset_sequence(0);
  if (auto r = stream.conn_.send_packet(encode_dump_gtid(server_id, from)); !r) {
    return std::unexpected(r.error());
  }
  return stream;
}

std::expected<std::optional<mysql_binlog::Event>, Error> BinlogStream::next(
    std::chrono::milliseconds timeout) {
  auto packet = conn_.read_packet_until(timeout);
  if (!packet) return std::unexpected(packet.error());
  if (!packet->has_value()) return std::optional<mysql_binlog::Event>{};
  auto event = consume(**packet);
  if (!event) return std::unexpected(event.error());
  return std::optional<mysql_binlog::Event>(std::move(*event));
}

std::expected<mysql_binlog::Event, Error> BinlogStream::next() {
  while (true) {
    auto packet = conn_.read_packet();
    if (!packet) return std::unexpected(packet.error());
    if (packet->empty()) continue;
    return consume(*packet);
  }
}

std::expected<mysql_binlog::Event, Error> BinlogStream::consume(
    std::span<const std::byte> packet) {
  {

    if (is_err(packet)) {
      auto err = error_from_packet(packet, ErrorClass::source_connectivity);
      // 1236 with this text means another dump connection claimed our identity and the
      // server evicted us. MySQL's own wording describes the symptom from the server's
      // side; the cause is almost always two pipelines sharing one server_id, and that is
      // worth saying because the message otherwise sends people looking at the binlog.
      if (err.message.find("same server_uuid/server_id") != std::string::npos) {
        err.message +=
            " — another dump connection is using source.mysql.server_id, so the server "
            "dropped this one. Every pipeline reading from this server needs its own id, "
            "and a concurrent `resync` reserves the configured id with its high bit "
            "flipped.";
      }
      return std::unexpected(std::move(err));
    }
    if (is_eof(packet)) {
      return std::unexpected(Error{ErrorClass::source_connectivity,
                                   "the server ended the binlog stream"});
    }
    // Every event packet is prefixed with one 0x00 byte.
    const auto body = packet.subspan(1);

    auto event = mysql_binlog::parse_event(body, ctx_);
    if (!event) return std::unexpected(event.error());

    if (event->format_description) {
      // From here on, every event carries this checksum and these post-header
      // lengths.
      ctx_.checksum = event->format_description->checksum;
      ctx_.post_header_lengths = event->format_description->post_header_lengths;
    }
    if (event->rotate) {
      current_file_ = event->rotate->next_file;
      file_sequence_ = binlog_file_sequence(current_file_);
      position_ = event->rotate->position;
    } else if (event->header.next_position > 0) {
      position_ = event->header.next_position;
    }
    return event;
  }
}

std::uint64_t binlog_ordinal(std::uint32_t file_sequence, std::uint64_t offset) {
  // 24 bits of sequence (MySQL refuses to rotate past 999999) over 40 bits of offset
  // (the largest max_binlog_size is 1 GiB, so 1 TiB of headroom). An offset alone
  // repeats on every rotation: offset 100 in a new file would sort below offset 5000 in
  // the old one, and the sink's replay guard would silently discard live rows.
  return (static_cast<std::uint64_t>(file_sequence) << 40) | (offset & ((1ULL << 40) - 1));
}

std::uint64_t BinlogStream::ordinal() const {
  return binlog_ordinal(file_sequence_, position_);
}

std::uint32_t binlog_file_sequence(std::string_view file) {
  // Read the trailing run of digits. Taking everything after the last '.' would break
  // on a basename that itself contains one, which is legal.
  std::size_t end = file.size();
  std::size_t begin = end;
  while (begin > 0 && file[begin - 1] >= '0' && file[begin - 1] <= '9') --begin;
  if (begin == end) return 0;
  std::uint64_t n = 0;
  for (std::size_t i = begin; i < end; ++i) {
    n = n * 10 + static_cast<std::uint64_t>(file[i] - '0');
    // MySQL refuses to rotate past 999999, so anything larger is not a sequence we
    // wrote; clamp rather than wrap, so ordering stays monotonic.
    if (n > 0xFF'FFFFULL) return 0xFF'FFFFU;
  }
  return static_cast<std::uint32_t>(n);
}

}  // namespace lb::mysql
