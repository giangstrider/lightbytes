#include "lb/pgoutput/frame.hpp"

namespace lb::pgoutput {

bool is_known(std::uint8_t tag) {
  switch (static_cast<MsgType>(tag)) {
    case MsgType::begin:
    case MsgType::message:
    case MsgType::commit:
    case MsgType::origin:
    case MsgType::relation:
    case MsgType::type:
    case MsgType::insert:
    case MsgType::update:
    case MsgType::del:
    case MsgType::truncate:
    case MsgType::stream_start:
    case MsgType::stream_stop:
    case MsgType::stream_commit:
    case MsgType::stream_abort:
    case MsgType::begin_prepare:
    case MsgType::prepare:
    case MsgType::commit_prepared:
    case MsgType::rollback_prepared:
    case MsgType::stream_prepare:
      return true;
  }
  return false;
}

std::size_t min_length(MsgType t) {
  // tag(1) + fixed fields + minimal variable parts (NUL-terminated strings
  // count as 1 byte minimum). Non-streamed (v1) layout; streamed variants add
  // a leading xid the parser will handle contextually in v0.1.
  switch (t) {
    case MsgType::begin: return 1 + 8 + 8 + 4;                 // finalLSN, ts, xid
    case MsgType::message: return 1 + 1 + 8 + 1 + 4;           // flags, lsn, prefix, len
    case MsgType::commit: return 1 + 1 + 8 + 8 + 8;            // flags, commit/end lsn, ts
    case MsgType::origin: return 1 + 8 + 1;                    // originLSN, name
    case MsgType::relation: return 1 + 4 + 1 + 1 + 1 + 2;      // oid, ns, name, ident, ncols
    case MsgType::type: return 1 + 4 + 1 + 1;                  // oid, ns, name
    case MsgType::insert: return 1 + 4 + 1 + 2;                // oid, 'N', ncols
    case MsgType::update: return 1 + 4 + 1 + 2;                // oid, tuple tag, ncols
    case MsgType::del: return 1 + 4 + 1 + 2;                   // oid, tuple tag, ncols
    case MsgType::truncate: return 1 + 4 + 1 + 4;              // nrels, options, >=1 oid
    case MsgType::stream_start: return 1 + 4 + 1;              // xid, firstSegment
    case MsgType::stream_stop: return 1;
    case MsgType::stream_commit: return 1 + 4 + 1 + 8 + 8 + 8; // xid, flags, lsns, ts
    case MsgType::stream_abort: return 1 + 4 + 4;              // xid, subXid
    case MsgType::begin_prepare: return 1 + 8 + 8 + 8 + 4 + 1; // lsns, ts, xid, gid
    case MsgType::prepare: return 1 + 1 + 8 + 8 + 8 + 4 + 1;
    case MsgType::commit_prepared: return 1 + 1 + 8 + 8 + 8 + 4 + 1;
    case MsgType::rollback_prepared: return 1 + 1 + 8 + 8 + 8 + 8 + 4 + 1;
    case MsgType::stream_prepare: return 1 + 1 + 8 + 8 + 8 + 4 + 1;
  }
  return 1;
}

std::expected<FrameInfo, Error> classify(std::span<const std::byte> frame) {
  if (frame.empty()) {
    return std::unexpected(Error{ErrorClass::decode, "empty pgoutput frame"});
  }
  const auto tag = static_cast<std::uint8_t>(frame[0]);
  if (!is_known(tag)) {
    return std::unexpected(
        Error{ErrorClass::decode,
              "unknown pgoutput message tag 0x" + std::to_string(tag)});
  }
  const auto type = static_cast<MsgType>(tag);
  if (frame.size() < min_length(type)) {
    return std::unexpected(
        Error{ErrorClass::decode, "pgoutput frame shorter than minimum for its type"});
  }
  return FrameInfo{.type = type, .length = frame.size()};
}

std::uint16_t load_be16(const std::byte* p) {
  return static_cast<std::uint16_t>((std::to_integer<std::uint16_t>(p[0]) << 8) |
                                    std::to_integer<std::uint16_t>(p[1]));
}

std::uint32_t load_be32(const std::byte* p) {
  return (std::to_integer<std::uint32_t>(p[0]) << 24) |
         (std::to_integer<std::uint32_t>(p[1]) << 16) |
         (std::to_integer<std::uint32_t>(p[2]) << 8) |
         std::to_integer<std::uint32_t>(p[3]);
}

std::uint64_t load_be64(const std::byte* p) {
  return (static_cast<std::uint64_t>(load_be32(p)) << 32) | load_be32(p + 4);
}

}  // namespace lb::pgoutput
