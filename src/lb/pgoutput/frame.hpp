#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <span>

#include "lb/error.hpp"

namespace lb::pgoutput {

// pgoutput logical replication message tags (protocol v1-v4).
// https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html
enum class MsgType : std::uint8_t {
  begin = 'B',
  message = 'M',
  commit = 'C',
  origin = 'O',
  relation = 'R',
  type = 'Y',
  insert = 'I',
  update = 'U',
  del = 'D',
  truncate = 'T',
  stream_start = 'S',
  stream_stop = 'E',
  stream_commit = 'c',
  stream_abort = 'A',
  begin_prepare = 'b',
  prepare = 'P',
  commit_prepared = 'K',
  rollback_prepared = 'r',
  stream_prepare = 'p',
};

bool is_known(std::uint8_t tag);

// Absolute minimum byte length for a well-formed message of this type
// (tag byte + fixed fields + minimal variable parts). Used for cheap frame
// rejection before real parsing; the full zero-copy parser lands in v0.1.
std::size_t min_length(MsgType t);

struct FrameInfo {
  MsgType type;
  std::size_t length;
};

// Classify one pgoutput message (the payload of an XLogData frame).
// Rejects empty input, unknown tags, and frames shorter than the minimum
// for their type. This function is the seed of the parser and the surface
// the fuzz target exercises from day one.
std::expected<FrameInfo, Error> classify(std::span<const std::byte> frame);

// Big-endian field loaders (all pgoutput integers are network byte order).
std::uint16_t load_be16(const std::byte* p);
std::uint32_t load_be32(const std::byte* p);
std::uint64_t load_be64(const std::byte* p);

}  // namespace lb::pgoutput
