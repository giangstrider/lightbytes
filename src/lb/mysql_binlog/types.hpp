#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>

#include "lb/error.hpp"
#include "lb/mysql_binlog/event.hpp"

namespace lb::mysql_binlog {

// Per-column value decoding, from binlog row bytes to canonical text.
//
// Text, and specifically the SAME text the server would print for that value,
// because that is what makes the binlog path and the snapshot path interchangeable:
// a row copied by `SELECT` and the same row decoded from the binlog must produce
// identical cells, or the two halves of a pipeline disagree about their own data.
// Every decoder here is pinned against the value read back through a text query.
//
// The alternative — decoding into typed values — would need a second rendering step
// per sink and a second set of edge cases. Text is what the pipeline already carries.

// Decodes one value, advancing `offset`. `nullopt` is never returned for NULL:
// nullness comes from the row's null bitmap, which the caller reads first.
std::expected<std::string, Error> decode_value(std::span<const std::byte> data,
                                               std::size_t& offset, std::uint8_t type,
                                               std::uint16_t metadata, bool is_unsigned);

// True when this source can decode the type at all. A type it cannot decode must
// fail loudly at `check` time rather than produce a plausible wrong value.
bool is_decodable(std::uint8_t type);
// Name for an error message.
std::string_view type_name(std::uint8_t type);

}  // namespace lb::mysql_binlog
