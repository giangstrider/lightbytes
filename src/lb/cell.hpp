#pragma once

#include <cstdint>
#include <span>

namespace lb {

// One column value as a source hands it over.
//
// Source-neutral on purpose: this is the narrow waist between a source's wire
// decoder and the batch/sink machinery, so it lives here rather than in
// `pgoutput/`. Variable-length payloads are spans INTO THE DECODER'S BUFFER and
// are valid only while that buffer is pinned — `ColumnBatch::append` copies them
// into its arena, which is where the zero-copy contract ends.
//
// Four states, because the third one is first-class (DESIGN §5.2): a value that
// was not sent because it did not change must never be conflated with NULL or
// with an empty value. Sources with no out-of-line storage simply never emit
// `unchanged_toast`.
enum class CellKind : std::uint8_t {
  null,             // pgoutput 'n'
  unchanged_toast,  // pgoutput 'u' — value not sent; sink must preserve what it has
  text,             // pgoutput 't' — text-format bytes
  binary,           // pgoutput 'b' — PG binary send() format bytes
};

struct Cell {
  CellKind kind = CellKind::null;
  std::span<const std::byte> data;  // empty for null/unchanged_toast
};

}  // namespace lb
