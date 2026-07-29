// The Avro reader reads manifest lists out of an object store, and an Iceberg table can be
// written by another engine — so the bytes are not ours and the reader is an attack surface by
// the same argument as the pgoutput and MySQL parsers.
//
// Nothing here asserts a result. The property is that no input, however malformed, causes a
// crash, a hang, or a read past the buffer: a truncated manifest must produce an error, not a
// segfault, and a declared block length larger than the file must not be trusted.
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include "lb/format/avro.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
  const std::string_view input(reinterpret_cast<const char*>(data), size);

  // The manifest_file shape, which is what the sink actually reads back.
  std::vector<lb::format::AvroField> fields = {
      {.name = "manifest_path", .type = lb::format::AvroType::string, .field_id = 500},
      {.name = "manifest_length", .type = lb::format::AvroType::int64, .field_id = 501},
      {.name = "partition_spec_id", .type = lb::format::AvroType::int32, .field_id = 502},
      {.name = "content", .type = lb::format::AvroType::int32, .field_id = 517},
      {.name = "sequence_number", .type = lb::format::AvroType::int64, .field_id = 515},
  };
  (void)lb::format::AvroReader::read(input, fields);
  (void)lb::format::AvroReader::schema_of(input);

  // The varint decoder on its own, at every offset, because a 10-byte varint that never
  // terminates is the cheapest way to walk off the end.
  for (std::size_t at = 0; at < size && at < 64; ++at) {
    std::size_t offset = at;
    (void)lb::format::avro_read_zigzag(input, offset);
  }
  return 0;
}
