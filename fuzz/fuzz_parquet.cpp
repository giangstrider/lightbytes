// The Parquet reader reads data files out of an object store, so the bytes are not ours — an
// Iceberg table can be written by another engine, and a truncated or hostile file must produce an
// error rather than a walk off the buffer. Same argument as the pgoutput, MySQL and Avro parsers.
//
// It is a better fuzz target than most of them, because a Parquet footer is a length-prefixed
// Thrift document at the END of the file: the reader takes a length from bytes it has not
// validated and then seeks backwards by it. Nothing here asserts a result; the property is that
// no input crashes, hangs, or reads out of bounds.
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "lb/format/parquet.hpp"
#include "lb/format/thrift.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
  const std::string_view input(reinterpret_cast<const char*>(data), size);

  // The whole path: footer location, Thrift parse, schema reconstruction, then every page.
  if (auto reader = lb::format::ParquetReader::open(std::string(input))) {
    (void)reader->read_all();
  }

  // Give the fuzzer a cheap route to a well-formed envelope around arbitrary footer bytes. Left
  // to itself it almost never produces the magic at both ends plus a plausible length, so the
  // Thrift parser — the part that actually walks a nested structure — would go unexercised.
  if (size > 4) {
    std::string framed = "PAR1";
    framed += input;
    const auto len = static_cast<std::uint32_t>(size);
    for (int i = 0; i < 4; ++i) framed.push_back(static_cast<char>((len >> (8 * i)) & 0xFF));
    framed += "PAR1";
    if (auto reader = lb::format::ParquetReader::open(framed)) {
      (void)reader->read_all();
    }
  }

  // The Thrift reader directly, because `skip()` recurses through nested structs and lists and a
  // depth bomb there would hang rather than fail.
  {
    lb::format::ThriftReader r(input);
    r.struct_begin();
    for (int guard = 0; guard < 4096; ++guard) {
      auto f = r.next_field();
      if (!f || f->type == lb::format::WireType::kStop) break;
      if (!r.skip(f->type)) break;
    }
  }

  // The level decoder on its own: it is the one place a reader can silently desynchronise from
  // the values that follow it, and its loop is driven entirely by counts taken from the input.
  (void)lb::format::decode_rle_levels(input, size);
  (void)lb::format::decode_rle_levels(input, 4096);

  // And decompression, whose declared output size comes from the file.
  (void)lb::format::zstd_decompress(input, size * 4 + 16);
  return 0;
}
