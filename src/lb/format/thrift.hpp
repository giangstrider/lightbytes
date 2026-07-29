#pragma once

#include <cstdint>
#include <expected>
#include <string_view>

#include "lb/error.hpp"
#include <string>
#include <string_view>
#include <vector>

namespace lb::format {

// Thrift compact protocol writer — the encoding Parquet uses for its footer
// and page headers. Only the subset Parquet needs is implemented: structs,
// lists, integers, binary. No reader; we only ever write.
// Thrift compact field types. At namespace scope because the reader and the writer must agree
// on them exactly; two copies of a wire encoding is how they come to differ.
enum class WireType : std::uint8_t {
  kStop = 0,
  kBoolTrue = 1,
  kBoolFalse = 2,
  kByte = 3,
  kI16 = 4,
  kI32 = 5,
  kI64 = 6,
  kDouble = 7,
  kBinary = 8,
  kList = 9,
  kSet = 10,
  kMap = 11,
  kStruct = 12,
};

// Compact-protocol reader, for parsing a Parquet footer.
//
// Written because reading a Parquet file needs it and nothing else in the project does. The
// scope is exactly what a footer contains: nested structs, lists, integers and binary.
//
// Two properties matter more than completeness:
//   * **Every read is bounds-checked and returns an error**, never a partial value. A footer is
//     read from an object store, so a truncated or hostile one must not walk off the buffer.
//   * **Unknown fields are skipped correctly, by type.** Parquet gains fields between versions,
//     and a reader that guessed a field's width would misparse everything after it — which is
//     the failure mode that reads as valid data rather than an error.
class ThriftReader {
 public:
  explicit ThriftReader(std::string_view in) : in_(in) {}

  struct Field {
    std::int16_t id = 0;
    WireType type = WireType::kStop;
  };

  // Next field of the current struct. `kStop` means the struct ended.
  std::expected<Field, Error> next_field();

  std::expected<std::int64_t, Error> read_i64();
  std::expected<std::int32_t, Error> read_i32();
  std::expected<std::string_view, Error> read_binary();
  std::expected<bool, Error> read_bool(WireType type);

  // A list header: element type and count.
  struct ListHeader {
    WireType elem_type = WireType::kStop;
    std::size_t count = 0;
  };
  std::expected<ListHeader, Error> read_list_header();

  // Enter and leave a nested struct. Field-id deltas are per struct, so the reader keeps a
  // stack — mixing them up misreads every field after the first nested one.
  void struct_begin();
  void struct_end();

  // Skips one value of `type`, whatever it is. This is what makes forward compatibility work.
  std::expected<void, Error> skip(WireType type);

  std::size_t offset() const { return at_; }
  bool exhausted() const { return at_ >= in_.size(); }

 private:
  std::expected<std::uint64_t, Error> read_varint();

  std::string_view in_;
  std::size_t at_ = 0;
  std::int16_t last_field_id_ = 0;
  std::vector<std::int16_t> stack_;
};

class ThriftWriter {
 public:
  const std::string& bytes() const { return out_; }
  std::size_t size() const { return out_.size(); }
  void clear() {
    out_.clear();
    last_field_id_ = 0;
    stack_.clear();
  }

  void struct_begin();
  void struct_end();

  void field_i32(std::int16_t id, std::int32_t value);
  void field_i64(std::int16_t id, std::int64_t value);
  void field_bool(std::int16_t id, bool value);
  void field_binary(std::int16_t id, std::string_view value);
  // Opens a list field; the caller writes `count` elements of `elem_type`.
  void field_list_begin(std::int16_t id, WireType elem_type, std::size_t count);
  void field_struct_begin(std::int16_t id);

  // Bare elements inside a list (no field header).
  void list_i32(std::int32_t value);
  void list_binary(std::string_view value);

  void raw(std::string_view bytes) { out_.append(bytes); }

 private:
  void field_header(std::int16_t id, WireType type);
  void write_varint(std::uint64_t v);
  void write_zigzag32(std::int32_t v) {
    write_varint(static_cast<std::uint32_t>((v << 1) ^ (v >> 31)));
  }
  void write_zigzag64(std::int64_t v) {
    write_varint(static_cast<std::uint64_t>((v << 1) ^ (v >> 63)));
  }

  std::string out_;
  std::int16_t last_field_id_ = 0;
  std::vector<std::int16_t> stack_;
};

}  // namespace lb::format
