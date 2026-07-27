#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace lb::format {

// Thrift compact protocol writer — the encoding Parquet uses for its footer
// and page headers. Only the subset Parquet needs is implemented: structs,
// lists, integers, binary. No reader; we only ever write.
class ThriftWriter {
 public:
  // Thrift compact field types.
  enum Type : std::uint8_t {
    kBoolTrue = 1,
    kBoolFalse = 2,
    kByte = 3,
    kI16 = 4,
    kI32 = 5,
    kI64 = 6,
    kDouble = 7,
    kBinary = 8,
    kList = 9,
    kStruct = 12,
  };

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
  void field_list_begin(std::int16_t id, Type elem_type, std::size_t count);
  void field_struct_begin(std::int16_t id);

  // Bare elements inside a list (no field header).
  void list_i32(std::int32_t value);
  void list_binary(std::string_view value);

  void raw(std::string_view bytes) { out_.append(bytes); }

 private:
  void field_header(std::int16_t id, Type type);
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
