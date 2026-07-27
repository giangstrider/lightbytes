#include "lb/format/thrift.hpp"

#include <vector>

namespace lb::format {

void ThriftWriter::write_varint(std::uint64_t v) {
  while (v > 0x7F) {
    out_.push_back(static_cast<char>((v & 0x7F) | 0x80));
    v >>= 7;
  }
  out_.push_back(static_cast<char>(v & 0x7F));
}

void ThriftWriter::field_header(std::int16_t id, Type type) {
  const std::int16_t delta = id - last_field_id_;
  // Short form packs a 1..15 field-id delta into the high nibble; anything
  // else falls back to an explicit zigzag field id.
  if (delta > 0 && delta <= 15) {
    out_.push_back(static_cast<char>((delta << 4) | static_cast<std::uint8_t>(type)));
  } else {
    out_.push_back(static_cast<char>(type));
    write_zigzag32(id);
  }
  last_field_id_ = id;
}

void ThriftWriter::struct_begin() {
  stack_.push_back(last_field_id_);
  last_field_id_ = 0;
}

void ThriftWriter::struct_end() {
  out_.push_back('\0');  // stop field
  if (!stack_.empty()) {
    last_field_id_ = stack_.back();
    stack_.pop_back();
  }
}

void ThriftWriter::field_i32(std::int16_t id, std::int32_t value) {
  field_header(id, kI32);
  write_zigzag32(value);
}

void ThriftWriter::field_i64(std::int16_t id, std::int64_t value) {
  field_header(id, kI64);
  write_zigzag64(value);
}

void ThriftWriter::field_bool(std::int16_t id, bool value) {
  // Booleans encode their value in the field header itself.
  field_header(id, value ? kBoolTrue : kBoolFalse);
}

void ThriftWriter::field_binary(std::int16_t id, std::string_view value) {
  field_header(id, kBinary);
  write_varint(value.size());
  out_.append(value);
}

void ThriftWriter::field_list_begin(std::int16_t id, Type elem_type, std::size_t count) {
  field_header(id, kList);
  if (count < 15) {
    out_.push_back(static_cast<char>((count << 4) | static_cast<std::uint8_t>(elem_type)));
  } else {
    out_.push_back(static_cast<char>(0xF0 | static_cast<std::uint8_t>(elem_type)));
    write_varint(count);
  }
}

void ThriftWriter::field_struct_begin(std::int16_t id) {
  field_header(id, kStruct);
  struct_begin();
}

void ThriftWriter::list_i32(std::int32_t value) { write_zigzag32(value); }

void ThriftWriter::list_binary(std::string_view value) {
  write_varint(value.size());
  out_.append(value);
}

}  // namespace lb::format
