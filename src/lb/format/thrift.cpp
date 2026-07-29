#include "lb/format/thrift.hpp"

#include <string>
#include <vector>

namespace lb::format {

void ThriftWriter::write_varint(std::uint64_t v) {
  while (v > 0x7F) {
    out_.push_back(static_cast<char>((v & 0x7F) | 0x80));
    v >>= 7;
  }
  out_.push_back(static_cast<char>(v & 0x7F));
}

void ThriftWriter::field_header(std::int16_t id, WireType type) {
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
  field_header(id, WireType::kI32);
  write_zigzag32(value);
}

void ThriftWriter::field_i64(std::int16_t id, std::int64_t value) {
  field_header(id, WireType::kI64);
  write_zigzag64(value);
}

void ThriftWriter::field_bool(std::int16_t id, bool value) {
  // Booleans encode their value in the field header itself.
  field_header(id, value ? WireType::kBoolTrue : WireType::kBoolFalse);
}

void ThriftWriter::field_binary(std::int16_t id, std::string_view value) {
  field_header(id, WireType::kBinary);
  write_varint(value.size());
  out_.append(value);
}

void ThriftWriter::field_list_begin(std::int16_t id, WireType elem_type, std::size_t count) {
  field_header(id, WireType::kList);
  if (count < 15) {
    out_.push_back(static_cast<char>((count << 4) | static_cast<std::uint8_t>(elem_type)));
  } else {
    out_.push_back(static_cast<char>(0xF0 | static_cast<std::uint8_t>(elem_type)));
    write_varint(count);
  }
}

void ThriftWriter::field_struct_begin(std::int16_t id) {
  field_header(id, WireType::kStruct);
  struct_begin();
}

void ThriftWriter::list_i32(std::int32_t value) { write_zigzag32(value); }

void ThriftWriter::list_binary(std::string_view value) {
  write_varint(value.size());
  out_.append(value);
}


// ------------------------------------------------------------------- reader -----

namespace {

// A wire type whose value occupies no bytes at all. In compact Thrift a boolean
// inside a container is carried by the element type itself, and kStop has no
// payload by definition — so skipping one of these consumes nothing.
//
// That is what made a container count unbounded: a list or map declaring 10^10
// zero-width elements spins the skip loop that many times without ever reading a
// byte or hitting the end of the buffer. libFuzzer found it in eight bytes and
// sat in `ThriftReader::skip` for 1796 seconds.
bool zero_width(WireType t) {
  return t == WireType::kStop || t == WireType::kBoolTrue || t == WireType::kBoolFalse;
}

std::unexpected<Error> malformed(const char* what) {
  return std::unexpected(Error{ErrorClass::decode, std::string("malformed Thrift ") + what});
}

std::unexpected<Error> truncated(const char* what) {
  return std::unexpected(Error{ErrorClass::decode,
                               std::string("truncated Thrift ") + what +
                                   " while reading a Parquet footer"});
}

}  // namespace

std::expected<std::uint64_t, Error> ThriftReader::read_varint() {
  std::uint64_t acc = 0;
  int shift = 0;
  while (at_ < in_.size()) {
    const auto byte = static_cast<std::uint8_t>(in_[at_++]);
    acc |= static_cast<std::uint64_t>(byte & 0x7F) << shift;
    if ((byte & 0x80) == 0) return acc;
    shift += 7;
    // 10 bytes is the most a 64-bit varint occupies. Beyond that the stream is malformed and
    // continuing would shift every later field.
    if (shift > 63) {
      return std::unexpected(Error{ErrorClass::decode, "a Thrift varint never terminated"});
    }
  }
  return truncated("varint");
}

std::expected<ThriftReader::Field, Error> ThriftReader::next_field() {
  if (at_ >= in_.size()) return truncated("field header");
  const auto header = static_cast<std::uint8_t>(in_[at_++]);
  if (header == 0) return Field{.id = 0, .type = WireType::kStop};

  const auto type = static_cast<WireType>(header & 0x0F);
  const auto delta = static_cast<std::int16_t>((header & 0xF0) >> 4);
  std::int16_t id = 0;
  if (delta == 0) {
    // A zero delta means the id follows explicitly, as a zigzag varint. Not the same as "id 0".
    auto raw = read_varint();
    if (!raw) return std::unexpected(raw.error());
    const auto z = *raw;
    id = static_cast<std::int16_t>((z >> 1) ^ (~(z & 1) + 1));
  } else {
    id = static_cast<std::int16_t>(last_field_id_ + delta);
  }
  last_field_id_ = id;
  return Field{.id = id, .type = type};
}

std::expected<std::int64_t, Error> ThriftReader::read_i64() {
  auto raw = read_varint();
  if (!raw) return std::unexpected(raw.error());
  const auto z = *raw;
  return static_cast<std::int64_t>((z >> 1) ^ (~(z & 1) + 1));
}

std::expected<std::int32_t, Error> ThriftReader::read_i32() {
  auto v = read_i64();
  if (!v) return std::unexpected(v.error());
  return static_cast<std::int32_t>(*v);
}

std::expected<std::string_view, Error> ThriftReader::read_binary() {
  auto len = read_varint();
  if (!len) return std::unexpected(len.error());
  const auto n = static_cast<std::size_t>(*len);
  if (at_ + n > in_.size()) return truncated("binary");
  const auto out = in_.substr(at_, n);
  at_ += n;
  return out;
}

std::expected<bool, Error> ThriftReader::read_bool(WireType type) {
  // A boolean's value lives in its field header, so there is nothing to read here — which is
  // why this takes the type rather than consuming bytes.
  if (type == WireType::kBoolTrue) return true;
  if (type == WireType::kBoolFalse) return false;
  return std::unexpected(Error{ErrorClass::decode, "expected a Thrift boolean field"});
}

std::expected<ThriftReader::ListHeader, Error> ThriftReader::read_list_header() {
  if (at_ >= in_.size()) return truncated("list header");
  const auto header = static_cast<std::uint8_t>(in_[at_++]);
  ListHeader out;
  out.elem_type = static_cast<WireType>(header & 0x0F);
  const auto packed = static_cast<std::size_t>((header & 0xF0) >> 4);
  if (packed == 15) {
    // 15 is the escape: the real count follows as a varint.
    auto n = read_varint();
    if (!n) return std::unexpected(n.error());
    out.count = static_cast<std::size_t>(*n);
  } else {
    out.count = packed;
  }
  // A count larger than the remaining bytes cannot be honest, and trusting it would make a
  // caller allocate from a hostile number.
  if (out.count > in_.size() - at_ + 1) {
    return std::unexpected(Error{ErrorClass::decode,
                                 "a Thrift list declares " + std::to_string(out.count) +
                                     " elements, more than the remaining bytes could hold"});
  }
  return out;
}

void ThriftReader::struct_begin() {
  stack_.push_back(last_field_id_);
  last_field_id_ = 0;
}

void ThriftReader::struct_end() {
  if (!stack_.empty()) {
    last_field_id_ = stack_.back();
    stack_.pop_back();
  }
}

std::expected<void, Error> ThriftReader::skip(WireType type) {
  // Skipping BY TYPE is what makes forward compatibility work: Parquet adds fields between
  // versions, and a reader that guessed a width would misparse everything after it — producing
  // plausible values rather than an error.
  switch (type) {
    case WireType::kStop:
    case WireType::kBoolTrue:
    case WireType::kBoolFalse:
      return {};  // no payload
    case WireType::kByte:
      if (at_ >= in_.size()) return truncated("byte");
      ++at_;
      return {};
    case WireType::kI16:
    case WireType::kI32:
    case WireType::kI64: {
      auto v = read_varint();
      if (!v) return std::unexpected(v.error());
      return {};
    }
    case WireType::kDouble:
      if (at_ + 8 > in_.size()) return truncated("double");
      at_ += 8;
      return {};
    case WireType::kBinary: {
      auto v = read_binary();
      if (!v) return std::unexpected(v.error());
      return {};
    }
    case WireType::kList:
    case WireType::kSet: {
      auto h = read_list_header();
      if (!h) return std::unexpected(h.error());
      // Skipping N zero-width elements is skipping nothing, whatever N says, so
      // the loop is pure cost and an attacker picks N.
      if (zero_width(h->elem_type)) return {};
      // Every other element type consumes at least one byte, so a count larger
      // than the bytes left cannot be honest. The footer is fully in memory, so
      // this bound is exact rather than a heuristic.
      if (h->count > in_.size() - at_) return malformed("list: more elements than bytes remain");
      for (std::size_t i = 0; i < h->count; ++i) {
        if (h->elem_type == WireType::kStruct) {
          struct_begin();
          for (;;) {
            auto f = next_field();
            if (!f) return std::unexpected(f.error());
            if (f->type == WireType::kStop) break;
            if (auto r = skip(f->type); !r) return r;
          }
          struct_end();
        } else if (auto r = skip(h->elem_type); !r) {
          return r;
        }
      }
      return {};
    }
    case WireType::kMap: {
      // A map header is a varint count then a byte of packed key/value types.
      auto n = read_varint();
      if (!n) return std::unexpected(n.error());
      if (*n == 0) return {};
      if (at_ >= in_.size()) return truncated("map header");
      const auto kinds = static_cast<std::uint8_t>(in_[at_++]);
      const auto key_type = static_cast<WireType>((kinds & 0xF0) >> 4);
      const auto val_type = static_cast<WireType>(kinds & 0x0F);
      // Same bound as a list, on the pair. This is the shape the fuzzer found:
      // a huge count with key and value types that both consume nothing.
      if (zero_width(key_type) && zero_width(val_type)) return {};
      if (*n > in_.size() - at_) return malformed("map: more entries than bytes remain");
      for (std::uint64_t i = 0; i < *n; ++i) {
        if (auto r = skip(key_type); !r) return r;
        if (auto r = skip(val_type); !r) return r;
      }
      return {};
    }
    case WireType::kStruct: {
      struct_begin();
      for (;;) {
        auto f = next_field();
        if (!f) return std::unexpected(f.error());
        if (f->type == WireType::kStop) break;
        if (auto r = skip(f->type); !r) return r;
      }
      struct_end();
      return {};
    }
  }
  return std::unexpected(Error{ErrorClass::decode,
                               "unknown Thrift field type " +
                                   std::to_string(static_cast<int>(type))});
}
}  // namespace lb::format
