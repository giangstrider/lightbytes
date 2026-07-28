#include "lb/format/avro.hpp"

#include <cstring>

#include "lb/format/json.hpp"

namespace lb::format {
namespace {

// The Avro object-container magic: "Obj" then version 1.
constexpr const char kMagic[4] = {'O', 'b', 'j', 1};

// A fixed sync marker rather than a random one.
//
// The spec calls for 16 random bytes, and the reason is stream splitting: a reader scanning
// into the middle of a file finds a block boundary by looking for the marker, so it must not
// collide with data. Using a fixed value trades that away, and here that is the right trade —
// a manifest is read whole by its own path from the metadata, never scanned into, and a fixed
// marker makes the writer's output **deterministic**, which is what lets a test compare two
// runs and lets a replay produce an identical file.
constexpr const char kSync[16] = {'l', 'i', 'g', 'h', 't', 'b', 'y', 't',
                                  'e', 's', '-', 'a', 'v', 'r', 'o', '1'};

std::string_view type_name(AvroType t) {
  switch (t) {
    case AvroType::boolean: return "boolean";
    case AvroType::int32: return "int";
    case AvroType::int64: return "long";
    case AvroType::float32: return "float";
    case AvroType::float64: return "double";
    case AvroType::bytes: return "bytes";
    case AvroType::string: return "string";
    case AvroType::encoded: return "";  // the caller supplies the schema
  }
  return "string";
}

}  // namespace

std::string avro_zigzag(std::int64_t v) {
  // Zigzag maps signed to unsigned so small negatives stay short: -1 -> 1, 1 -> 2.
  auto u = static_cast<std::uint64_t>((v << 1) ^ (v >> 63));
  std::string out;
  while (u > 0x7F) {
    out.push_back(static_cast<char>((u & 0x7F) | 0x80));
    u >>= 7;
  }
  out.push_back(static_cast<char>(u & 0x7F));
  return out;
}

std::string avro_bytes(std::string_view v) {
  std::string out = avro_zigzag(static_cast<std::int64_t>(v.size()));
  out.append(v);
  return out;
}

std::string avro_schema_json(std::string_view record_name,
                             const std::vector<AvroField>& fields) {
  std::string out = R"({"type":"record","name":")";
  out += escape(record_name);
  out += R"(","fields":[)";
  for (std::size_t i = 0; i < fields.size(); ++i) {
    const auto& f = fields[i];
    if (i > 0) out += ",";
    out += R"({"name":")" + escape(f.name) + R"(","type":)";
    // The field's type: either a primitive name, or the caller's own schema for an encoded
    // field, wrapped in ["null", T] when nullable.
    const std::string inner =
        f.type == AvroType::encoded ? f.schema_json : "\"" + std::string(type_name(f.type)) + "\"";
    if (f.nullable) {
      // "null" FIRST, so the null branch is index 0. Iceberg writes them this way and a
      // reader that assumes the order would otherwise read every value as the wrong branch.
      out += "[\"null\"," + inner + "]";
    } else {
      out += inner;
    }
    // Iceberg annotates every manifest field with its id and maps by it, so a rename does not
    // become a data loss. Emitted whenever set — including when it is 0, which is a real id.
    if (f.field_id) {
      out += R"(,"field-id":)" + std::to_string(*f.field_id);
    }
    out += "}";
  }
  out += "]}";
  return out;
}

std::expected<void, Error> AvroRecord::begin_field(AvroType want, bool any_type) {
  if (fields_ == nullptr || next_ >= fields_->size()) {
    return std::unexpected(Error{ErrorClass::internal,
                                 "an Avro record was given more fields than its schema "
                                 "declares (" + std::to_string(next_ + 1) + ")"});
  }
  const auto& f = (*fields_)[next_];
  if (!any_type && f.type != want) {
    return std::unexpected(Error{
        ErrorClass::internal,
        "Avro field '" + f.name + "' is declared as " + std::string(type_name(f.type)) +
            " but was given a " + std::string(type_name(want)) +
            ". Avro is positional, so this would decode into a wrong value rather than "
            "failing"});
  }
  // Union branch index 1 = the non-null branch of ["null", T]. Emitted here so no caller has
  // to remember it.
  if (f.nullable) out_ += avro_zigzag(1);
  ++next_;
  return {};
}

std::expected<void, Error> AvroRecord::null_field() {
  if (fields_ == nullptr || next_ >= fields_->size()) {
    return std::unexpected(Error{ErrorClass::internal,
                                 "an Avro record was given more fields than its schema "
                                 "declares"});
  }
  const auto& f = (*fields_)[next_];
  if (!f.nullable) {
    return std::unexpected(Error{ErrorClass::internal,
                                 "Avro field '" + f.name +
                                     "' is not nullable, so it has no null branch to select"});
  }
  // Branch index 0, and nothing else: Avro's null type occupies zero bytes.
  out_ += avro_zigzag(0);
  ++next_;
  return {};
}

std::expected<void, Error> AvroRecord::boolean_field(bool v) {
  if (auto r = begin_field(AvroType::boolean); !r) return r;
  out_.push_back(v ? '\1' : '\0');
  return {};
}

std::expected<void, Error> AvroRecord::int32_field(std::int32_t v) {
  if (auto r = begin_field(AvroType::int32); !r) return r;
  out_ += avro_zigzag(v);
  return {};
}

std::expected<void, Error> AvroRecord::int64_field(std::int64_t v) {
  if (auto r = begin_field(AvroType::int64); !r) return r;
  out_ += avro_zigzag(v);
  return {};
}

std::expected<void, Error> AvroRecord::float32_field(float v) {
  if (auto r = begin_field(AvroType::float32); !r) return r;
  // Little-endian IEEE 754, not zigzag: the floats are the one place Avro is fixed-width.
  std::uint32_t bits = 0;
  std::memcpy(&bits, &v, sizeof(bits));
  for (int i = 0; i < 4; ++i) out_.push_back(static_cast<char>((bits >> (8 * i)) & 0xFF));
  return {};
}

std::expected<void, Error> AvroRecord::float64_field(double v) {
  if (auto r = begin_field(AvroType::float64); !r) return r;
  std::uint64_t bits = 0;
  std::memcpy(&bits, &v, sizeof(bits));
  for (int i = 0; i < 8; ++i) out_.push_back(static_cast<char>((bits >> (8 * i)) & 0xFF));
  return {};
}

std::expected<void, Error> AvroRecord::bytes_field(std::string_view v) {
  if (auto r = begin_field(AvroType::bytes); !r) return r;
  out_ += avro_bytes(v);
  return {};
}

std::expected<void, Error> AvroRecord::string_field(std::string_view v) {
  if (auto r = begin_field(AvroType::string); !r) return r;
  // Identical encoding to bytes; the distinction is only in the schema.
  out_ += avro_bytes(v);
  return {};
}

std::expected<void, Error> AvroRecord::encoded_field(std::string_view v) {
  if (auto r = begin_field(AvroType::encoded); !r) return r;
  out_.append(v);
  return {};
}

AvroWriter::AvroWriter(std::string record_name, std::vector<AvroField> fields)
    : record_name_(std::move(record_name)), fields_(std::move(fields)) {
  schema_json_ = avro_schema_json(record_name_, fields_);
}

std::expected<void, Error> AvroWriter::append(const AvroRecord& record) {
  // Avro is positional and carries no field names on the wire, so a record with the wrong
  // number of fields does not produce a corrupt file — it produces a file that decodes into
  // values shifted by one, which reads as real data. Hence a hard check.
  if (record.fields() != fields_.size()) {
    return std::unexpected(Error{
        ErrorClass::internal,
        "an Avro record for '" + record_name_ + "' has " + std::to_string(record.fields()) +
            " field(s) but the schema declares " + std::to_string(fields_.size()) +
            ". Avro is positional, so this would decode into shifted values rather than "
            "failing"});
  }
  block_ += record.bytes();
  ++records_;
  return {};
}

void AvroWriter::set_metadata(std::string key, std::string value) {
  metadata_.emplace_back(std::move(key), std::move(value));
}

std::string AvroWriter::finish() {
  std::string file(kMagic, sizeof(kMagic));

  // File metadata is an Avro map<bytes>: a zigzag count, then key/value pairs, then a 0
  // terminator. Written as one block, which is the shape every reader handles.
  const std::size_t entries = metadata_.size() + 2;  // + schema and codec
  file += avro_zigzag(static_cast<std::int64_t>(entries));
  file += avro_bytes("avro.schema");
  file += avro_bytes(schema_json_);
  file += avro_bytes("avro.codec");
  file += avro_bytes("null");
  for (const auto& [k, v] : metadata_) {
    file += avro_bytes(k);
    file += avro_bytes(v);
  }
  file += avro_zigzag(0);  // end of the map
  file.append(kSync, sizeof(kSync));

  // One data block: record count, byte length, the records, the sync marker. An empty
  // manifest is legal and gets no block at all — a zero-record block is also legal, but
  // some readers treat it as a truncated file, and an Iceberg snapshot with no new data
  // files does happen.
  if (records_ > 0) {
    file += avro_zigzag(static_cast<std::int64_t>(records_));
    file += avro_zigzag(static_cast<std::int64_t>(block_.size()));
    file += block_;
    file.append(kSync, sizeof(kSync));
  }

  block_.clear();
  records_ = 0;
  return file;
}

}  // namespace lb::format
