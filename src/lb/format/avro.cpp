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
    // Reader-only. They have no writer representation, and AvroWriter refuses them outright
    // rather than emitting a schema that says nothing.
    case AvroType::int_array: return "";
    case AvroType::int_bytes_map: return "";
    case AvroType::empty_record: return "";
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
  // The reader-only types have no writer representation — `avro_schema_json` would emit an empty
  // type name and produce a schema no reader accepts. Caught here rather than in the constructor,
  // which cannot fail, and named rather than left to surface as an unreadable file.
  for (const auto& f : fields_) {
    if (f.type == AvroType::int_array || f.type == AvroType::empty_record ||
        f.type == AvroType::int_bytes_map) {
      return std::unexpected(Error{
          ErrorClass::internal,
          "Avro field '" + f.name +
              "' uses a reader-only type; write it through the `encoded` escape hatch instead, "
              "which is what supplies its schema"});
    }
  }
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

// ------------------------------------------------------------------- reader -----

namespace lb::format {

std::optional<std::int64_t> avro_read_zigzag(std::string_view in, std::size_t& offset) {
  std::uint64_t acc = 0;
  int shift = 0;
  while (offset < in.size()) {
    const auto byte = static_cast<std::uint8_t>(in[offset++]);
    acc |= static_cast<std::uint64_t>(byte & 0x7F) << shift;
    if ((byte & 0x80) == 0) {
      // Un-zigzag: the low bit is the sign.
      return static_cast<std::int64_t>((acc >> 1) ^ (~(acc & 1) + 1));
    }
    shift += 7;
    // 10 bytes is the most a 64-bit varint can occupy; beyond that the file is malformed and
    // continuing would shift every later value.
    if (shift > 63) return std::nullopt;
  }
  return std::nullopt;
}

namespace {

std::optional<std::string> read_bytes_field(std::string_view in, std::size_t& offset) {
  const auto len = avro_read_zigzag(in, offset);
  if (!len || *len < 0) return std::nullopt;
  const auto n = static_cast<std::size_t>(*len);
  if (offset + n > in.size()) return std::nullopt;
  std::string out(in.substr(offset, n));
  offset += n;
  return out;
}

// The entry count of an Avro block, normalised to a usable non-negative count.
//
// A block count is signed: a negative one means |count| entries preceded by the block's byte
// length, which writers that buffer really do emit. Two hazards live in that sign, and both are
// reachable from a manifest another engine wrote:
//
//   1. `-count` is undefined behaviour when the count is INT64_MIN, which the zigzag decoder
//      produces from ten 0xFF bytes. UBSan caught exactly that on a fuzzed input. Negating
//      through the unsigned type is well defined for every value.
//   2. A count is otherwise unbounded, and every entry occupies at least one byte on the wire —
//      so a count larger than the bytes remaining cannot be honest. Refusing it here bounds the
//      loop by the file rather than by whatever the file claims. Same argument as the Thrift
//      container counts, which hung the Parquet footer parser for 1796 seconds.
std::expected<std::int64_t, Error> avro_block_count(std::string_view file, std::size_t& at,
                                                    std::int64_t raw, std::string_view what) {
  const std::uint64_t n =
      raw < 0 ? -static_cast<std::uint64_t>(raw) : static_cast<std::uint64_t>(raw);
  if (raw < 0 && !avro_read_zigzag(file, at)) {
    return std::unexpected(
        Error{ErrorClass::decode, "truncated Avro " + std::string(what) + " block length"});
  }
  const std::size_t remaining = at < file.size() ? file.size() - at : 0;
  if (n > remaining) {
    return std::unexpected(Error{ErrorClass::decode,
                                 "an Avro " + std::string(what) + " block declares " +
                                     std::to_string(n) +
                                     " entries, more than the bytes remaining in the file"});
  }
  return static_cast<std::int64_t>(n);
}

// Top-level field names of a record schema, in declaration order.
//
// Walked by brace depth rather than parsed, because the interesting schemas here nest: the
// manifest_entry's `data_file` is itself a record with its own "name" and "fields" keys, and a
// scan that ignored depth would return the inner names too — producing a mismatch on a file that
// is perfectly correct, or a match on one that is not.
std::vector<std::string> top_level_field_names(std::string_view schema) {
  std::vector<std::string> out;
  const auto fields_at = schema.find("\"fields\"");
  if (fields_at == std::string_view::npos) return out;
  int depth = 0;              // nesting inside the top-level "fields" array
  bool in_string = false;
  std::string current;
  for (std::size_t i = fields_at; i < schema.size(); ++i) {
    const char c = schema[i];
    if (in_string) {
      if (c == '\\') {
        ++i;  // an escape: whatever follows is not a delimiter
        continue;
      }
      if (c == '"') {
        in_string = false;
        // A field object's own "name" is at depth 1 (inside the array, inside the object).
        if (depth == 2 && current == "name") {
          // The value follows, after the colon.
          const auto colon = schema.find(':', i);
          if (colon == std::string_view::npos) break;
          const auto open = schema.find('"', colon);
          if (open == std::string_view::npos) break;
          std::string value;
          for (std::size_t j = open + 1; j < schema.size(); ++j) {
            if (schema[j] == '\\') {
              ++j;
              continue;
            }
            if (schema[j] == '"') break;
            value.push_back(schema[j]);
          }
          out.push_back(std::move(value));
          i = open;  // resume after the opening quote; the value's closing quote ends the string
          in_string = true;
          current.clear();
          continue;
        }
        current.clear();
        continue;
      }
      current.push_back(c);
      continue;
    }
    if (c == '"') {
      in_string = true;
      current.clear();
    } else if (c == '[' || c == '{') {
      ++depth;
    } else if (c == ']' || c == '}') {
      --depth;
      if (depth <= 0) break;  // the top-level "fields" array closed
    }
  }
  return out;
}

struct Header {
  std::string schema;
  std::string codec = "null";
  std::size_t body_offset = 0;
  std::string sync;
};

std::expected<Header, Error> read_header(std::string_view file) {
  if (file.size() < 4 || file.compare(0, 4, "Obj\1") != 0) {
    return std::unexpected(Error{ErrorClass::decode,
                                 "not an Avro object container file (bad magic)"});
  }
  Header h;
  std::size_t at = 4;
  // The metadata map: a zigzag count, then key/value byte pairs, repeated until a 0 count.
  for (;;) {
    const auto count = avro_read_zigzag(file, at);
    if (!count) {
      return std::unexpected(Error{ErrorClass::decode, "truncated Avro file metadata"});
    }
    if (*count == 0) break;
    // A negative count means the block is byte-length-prefixed; the length is consumed and
    // discarded because the entries that follow are read individually either way.
    const auto n = avro_block_count(file, at, *count, "metadata");
    if (!n) return std::unexpected(n.error());
    for (std::int64_t i = 0; i < *n; ++i) {
      auto key = read_bytes_field(file, at);
      auto value = read_bytes_field(file, at);
      if (!key || !value) {
        return std::unexpected(Error{ErrorClass::decode, "truncated Avro metadata entry"});
      }
      if (*key == "avro.schema") h.schema = *value;
      if (*key == "avro.codec") h.codec = *value;
    }
  }
  if (at + 16 > file.size()) {
    return std::unexpected(Error{ErrorClass::decode, "truncated Avro sync marker"});
  }
  h.sync = std::string(file.substr(at, 16));
  h.body_offset = at + 16;
  if (h.codec != "null") {
    return std::unexpected(Error{
        ErrorClass::decode,
        "this Avro file uses the '" + h.codec +
            "' codec; only 'null' is supported because this project links no zlib. A manifest "
            "list written by another engine with compression enabled cannot be carried forward"});
  }
  return h;
}


// One record's fields, decoded in wire order. Recursive, because a manifest's `data_file` is a
// nested record and the only way to know where it ends is to walk it — Avro records carry no
// length. Values are appended flat, so a caller's field list and the record it gets back are
// positionally identical whatever the nesting.
std::expected<void, Error> decode_fields(std::string_view file, std::size_t& at,
                                        const std::vector<AvroField>& expected,
                                        std::vector<std::optional<std::string>>& rec);

// An Avro array of ints: blocks of (count, items...), terminated by a zero count. A negative
// count means |count| items preceded by a byte length — legal, and produced by writers that
// buffer, so it is handled rather than assumed away.
std::expected<std::string, Error> read_int_bytes_map(std::string_view file, std::size_t& at);

std::expected<std::string, Error> read_int_array(std::string_view file, std::size_t& at) {
  std::string out;
  for (;;) {
    const auto count = avro_read_zigzag(file, at);
    if (!count) return std::unexpected(Error{ErrorClass::decode, "truncated Avro array header"});
    if (*count == 0) return out;
    // A negative count carries the block's byte length, which we do not need but must consume.
    const auto items = avro_block_count(file, at, *count, "array");
    if (!items) return std::unexpected(items.error());
    for (std::int64_t i = 0; i < *items; ++i) {
      const auto v = avro_read_zigzag(file, at);
      if (!v) return std::unexpected(Error{ErrorClass::decode, "truncated Avro array element"});
      if (!out.empty()) out += ",";
      out += std::to_string(*v);
    }
  }
}

// Iceberg's `map<int, bytes>`, on the wire an array of {key, value} records. Returned as
// `id=hex,id=hex` — the values are arbitrary bytes, so hex is the only framing that cannot be
// confused with content.
std::expected<std::string, Error> read_int_bytes_map(std::string_view file, std::size_t& at) {
  static constexpr char kHex[] = "0123456789abcdef";
  std::string out;
  for (;;) {
    const auto count = avro_read_zigzag(file, at);
    if (!count) return std::unexpected(Error{ErrorClass::decode, "truncated Avro map header"});
    if (*count == 0) return out;
    const auto items = avro_block_count(file, at, *count, "map");
    if (!items) return std::unexpected(items.error());
    for (std::int64_t i = 0; i < *items; ++i) {
      const auto key = avro_read_zigzag(file, at);
      if (!key) return std::unexpected(Error{ErrorClass::decode, "truncated Avro map key"});
      auto value = read_bytes_field(file, at);
      if (!value) return std::unexpected(Error{ErrorClass::decode, "truncated Avro map value"});
      if (!out.empty()) out += ",";
      out += std::to_string(*key);
      out += "=";
      for (const unsigned char c : *value) {
        out.push_back(kHex[c >> 4]);
        out.push_back(kHex[c & 0x0F]);
      }
    }
  }
}

std::expected<void, Error> decode_fields(std::string_view file, std::size_t& at,
                                        const std::vector<AvroField>& expected,
                                        std::vector<std::optional<std::string>>& rec) {
  for (const auto& f : expected) {
    if (f.nullable) {
      const auto branch = avro_read_zigzag(file, at);
      if (!branch) {
        return std::unexpected(Error{ErrorClass::decode, "truncated Avro union branch"});
      }
      if (*branch == 0) {
        rec.emplace_back(std::nullopt);
        continue;
      }
    }
    switch (f.type) {
      case AvroType::boolean: {
        if (at >= file.size()) {
          return std::unexpected(Error{ErrorClass::decode, "truncated Avro boolean"});
        }
        rec.emplace_back(file[at++] != 0 ? "true" : "false");
        break;
      }
      case AvroType::int32:
      case AvroType::int64: {
        const auto v = avro_read_zigzag(file, at);
        if (!v) return std::unexpected(Error{ErrorClass::decode, "truncated Avro integer"});
        rec.emplace_back(std::to_string(*v));
        break;
      }
      case AvroType::float32:
      case AvroType::float64: {
        const std::size_t width = f.type == AvroType::float32 ? 4 : 8;
        if (at + width > file.size()) {
          return std::unexpected(Error{ErrorClass::decode, "truncated Avro float"});
        }
        // Kept as raw bytes: nothing that reads a manifest list needs the value, and
        // rendering a float would invent a precision decision.
        rec.emplace_back(std::string(file.substr(at, width)));
        at += width;
        break;
      }
      case AvroType::bytes:
      case AvroType::string: {
        auto v = read_bytes_field(file, at);
        if (!v) return std::unexpected(Error{ErrorClass::decode, "truncated Avro string"});
        rec.emplace_back(std::move(*v));
        break;
      }
      case AvroType::encoded: {
        if (f.nested.empty()) {
          return std::unexpected(Error{
              ErrorClass::decode,
              "field '" + f.name +
                  "' is a nested type and declares no sub-fields; this reader will not skip a "
                  "value whose length it cannot know, because that shifts every field after "
                  "it"});
        }
        if (auto ok = decode_fields(file, at, f.nested, rec); !ok) {
          return std::unexpected(ok.error());
        }
        break;
      }
      case AvroType::int_array: {
        auto v = read_int_array(file, at);
        if (!v) return std::unexpected(v.error());
        rec.emplace_back(std::move(*v));
        break;
      }
      case AvroType::int_bytes_map: {
        auto v = read_int_bytes_map(file, at);
        if (!v) return std::unexpected(v.error());
        rec.emplace_back(std::move(*v));
        break;
      }
      case AvroType::empty_record:
        // Zero bytes. Recorded as an empty value so the flat record's positions still line
        // up with the declared field list.
        rec.emplace_back(std::string());
        break;
    }
  }
  return {};
}

}  // namespace

std::expected<std::string, Error> AvroReader::schema_of(std::string_view file) {
  auto h = read_header(file);
  if (!h) return std::unexpected(h.error());
  return h->schema;
}

std::expected<std::vector<AvroReader::Record>, Error> AvroReader::read(
    std::string_view file, const std::vector<AvroField>& expected) {
  auto h = read_header(file);
  if (!h) return std::unexpected(h.error());

  // The file's own field names, IN ORDER and in the same number, checked against what the
  // caller expects. Avro is positional, so this is the only cheap guard against a file whose
  // fields moved — and it has to be order- and count-sensitive to be that guard at all. An
  // earlier version only asked whether each expected name appeared anywhere in the schema,
  // which a record carrying extra fields (every manifest Spark writes declares the optional
  // statistics) passes while decoding into values shifted by however many it added.
  {
    const auto names = top_level_field_names(h->schema);
    bool same = names.size() == expected.size();
    for (std::size_t i = 0; same && i < names.size(); ++i) same = names[i] == expected[i].name;
    if (!same) {
      std::string found;
      for (const auto& n : names) {
        if (!found.empty()) found += ", ";
        found += n;
      }
      std::string want;
      for (const auto& f : expected) {
        if (!want.empty()) want += ", ";
        want += f.name;
      }
      return std::unexpected(Error{
          ErrorClass::decode,
          "this Avro file's fields are [" + found + "] but this reader expects [" + want +
              "]. Avro is positional, so decoding it anyway would produce shifted values that "
              "read as real data rather than an error"});
    }
  }

  std::vector<Record> out;
  std::size_t at = h->body_offset;
  while (at < file.size()) {
    const auto count = avro_read_zigzag(file, at);
    if (!count) break;  // clean end of file
    const auto block_bytes = avro_read_zigzag(file, at);
    if (!block_bytes) {
      return std::unexpected(Error{ErrorClass::decode, "truncated Avro block header"});
    }
    for (std::int64_t r = 0; r < *count; ++r) {
      Record rec;
      if (auto ok = decode_fields(file, at, expected, rec); !ok) {
        return std::unexpected(ok.error());
      }
      out.push_back(std::move(rec));
    }
    // The sync marker after each block. Verified rather than skipped: a mismatch means the
    // block length was wrong and everything after it is garbage.
    if (at + 16 > file.size()) break;
    if (file.compare(at, 16, h->sync) != 0) {
      return std::unexpected(Error{ErrorClass::decode,
                                   "an Avro block is not followed by the file's sync marker, so "
                                   "its declared length was wrong"});
    }
    at += 16;
  }
  return out;
}

}  // namespace lb::format
