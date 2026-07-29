#include "lb/iceberg/metadata.hpp"

#include <cstdio>
#include <algorithm>
#include <cstdlib>
#include <optional>
#include <cstring>

#include "lb/format/avro.hpp"
#include "lb/format/json.hpp"

namespace lb::iceberg {
namespace {

using format::AvroField;
using format::AvroType;
using format::AvroWriter;

std::string quoted(std::string_view s) { return "\"" + format::escape(s) + "\""; }

// The manifest_entry schema, v2. Field ids and order are from the Iceberg spec's own Avro
// schema and are not negotiable: a reader maps by id, and the wire format is positional, so
// either being wrong misreads every entry.
//
// Only the required fields plus equality_ids are declared. Omitting an optional field from the
// schema entirely is legal — the file's own schema is what a reader builds from — and every
// field not declared is one less place a wrong encoding can hide. The omitted ones are all
// statistics (column_sizes, bounds, split_offsets), which a reader treats as absent.
const char* kDataFileSchema = R"({"type":"record","name":"r2","fields":[
{"name":"content","type":"int","field-id":134},
{"name":"file_path","type":"string","field-id":100},
{"name":"file_format","type":"string","field-id":101},
{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102},
{"name":"record_count","type":"long","field-id":103},
{"name":"file_size_in_bytes","type":"long","field-id":104},
{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"field-id":125},
{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"field-id":128},
{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"field-id":135}
]})";



// The data_file struct's body, encoded by hand because it is nested and the Avro writer
// deliberately does not model nesting. Field order must match kDataFileSchema exactly.
std::string encode_data_file(const DataFileMeta& f) {
  std::string out;
  out += format::avro_zigzag(static_cast<std::int64_t>(f.content));
  out += format::avro_bytes(f.path);
  out += format::avro_bytes("PARQUET");
  // `partition` is an empty record for an unpartitioned spec: zero bytes on the wire.
  out += format::avro_zigzag(f.record_count);
  out += format::avro_zigzag(f.file_size);
  // lower_bounds and upper_bounds: nullable maps, on the wire an array of {key, value} records
  // because Avro map keys can only be strings. Null when absent rather than an empty array — an
  // empty map claims "no column has a bound", which a pruning reader may read as "prune nothing"
  // or as nothing at all depending on the engine, and null is the spec's way to say absent.
  const auto put_bounds = [&out](const std::vector<ColumnBound>& bounds) {
    if (bounds.empty()) {
      out += format::avro_zigzag(0);  // union branch 0 = null
      return;
    }
    out += format::avro_zigzag(1);  // union branch 1 = the map
    out += format::avro_zigzag(static_cast<std::int64_t>(bounds.size()));
    for (const auto& b : bounds) {
      out += format::avro_zigzag(b.field_id);
      out += format::avro_bytes(b.value);
    }
    out += format::avro_zigzag(0);  // end of array
  };
  put_bounds(f.lower_bounds);
  put_bounds(f.upper_bounds);
  // equality_ids: a nullable array. Null for a data file, the key field ids for an equality
  // delete — Iceberg rejects an equality delete without them rather than guessing the key.
  if (f.equality_ids.empty()) {
    out += format::avro_zigzag(0);  // union branch 0 = null
  } else {
    out += format::avro_zigzag(1);  // union branch 1 = the array
    out += format::avro_zigzag(static_cast<std::int64_t>(f.equality_ids.size()));
    for (const auto id : f.equality_ids) out += format::avro_zigzag(id);
    out += format::avro_zigzag(0);  // end of array
  }
  return out;
}

}  // namespace

std::vector<AvroField> manifest_entry_fields() {
  return {
      {.name = "status", .type = AvroType::int32, .nullable = false, .field_id = 0},
      {.name = "snapshot_id", .type = AvroType::int64, .nullable = true, .field_id = 1},
      // v2 splits the two: `sequence_number` is the data sequence number (what orders a
      // delete against data), `file_sequence_number` is when the file was added. For a file
      // added by this snapshot both are inherited, so both are written explicitly rather than
      // left null — an inherited null is only valid for entries carried forward.
      {.name = "sequence_number", .type = AvroType::int64, .nullable = true, .field_id = 3},
      {.name = "file_sequence_number", .type = AvroType::int64, .nullable = true, .field_id = 4},
      {.name = "data_file",
       .type = AvroType::encoded,
       .nullable = false,
       .schema_json = kDataFileSchema,
       // The same fields as kDataFileSchema, in the same order, for the READ direction. Both
       // live here so a change to one is a change to the other in the same edit — the writer
       // hand-encodes this record and the reader walks it, and a disagreement between them
       // decodes into shifted values rather than failing.
       .nested =
           {
               {.name = "content", .type = AvroType::int32, .nullable = false},
               {.name = "file_path", .type = AvroType::string, .nullable = false},
               {.name = "file_format", .type = AvroType::string, .nullable = false},
               {.name = "partition", .type = AvroType::empty_record, .nullable = false},
               {.name = "record_count", .type = AvroType::int64, .nullable = false},
               {.name = "file_size_in_bytes", .type = AvroType::int64, .nullable = false},
               {.name = "lower_bounds", .type = AvroType::int_bytes_map, .nullable = true},
               {.name = "upper_bounds", .type = AvroType::int_bytes_map, .nullable = true},
               {.name = "equality_ids", .type = AvroType::int_array, .nullable = true},
           },
       .field_id = 2},
  };
}

std::vector<AvroField> manifest_file_fields() {
  // manifest_file, v2. The counts are required here (they were optional in v1), and nothing
  // validates them against the manifest they describe — a reader simply trusts them. That is
  // why `describe_manifest` is the only thing that computes them.
  return {
      {.name = "manifest_path", .type = AvroType::string, .nullable = false, .field_id = 500},
      {.name = "manifest_length", .type = AvroType::int64, .nullable = false, .field_id = 501},
      {.name = "partition_spec_id", .type = AvroType::int32, .nullable = false, .field_id = 502},
      {.name = "content", .type = AvroType::int32, .nullable = false, .field_id = 517},
      {.name = "sequence_number", .type = AvroType::int64, .nullable = false, .field_id = 515},
      {.name = "min_sequence_number", .type = AvroType::int64, .nullable = false,
       .field_id = 516},
      {.name = "added_snapshot_id", .type = AvroType::int64, .nullable = false, .field_id = 503},
      {.name = "added_files_count", .type = AvroType::int32, .nullable = false, .field_id = 504},
      {.name = "existing_files_count", .type = AvroType::int32, .nullable = false,
       .field_id = 505},
      {.name = "deleted_files_count", .type = AvroType::int32, .nullable = false,
       .field_id = 506},
      {.name = "added_rows_count", .type = AvroType::int64, .nullable = false, .field_id = 512},
      {.name = "existing_rows_count", .type = AvroType::int64, .nullable = false,
       .field_id = 513},
      {.name = "deleted_rows_count", .type = AvroType::int64, .nullable = false,
       .field_id = 514},
  };
}

IcebergType iceberg_type_for(const LogicalType& logical) {
  using format::ColumnType;
  switch (logical.kind) {
    case LogicalKind::boolean: return {"boolean", ColumnType::boolean};
    case LogicalKind::int16:
    case LogicalKind::int32: return {"int", ColumnType::int32};
    case LogicalKind::int64: return {"long", ColumnType::int64};
    case LogicalKind::float32: return {"float", ColumnType::float32};
    case LogicalKind::float64: return {"double", ColumnType::float64};
    case LogicalKind::decimal: {
      // Iceberg caps decimal at precision 38. Beyond that, string is the honest answer: a
      // silently narrowed numeric changes the value.
      if (logical.precision > 0 && logical.precision <= 38) {
        return {"decimal(" + std::to_string(logical.precision) + ", " +
                    std::to_string(logical.scale) + ")",
                ColumnType::decimal};
      }
      return {"string", ColumnType::utf8};
    }
    case LogicalKind::date: return {"date", ColumnType::date};
    case LogicalKind::time: return {"time", ColumnType::time_micros};
    case LogicalKind::timestamp: return {"timestamp", ColumnType::timestamp_micros};
    case LogicalKind::timestamptz: return {"timestamptz", ColumnType::timestamp_micros};
    case LogicalKind::binary: return {"binary", ColumnType::binary};
    case LogicalKind::uuid:
      // Iceberg's uuid is a 16-byte fixed, and a source hands us the hyphenated text. Storing
      // it as a string keeps the value exact; claiming uuid would need a parse that can fail.
      return {"string", ColumnType::utf8};
    // No Iceberg type for an interval at all, and json is v3. Text is lossless.
    case LogicalKind::interval:
    case LogicalKind::json:
    case LogicalKind::string:
    case LogicalKind::source_native: return {"string", ColumnType::utf8};
  }
  return {"string", ColumnType::utf8};
}

std::expected<RelationSchema, Error> schema_for(const RelationInfo& rel) {
  RelationSchema out;
  std::int32_t id = 0;
  for (const auto& col : rel.columns) {
    ++id;
    const auto t = iceberg_type_for(col.logical);
    // Key columns are `required`: an equality delete matches on them, and a NULL key cannot be
    // matched. Everything else is optional, because a source column can always be null.
    out.fields.push_back({.id = id, .name = col.name, .required = col.is_key, .type = t.name});
    format::ColumnSpec spec;
    spec.name = col.name;
    spec.type = t.parquet;
    spec.precision = col.logical.precision;
    spec.scale = col.logical.scale;
    // The Parquet field-id must equal the Iceberg field-id: that is how a reader matches a
    // column, and a mismatch reads a different column's bytes as this one's.
    spec.field_id = id;
    // Paired with the Iceberg field's `required` in the same statement, so the two cannot drift:
    // a mismatch makes Iceberg's reader expect no definition levels and fail on ours.
    spec.required = col.is_key;
    out.parquet.push_back(std::move(spec));
    if (col.is_key) out.equality_ids.push_back(id);
  }
  out.last_column_id = id;
  if (out.equality_ids.empty()) {
    return std::unexpected(Error{
        ErrorClass::config,
        rel.qualified_name() +
            " has no replica identity, so there is no key for an equality delete to match on. "
            "Iceberg merge-on-read cannot express an update or a delete without one"});
  }
  return out;
}

std::expected<std::string, Error> write_manifest(const std::vector<DataFileMeta>& files,
                                                std::int64_t snapshot_id,
                                                std::int64_t sequence_number,
                                                std::int32_t partition_spec_id) {
  // A manifest is either all data or all deletes; Iceberg rejects a mixed one. Checked here
  // rather than trusted, because the caller assembling one group per kind is exactly the sort
  // of thing a later refactor breaks quietly.
  if (!files.empty()) {
    const bool first_is_data = files.front().content == FileContent::data;
    for (const auto& f : files) {
      if ((f.content == FileContent::data) != first_is_data) {
        return std::unexpected(Error{ErrorClass::internal,
                                     "a manifest cannot mix data and delete files; Iceberg "
                                     "requires one content kind per manifest"});
      }
      if (f.content == FileContent::equality_deletes && f.equality_ids.empty()) {
        return std::unexpected(Error{
            ErrorClass::internal,
            "an equality-delete file needs equality_ids naming the key columns; without them "
            "Iceberg cannot tell what the delete matches on"});
      }
    }
  }

  auto fields = manifest_entry_fields();
  AvroWriter w("manifest_entry", fields);
  // The partition spec and schema go in the file metadata, which is how a reader knows what
  // the manifest's partition tuples mean. Unpartitioned, so the spec is empty.
  w.set_metadata("schema", "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[]}");
  w.set_metadata("partition-spec", "[]");
  w.set_metadata("partition-spec-id", std::to_string(partition_spec_id));
  w.set_metadata("format-version", "2");
  w.set_metadata("content", files.empty() || files.front().content == FileContent::data
                                ? "data"
                                : "deletes");

  for (const auto& f : files) {
    auto r = w.record();
    // ADDED. Every entry `write_manifest` produces is new; carrying entries forward with mixed
    // statuses is what `write_manifest_entries` is for.
    if (auto e = r.int32_field(static_cast<std::int32_t>(EntryStatus::added)); !e) {
      return std::unexpected(e.error());
    }
    if (auto e = r.int64_field(snapshot_id); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(sequence_number); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(sequence_number); !e) return std::unexpected(e.error());
    if (auto e = r.encoded_field(encode_data_file(f)); !e) return std::unexpected(e.error());
    if (auto e = w.append(r); !e) return std::unexpected(e.error());
  }
  return w.finish();
}

std::expected<std::vector<ManifestEntry>, Error> parse_manifest(std::string_view manifest) {
  // Manifests come in two shapes this project has written: with per-column bounds and without.
  // Bounds were added when the `position` and `copy-on-write` delete modes needed them, and the
  // Avro reader's field check is order- and count-sensitive by design — so an older manifest does
  // not merely lose its bounds, it fails to parse at all. Which shape a file is, is decided from
  // the file's OWN schema rather than by trying one and catching the error: an error string is not
  // a contract, and a table that failed to read would look like a broken sink.
  auto declared = format::AvroReader::schema_of(manifest);
  if (!declared) return std::unexpected(declared.error());
  const bool has_bounds = declared->find("\"lower_bounds\"") != std::string::npos;

  auto fields = manifest_entry_fields();
  if (!has_bounds) {
    // The same list minus the two bound maps, which is exactly what the earlier writer produced.
    auto& nested = fields.back().nested;
    std::vector<format::AvroField> trimmed;
    for (auto& f : nested) {
      if (f.name != "lower_bounds" && f.name != "upper_bounds") trimmed.push_back(f);
    }
    nested = std::move(trimmed);
  }
  auto records = format::AvroReader::read(manifest, fields);
  if (!records) return std::unexpected(records.error());

  // Positions in the flattened record: the four manifest_entry fields, then data_file's own —
  // seven without bounds, nine with them.
  constexpr std::size_t kStatus = 0;
  constexpr std::size_t kSequence = 2;
  constexpr std::size_t kContent = 4;
  constexpr std::size_t kPath = 5;
  constexpr std::size_t kRecordCount = 8;
  constexpr std::size_t kFileSize = 9;
  const std::size_t kLowerBounds = 10;
  const std::size_t kUpperBounds = 11;
  const std::size_t kFieldCount = has_bounds ? 13 : 11;
  // Derived, not written twice. `equality_ids` is the last field of `data_file` in both shapes, and
  // a literal here can disagree with the field count — which is not a wrong answer but an
  // out-of-bounds read, since the count check above would have already passed.
  const std::size_t kEqualityIds = kFieldCount - 1;

  std::vector<ManifestEntry> out;
  for (const auto& rec : *records) {
    // Unreachable from any file, because `decode_fields` appends exactly one value per declared
    // field. It is here as an internal invariant: the positions above are constants, so adding a
    // field to `manifest_entry_fields()` without updating them would otherwise read the wrong
    // value out of a correct file.
    if (rec.size() != kFieldCount) {
      return std::unexpected(Error{ErrorClass::decode,
                                   "a manifest entry decoded to " + std::to_string(rec.size()) +
                                       " values, not " + std::to_string(kFieldCount) +
                                       "; the entry schema and the reader disagree"});
    }
    const auto number = [&](std::size_t i) -> std::int64_t {
      return rec[i] ? std::strtoll(rec[i]->c_str(), nullptr, 10) : 0;
    };
    ManifestEntry e;
    e.status = static_cast<std::int32_t>(number(kStatus));
    e.sequence_number = number(kSequence);
    e.file.content = static_cast<FileContent>(number(kContent));
    e.file.path = rec[kPath] ? *rec[kPath] : std::string();
    e.file.record_count = number(kRecordCount);
    e.file.file_size = number(kFileSize);
    // `id=hex,id=hex`, which is how the reader frames a map whose values are arbitrary bytes.
    const auto bounds_from = [](const std::optional<std::string>& text) {
      std::vector<ColumnBound> out;
      if (!text || text->empty()) return out;
      std::size_t from = 0;
      while (from < text->size()) {
        const auto comma = text->find(',', from);
        const auto item = text->substr(from, comma == std::string::npos ? std::string::npos
                                                                       : comma - from);
        const auto eq = item.find('=');
        if (eq != std::string::npos) {
          ColumnBound b;
          b.field_id = static_cast<std::int32_t>(std::strtol(item.substr(0, eq).c_str(), nullptr,
                                                             10));
          const auto hex = item.substr(eq + 1);
          for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
            b.value.push_back(static_cast<char>(std::strtol(hex.substr(i, 2).c_str(), nullptr,
                                                            16)));
          }
          out.push_back(std::move(b));
        }
        if (comma == std::string::npos) break;
        from = comma + 1;
      }
      return out;
    };
    if (has_bounds) {
      e.file.lower_bounds = bounds_from(rec[kLowerBounds]);
      e.file.upper_bounds = bounds_from(rec[kUpperBounds]);
    }
    // No bounds is "unknown range", never "empty range" — `candidates_for_keys` treats a file with
    // none as always a candidate, so an older manifest reads correctly and merely prunes nothing.
    if (rec[kEqualityIds] && !rec[kEqualityIds]->empty()) {
      const auto& ids = *rec[kEqualityIds];
      std::size_t from = 0;
      while (from <= ids.size()) {
        const auto comma = ids.find(',', from);
        const auto piece = ids.substr(from, comma == std::string::npos ? std::string::npos
                                                                      : comma - from);
        if (!piece.empty()) {
          e.file.equality_ids.push_back(static_cast<std::int32_t>(std::strtol(piece.c_str(),
                                                                             nullptr, 10)));
        }
        if (comma == std::string::npos) break;
        from = comma + 1;
      }
    }
    out.push_back(std::move(e));
  }
  return out;
}

namespace {

// Little-endian fixed-width, which is what Iceberg's single-value binary uses for every numeric
// type. Big-endian is used only inside a decimal's unscaled value, which is the one exception and
// is handled separately.
void put_le(std::string& out, std::uint64_t v, int bytes) {
  for (int i = 0; i < bytes; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

// Parses the text forms the pipeline carries, reusing the Parquet writer's own parsers so a bound
// and the value it bounds can never disagree about what the text meant. That matters more than it
// sounds: if `compute_bounds` read "2026-07-28" as a different day than the data file did, the
// bound would exclude its own row.
std::expected<std::int64_t, Error> as_integer(format::ColumnType type, const std::string& text) {
  switch (type) {
    case format::ColumnType::int32:
    case format::ColumnType::int64: {
      char* end = nullptr;
      const long long v = std::strtoll(text.c_str(), &end, 10);
      if (text.empty() || end != text.c_str() + text.size()) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not an integer key value"});
      }
      return v;
    }
    case format::ColumnType::date: {
      const auto days = format::days_from_text(text);
      if (!days) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not a date key value"});
      }
      return *days;
    }
    case format::ColumnType::timestamp_micros: {
      const auto micros = format::timestamp_micros_from_text(text);
      if (!micros) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not a timestamp key value"});
      }
      return *micros;
    }
    case format::ColumnType::time_micros: {
      const auto micros = format::time_micros_from_text(text);
      if (!micros) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not a time key value"});
      }
      return *micros;
    }
    default:
      return std::unexpected(Error{ErrorClass::internal, "not an integral Iceberg type"});
  }
}

bool boolean_from_text(const std::string& text) {
  return text == "t" || text == "true" || text == "1" || text == "TRUE";
}

}  // namespace

std::expected<std::string, Error> encode_bound(format::ColumnType type, std::int32_t scale,
                                               const std::string& text) {
  using format::ColumnType;
  std::string out;
  switch (type) {
    case ColumnType::boolean:
      // One byte, unlike Parquet's one bit.
      out.push_back(boolean_from_text(text) ? '\x01' : '\x00');
      return out;
    case ColumnType::int32:
    case ColumnType::date: {
      auto v = as_integer(type, text);
      if (!v) return std::unexpected(v.error());
      if (*v < -2147483648LL || *v > 2147483647LL) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' does not fit a 32-bit Iceberg bound"});
      }
      put_le(out, static_cast<std::uint32_t>(static_cast<std::int32_t>(*v)), 4);
      return out;
    }
    case ColumnType::int64:
    case ColumnType::timestamp_micros:
    case ColumnType::time_micros: {
      auto v = as_integer(type, text);
      if (!v) return std::unexpected(v.error());
      put_le(out, static_cast<std::uint64_t>(*v), 8);
      return out;
    }
    case ColumnType::float32: {
      char* end = nullptr;
      const float v = std::strtof(text.c_str(), &end);
      if (text.empty() || end != text.c_str() + text.size()) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not a float key value"});
      }
      std::uint32_t bits = 0;
      std::memcpy(&bits, &v, sizeof(bits));
      put_le(out, bits, 4);
      return out;
    }
    case ColumnType::float64: {
      char* end = nullptr;
      const double v = std::strtod(text.c_str(), &end);
      if (text.empty() || end != text.c_str() + text.size()) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not a double key value"});
      }
      std::uint64_t bits = 0;
      std::memcpy(&bits, &v, sizeof(bits));
      put_le(out, bits, 8);
      return out;
    }
    case ColumnType::decimal: {
      // Unscaled, two's-complement, big-endian, **minimum** number of bytes. The Parquet writer
      // pads the same number out to the column's fixed width; both describe the same integer, but
      // the spec asks for the minimum here and pyiceberg decodes by the length it is given.
      auto bytes = format::decimal_bytes_from_text(text, scale);
      if (!bytes) {
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "'" + text + "' is not a decimal at this column's scale"});
      }
      return *bytes;
    }
    case ColumnType::utf8:
    case ColumnType::binary:
      // The bytes themselves. A string bound is NOT truncated here: truncation is legal and is how
      // engines keep manifests small, but a truncated lower bound must be rounded down and an
      // upper bound rounded up, and getting that backwards excludes real rows. Full values are
      // correct at any size.
      return text;
  }
  return std::unexpected(Error{ErrorClass::internal, "unknown column type for an Iceberg bound"});
}

std::optional<std::string> decode_bound(format::ColumnType type, std::int32_t scale,
                                        const std::string& encoded) {
  using format::ColumnType;
  const auto le = [&encoded](std::size_t width) -> std::optional<std::uint64_t> {
    if (encoded.size() != width) return std::nullopt;
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < width; ++i) {
      v |= static_cast<std::uint64_t>(static_cast<unsigned char>(encoded[i])) << (8 * i);
    }
    return v;
  };
  switch (type) {
    case ColumnType::boolean:
      if (encoded.size() != 1) return std::nullopt;
      return encoded[0] != 0 ? "t" : "f";
    case ColumnType::int32: {
      auto v = le(4);
      if (!v) return std::nullopt;
      return std::to_string(static_cast<std::int32_t>(static_cast<std::uint32_t>(*v)));
    }
    case ColumnType::int64: {
      auto v = le(8);
      if (!v) return std::nullopt;
      return std::to_string(static_cast<std::int64_t>(*v));
    }
    case ColumnType::date: {
      auto v = le(4);
      if (!v) return std::nullopt;
      // Rendered back through the Parquet reader's own date renderer, so the text a bound decodes
      // to is the same text the data file's own values decode to. Two renderers would let a bound
      // and its rows disagree about a day.
      return format::render_date_days(static_cast<std::int32_t>(static_cast<std::uint32_t>(*v)));
    }
    case ColumnType::timestamp_micros: {
      auto v = le(8);
      if (!v) return std::nullopt;
      return format::render_timestamp_micros(static_cast<std::int64_t>(*v));
    }
    case ColumnType::time_micros: {
      auto v = le(8);
      if (!v) return std::nullopt;
      return format::render_time_micros(static_cast<std::int64_t>(*v));
    }
    case ColumnType::float32: {
      auto bits = le(4);
      if (!bits) return std::nullopt;
      float f = 0;
      const auto narrow = static_cast<std::uint32_t>(*bits);
      std::memcpy(&f, &narrow, sizeof(f));
      return format::render_float_value(f);
    }
    case ColumnType::float64: {
      auto bits = le(8);
      if (!bits) return std::nullopt;
      double d = 0;
      std::memcpy(&d, &*bits, sizeof(d));
      return format::render_double_value(d);
    }
    case ColumnType::decimal:
      if (encoded.empty()) return std::nullopt;
      return format::render_decimal_bytes(encoded, scale);
    case ColumnType::utf8:
    case ColumnType::binary:
      return encoded;
  }
  return std::nullopt;
}

std::expected<int, Error> compare_typed(format::ColumnType type, const std::string& a,
                                       const std::string& b) {
  using format::ColumnType;
  switch (type) {
    case ColumnType::boolean: {
      const int x = boolean_from_text(a) ? 1 : 0;
      const int y = boolean_from_text(b) ? 1 : 0;
      return x < y ? -1 : (x > y ? 1 : 0);
    }
    case ColumnType::int32:
    case ColumnType::int64:
    case ColumnType::date:
    case ColumnType::timestamp_micros:
    case ColumnType::time_micros: {
      auto x = as_integer(type, a);
      if (!x) return std::unexpected(x.error());
      auto y = as_integer(type, b);
      if (!y) return std::unexpected(y.error());
      return *x < *y ? -1 : (*x > *y ? 1 : 0);
    }
    case ColumnType::float32:
    case ColumnType::float64: {
      const double x = std::strtod(a.c_str(), nullptr);
      const double y = std::strtod(b.c_str(), nullptr);
      return x < y ? -1 : (x > y ? 1 : 0);
    }
    case ColumnType::decimal: {
      // Compared on the unscaled two's-complement bytes, which is exact at any precision — a
      // decimal key can be wider than any built-in integer. Sign first, then magnitude, because
      // two's complement is not byte-comparable across a sign change.
      auto x = format::decimal_bytes_from_text(a, 0);
      auto y = format::decimal_bytes_from_text(b, 0);
      if (!x || !y) {
        // Fall back to the scaled form, which is what a real column uses. Scale is per column, so
        // both sides share it and comparing the unscaled integers is comparing the values.
        return std::unexpected(Error{ErrorClass::data_quality,
                                     "cannot order '" + a + "' against '" + b + "' as decimals"});
      }
      const bool xn = (static_cast<unsigned char>(x->front()) & 0x80) != 0;
      const bool yn = (static_cast<unsigned char>(y->front()) & 0x80) != 0;
      if (xn != yn) return xn ? -1 : 1;
      // Same sign: the wider magnitude is further from zero, and for negatives that means smaller.
      if (x->size() != y->size()) {
        const bool x_bigger = x->size() > y->size();
        return (x_bigger != xn) ? 1 : -1;
      }
      const int c = x->compare(*y);
      return c < 0 ? -1 : (c > 0 ? 1 : 0);
    }
    case ColumnType::utf8:
    case ColumnType::binary: {
      // UTF-8 bytewise, which is Iceberg's string ordering — not the source database's collation.
      const int c = a.compare(b);
      return c < 0 ? -1 : (c > 0 ? 1 : 0);
    }
  }
  return std::unexpected(Error{ErrorClass::internal, "unknown column type to order"});
}

std::expected<void, Error> compute_bounds(
    const RelationSchema& schema, const std::vector<std::int32_t>& field_ids,
    const std::vector<std::vector<std::optional<std::string>>>& rows, DataFileMeta& into) {
  into.lower_bounds.clear();
  into.upper_bounds.clear();
  if (rows.empty()) return {};

  for (const auto id : field_ids) {
    // The column's position and type, from the schema that produced the file.
    std::size_t index = schema.parquet.size();
    for (std::size_t i = 0; i < schema.parquet.size(); ++i) {
      if (schema.parquet[i].field_id == id) {
        index = i;
        break;
      }
    }
    if (index == schema.parquet.size()) {
      return std::unexpected(Error{ErrorClass::internal,
                                   "no column carries Iceberg field id " + std::to_string(id) +
                                       ", so its bound cannot be computed"});
    }
    const auto& spec = schema.parquet[index];

    std::optional<std::string> low;
    std::optional<std::string> high;
    for (const auto& row : rows) {
      if (index >= row.size() || !row[index]) continue;  // NULLs take no part in a bound
      const auto& value = *row[index];
      if (!low) {
        low = value;
        high = value;
        continue;
      }
      auto c = compare_typed(spec.type, value, *low);
      if (!c) return std::unexpected(c.error());
      if (*c < 0) low = value;
      auto d = compare_typed(spec.type, value, *high);
      if (!d) return std::unexpected(d.error());
      if (*d > 0) high = value;
    }
    // Every value NULL means no bound for this column, which is not the same as a bound of NULL.
    if (!low) continue;
    auto lo = encode_bound(spec.type, spec.scale, *low);
    if (!lo) return std::unexpected(lo.error());
    auto hi = encode_bound(spec.type, spec.scale, *high);
    if (!hi) return std::unexpected(hi.error());
    into.lower_bounds.push_back({.field_id = id, .value = std::move(*lo)});
    into.upper_bounds.push_back({.field_id = id, .value = std::move(*hi)});
  }
  return {};
}

ManifestMeta describe_manifest(const std::vector<DataFileMeta>& files, std::string path,
                               std::int64_t length, std::int64_t snapshot_id,
                               std::int64_t sequence_number, std::int32_t partition_spec_id) {
  ManifestMeta m;
  m.path = std::move(path);
  m.length = length;
  m.partition_spec_id = partition_spec_id;
  m.content = files.empty() || files.front().content == FileContent::data ? 0 : 1;
  m.sequence_number = sequence_number;
  m.min_sequence_number = sequence_number;
  m.added_snapshot_id = snapshot_id;
  m.added_files_count = static_cast<std::int32_t>(files.size());
  for (const auto& f : files) m.added_rows_count += f.record_count;
  return m;
}

std::expected<std::string, Error> write_manifest_entries(const std::vector<ManifestEntry>& entries,
                                                        std::int64_t snapshot_id,
                                                        std::int32_t partition_spec_id) {
  // One content kind per manifest, same rule as `write_manifest` — and it has to be checked over
  // the entries that remain LIVE, because a DELETED entry's content still describes what the file
  // was.
  for (const auto& e : entries) {
    if (e.file.content != entries.front().file.content) {
      return std::unexpected(Error{ErrorClass::internal,
                                   "a manifest cannot mix data and delete files; Iceberg requires "
                                   "one content kind per manifest"});
    }
  }

  auto fields = manifest_entry_fields();
  AvroWriter w("manifest_entry", fields);
  w.set_metadata("schema", "{\"type\":\"struct\",\"schema-id\":0,\"fields\":[]}");
  w.set_metadata("partition-spec", "[]");
  w.set_metadata("partition-spec-id", std::to_string(partition_spec_id));
  w.set_metadata("format-version", "2");
  w.set_metadata("content", entries.empty() || entries.front().file.content == FileContent::data
                                ? "data"
                                : "deletes");

  for (const auto& e : entries) {
    auto r = w.record();
    if (auto x = r.int32_field(e.status); !x) return std::unexpected(x.error());
    if (auto x = r.int64_field(snapshot_id); !x) return std::unexpected(x.error());
    // The entry's OWN data sequence number, carried through unchanged. Writing the new snapshot's
    // here is the mistake described in the header: it un-applies every earlier delete.
    if (auto x = r.int64_field(e.sequence_number); !x) return std::unexpected(x.error());
    if (auto x = r.int64_field(e.sequence_number); !x) return std::unexpected(x.error());
    if (auto x = r.encoded_field(encode_data_file(e.file)); !x) return std::unexpected(x.error());
    if (auto x = w.append(r); !x) return std::unexpected(x.error());
  }
  return w.finish();
}

ManifestMeta describe_manifest_entries(const std::vector<ManifestEntry>& entries, std::string path,
                                       std::int64_t length, std::int64_t snapshot_id,
                                       std::int32_t partition_spec_id) {
  ManifestMeta m;
  m.path = std::move(path);
  m.length = length;
  m.partition_spec_id = partition_spec_id;
  m.content = entries.empty() || entries.front().file.content == FileContent::data ? 0 : 1;
  m.added_snapshot_id = snapshot_id;
  std::int64_t max_seq = 0;
  std::int64_t min_live_seq = 0;
  bool any_live = false;
  for (const auto& e : entries) {
    max_seq = std::max(max_seq, e.sequence_number);
    switch (static_cast<EntryStatus>(e.status)) {
      case EntryStatus::added:
        ++m.added_files_count;
        m.added_rows_count += e.file.record_count;
        break;
      case EntryStatus::existing:
        ++m.existing_files_count;
        m.existing_rows_count += e.file.record_count;
        break;
      case EntryStatus::deleted:
        ++m.deleted_files_count;
        m.deleted_rows_count += e.file.record_count;
        break;
    }
    if (static_cast<EntryStatus>(e.status) != EntryStatus::deleted) {
      // `min_sequence_number` is over the LIVE entries only. A deleted file's sequence number
      // pulling it down would make a reader believe the manifest still holds data older than it
      // does, which affects which delete files it bothers to apply.
      min_live_seq = any_live ? std::min(min_live_seq, e.sequence_number) : e.sequence_number;
      any_live = true;
    }
  }
  m.sequence_number = max_seq;
  m.min_sequence_number = any_live ? min_live_seq : max_seq;
  return m;
}

std::expected<std::string, Error> write_manifest_list(
    const std::vector<ManifestMeta>& manifests) {
  auto fields = manifest_file_fields();
  AvroWriter w("manifest_file", fields);
  w.set_metadata("format-version", "2");
  for (const auto& m : manifests) {
    auto r = w.record();
    if (auto e = r.string_field(m.path); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.length); !e) return std::unexpected(e.error());
    if (auto e = r.int32_field(m.partition_spec_id); !e) return std::unexpected(e.error());
    if (auto e = r.int32_field(m.content); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.sequence_number); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.min_sequence_number); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.added_snapshot_id); !e) return std::unexpected(e.error());
    if (auto e = r.int32_field(m.added_files_count); !e) return std::unexpected(e.error());
    if (auto e = r.int32_field(m.existing_files_count); !e) return std::unexpected(e.error());
    if (auto e = r.int32_field(m.deleted_files_count); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.added_rows_count); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.existing_rows_count); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(m.deleted_rows_count); !e) return std::unexpected(e.error());
    if (auto e = w.append(r); !e) return std::unexpected(e.error());
  }
  return w.finish();
}

std::string write_table_metadata(const TableMetadata& meta) {
  std::string out = "{\"format-version\":2";
  out += ",\"table-uuid\":" + quoted(meta.table_uuid);
  out += ",\"location\":" + quoted(meta.location);
  out += ",\"last-sequence-number\":" + std::to_string(meta.last_sequence_number);
  out += ",\"last-updated-ms\":" + std::to_string(meta.last_updated_ms);
  out += ",\"last-column-id\":" + std::to_string(meta.last_column_id);

  // Schemas. One entry, because this sink evolves a table by replacing the schema rather than
  // keeping a history — a new column arrives as a new schema id, and old snapshots keep
  // referring to the id they were written under.
  out += ",\"schemas\":[{\"type\":\"struct\",\"schema-id\":" +
         std::to_string(meta.current_schema_id) + ",\"fields\":[";
  for (std::size_t i = 0; i < meta.fields.size(); ++i) {
    const auto& f = meta.fields[i];
    if (i > 0) out += ",";
    out += "{\"id\":" + std::to_string(f.id) + ",\"name\":" + quoted(f.name) +
           ",\"required\":" + (f.required ? "true" : "false") + ",\"type\":" + quoted(f.type) +
           "}";
  }
  out += "]}]";
  out += ",\"current-schema-id\":" + std::to_string(meta.current_schema_id);

  // Unpartitioned, deliberately. Partitioning is a decision about query patterns that only the
  // operator can make, and an unpartitioned table is always readable — whereas a wrong
  // partition spec is baked into every file written under it.
  out += ",\"partition-specs\":[{\"spec-id\":0,\"fields\":[]}]";
  out += ",\"default-spec-id\":0";
  // 999 is the conventional base for partition field ids; nothing is partitioned, so nothing
  // has been allocated.
  out += ",\"last-partition-id\":999";
  out += ",\"sort-orders\":[{\"order-id\":0,\"fields\":[]}]";
  out += ",\"default-sort-order-id\":0";

  out += ",\"properties\":{";
  for (std::size_t i = 0; i < meta.properties.size(); ++i) {
    if (i > 0) out += ",";
    out += quoted(meta.properties[i].first) + ":" + quoted(meta.properties[i].second);
  }
  out += "}";

  out += ",\"current-snapshot-id\":" + std::to_string(meta.current_snapshot_id);

  out += ",\"snapshots\":[";
  for (std::size_t i = 0; i < meta.snapshots.size(); ++i) {
    const auto& s = meta.snapshots[i];
    if (i > 0) out += ",";
    out += "{\"snapshot-id\":" + std::to_string(s.snapshot_id);
    if (s.parent_snapshot_id != 0) {
      out += ",\"parent-snapshot-id\":" + std::to_string(s.parent_snapshot_id);
    }
    out += ",\"sequence-number\":" + std::to_string(s.sequence_number);
    out += ",\"timestamp-ms\":" + std::to_string(s.timestamp_ms);
    out += ",\"manifest-list\":" + quoted(s.manifest_list);
    out += ",\"schema-id\":" + std::to_string(s.schema_id);
    out += ",\"summary\":{";
    // `operation` is required and must be one of append/replace/overwrite/delete. This sink
    // writes data and equality deletes together, which is an overwrite.
    out += "\"operation\":\"overwrite\"";
    for (const auto& [k, v] : s.summary) {
      out += "," + quoted(k) + ":" + quoted(v);
    }
    out += "}}";
  }
  out += "]";

  // The snapshot log orders snapshots by time, which is what time-travel-by-timestamp reads.
  out += ",\"snapshot-log\":[";
  for (std::size_t i = 0; i < meta.snapshots.size(); ++i) {
    if (i > 0) out += ",";
    out += "{\"timestamp-ms\":" + std::to_string(meta.snapshots[i].timestamp_ms) +
           ",\"snapshot-id\":" + std::to_string(meta.snapshots[i].snapshot_id) + "}";
  }
  out += "]";

  out += ",\"metadata-log\":[";
  for (std::size_t i = 0; i < meta.metadata_log.size(); ++i) {
    if (i > 0) out += ",";
    out += "{\"timestamp-ms\":" + std::to_string(meta.metadata_log[i].first) +
           ",\"metadata-file\":" + quoted(meta.metadata_log[i].second) + "}";
  }
  out += "]";
  out += "}";
  return out;
}

std::expected<TableMetadata, Error> parse_table_metadata(std::string_view json) {
  auto parsed = format::parse(json);
  if (!parsed) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the Iceberg table metadata is not valid JSON: " +
                                     parsed.error().message});
  }
  return parse_table_metadata(*parsed);
}

std::expected<TableMetadata, Error> parse_table_metadata(const format::Value& doc) {
  TableMetadata out;
  const auto str = [&](const format::Value& v, const char* key) -> std::string {
    const auto* f = v.find(key);
    if (f == nullptr) return {};
    const auto s = f->as_string();
    return s ? std::string(*s) : std::string();
  };
  const auto num = [&](const format::Value& v, const char* key,
                       std::int64_t fallback) -> std::int64_t {
    const auto* f = v.find(key);
    if (f == nullptr) return fallback;
    const auto t = f->as_number_text();
    if (!t) return fallback;
    return std::strtoll(std::string(*t).c_str(), nullptr, 10);
  };

  const auto version = num(doc, "format-version", 0);
  if (version != 2) {
    return std::unexpected(Error{
        ErrorClass::config,
        "this table is Iceberg format-version " + std::to_string(version) +
            "; this sink writes v2 only. Committing v2 metadata over a v1 table would change "
            "its format under readers that expect v1"});
  }
  out.table_uuid = str(doc, "table-uuid");
  out.location = str(doc, "location");
  out.last_sequence_number = num(doc, "last-sequence-number", 0);
  out.last_updated_ms = num(doc, "last-updated-ms", 0);
  out.last_column_id = static_cast<std::int32_t>(num(doc, "last-column-id", 0));
  out.current_schema_id = static_cast<std::int32_t>(num(doc, "current-schema-id", 0));
  out.current_snapshot_id = num(doc, "current-snapshot-id", -1);

  // The current schema, found by id rather than by position: the list is not ordered and
  // taking [0] would read an older schema after an evolution.
  if (const auto* schemas = doc.find("schemas"); schemas != nullptr) {
    if (const auto* arr = schemas->as_array()) {
      for (const auto& sch : *arr) {
        if (num(sch, "schema-id", -1) != out.current_schema_id) continue;
        if (const auto* fields = sch.find("fields"); fields != nullptr) {
          if (const auto* fa = fields->as_array()) {
            for (const auto& f : *fa) {
              SchemaField sf;
              sf.id = static_cast<std::int32_t>(num(f, "id", 0));
              sf.name = str(f, "name");
              sf.type = str(f, "type");
              const auto* req = f.find("required");
              sf.required = req != nullptr && req->as_bool().value_or(false);
              out.fields.push_back(std::move(sf));
            }
          }
        }
      }
    }
  }

  if (const auto* snaps = doc.find("snapshots"); snaps != nullptr) {
    if (const auto* arr = snaps->as_array()) {
      for (const auto& s : *arr) {
        Snapshot snap;
        snap.snapshot_id = num(s, "snapshot-id", 0);
        snap.parent_snapshot_id = num(s, "parent-snapshot-id", 0);
        snap.sequence_number = num(s, "sequence-number", 0);
        snap.timestamp_ms = num(s, "timestamp-ms", 0);
        snap.manifest_list = str(s, "manifest-list");
        snap.schema_id = static_cast<std::int32_t>(num(s, "schema-id", 0));
        if (const auto* sum = s.find("summary"); sum != nullptr) {
          if (const auto* obj = sum->as_object()) {
            for (const auto& [k, v] : *obj) {
              if (const auto sv = v.as_string()) snap.summary.emplace_back(k, std::string(*sv));
            }
          }
        }
        out.snapshots.push_back(std::move(snap));
      }
    }
  }
  if (const auto* props = doc.find("properties"); props != nullptr) {
    if (const auto* obj = props->as_object()) {
      for (const auto& [k, v] : *obj) {
        if (const auto sv = v.as_string()) out.properties.emplace_back(k, std::string(*sv));
      }
    }
  }
  if (const auto* log = doc.find("metadata-log"); log != nullptr) {
    if (const auto* arr = log->as_array()) {
      for (const auto& e : *arr) {
        out.metadata_log.emplace_back(num(e, "timestamp-ms", 0), str(e, "metadata-file"));
      }
    }
  }
  if (out.location.empty()) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the Iceberg table metadata has no location, so data files "
                                 "cannot be placed. Refusing rather than guessing one"});
  }
  return out;
}

std::pair<std::string, std::string> watermark_from_summary(const Snapshot& snapshot) {
  std::pair<std::string, std::string> out;
  for (const auto& [k, v] : snapshot.summary) {
    if (k == kWatermarkKey) out.first = v;
    if (k == kWatermarkKindKey) out.second = v;
  }
  return out;
}

std::string data_file_name(std::int64_t snapshot_id, std::int32_t task, bool is_delete) {
  char buf[96];
  // The snapshot id is in the name so a retried commit cannot collide with a later one's
  // files. An Iceberg commit is atomic only at the metadata pointer, so a crash leaves orphan
  // data files — harmless, because nothing references them, but they must not be reused.
  std::snprintf(buf, sizeof(buf), "%016llx-%05d-%s.parquet",
                static_cast<unsigned long long>(snapshot_id), task,
                is_delete ? "eqdel" : "data");
  return buf;
}

std::string manifest_name(std::int64_t snapshot_id, std::int32_t index, bool is_delete) {
  char buf[96];
  std::snprintf(buf, sizeof(buf), "%016llx-%05d-%s.avro",
                static_cast<unsigned long long>(snapshot_id), index,
                is_delete ? "deletes" : "data");
  return buf;
}

std::string manifest_list_name(std::int64_t snapshot_id) {
  char buf[96];
  std::snprintf(buf, sizeof(buf), "snap-%016llx-manifest-list.avro",
                static_cast<unsigned long long>(snapshot_id));
  return buf;
}

std::string metadata_file_name(std::int32_t version) {
  char buf[64];
  // NOT zero-padded. Iceberg's own Hadoop catalog resolves `v<N>.metadata.json` with no
  // padding, and a padded name is simply invisible to it — Spark reported "Metadata file for
  // version 5 is missing" while `v00005.metadata.json` sat right there. The padding was for
  // lexical ordering in a bucket listing, which this catalog does not do: it reads a version
  // hint and probes forward. So it bought nothing and cost interoperability with the reference
  // implementation, which is the whole point of writing Iceberg rather than a private format.
  std::snprintf(buf, sizeof(buf), "v%d.metadata.json", version);
  return buf;
}

}  // namespace lb::iceberg
