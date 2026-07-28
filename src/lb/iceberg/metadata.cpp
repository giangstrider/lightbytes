#include "lb/iceberg/metadata.hpp"

#include <cstdio>
#include <cstdlib>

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
{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"field-id":135}
]})";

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
    // status 1 = ADDED. Every entry in a manifest this sink writes is new; carrying entries
    // forward is a compaction concern and is not done here.
    if (auto e = r.int32_field(1); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(snapshot_id); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(sequence_number); !e) return std::unexpected(e.error());
    if (auto e = r.int64_field(sequence_number); !e) return std::unexpected(e.error());
    if (auto e = r.encoded_field(encode_data_file(f)); !e) return std::unexpected(e.error());
    if (auto e = w.append(r); !e) return std::unexpected(e.error());
  }
  return w.finish();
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
  // Zero-padded so a listing is in version order, which is what a filesystem-style catalog
  // needs to find the newest without a pointer file.
  std::snprintf(buf, sizeof(buf), "v%05d.metadata.json", version);
  return buf;
}

}  // namespace lb::iceberg
