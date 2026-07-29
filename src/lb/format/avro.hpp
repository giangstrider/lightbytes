#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"

namespace lb::format {

// Minimal Avro Object Container File writer.
//
// This exists for exactly one reason: Iceberg's manifests and manifest lists are Avro, and
// there is no way to write an Iceberg table without writing Avro. Nothing else in the
// project needs it, so the scope is drawn tightly around what a manifest is — and no wider,
// because every extra branch in a binary encoder is somewhere a silent corruption can hide.
//
// What is supported: a flat record schema of primitive fields, each optionally nullable as
// Avro's idiomatic `["null", T]` union, and a single block.
//
// **The null codec only, deliberately.** Avro's other codecs are deflate and snappy, and
// neither is worth a new link-time dependency here: a manifest holds one record per data
// file, so it is kilobytes, and compressing it saves nothing measurable while adding zlib to
// the six duplicated dependency lists and the static-musl build. Iceberg reads a null-codec
// manifest exactly as happily.
//
// What is NOT: nested records, arrays, maps, enums, fixed, recursive schemas, or schema
// resolution. Iceberg's manifest schemas do use nested records and maps — those are handled
// by writing the nested value as an already-encoded blob (`field_encoded`), so this writer
// never needs to understand them, and the layer that does keeps its structure in one place.
//
// Encoding notes worth having here rather than discovering twice:
//   * Integers are zigzag varint. Avro has no fixed-width integers at all, so a `long`
//     field's on-wire size depends on its value — which means you cannot patch a length in
//     afterwards, and every length has to be known before it is written.
//   * A union is encoded as the zigzag index of the branch, then the branch's value. For
//     `["null", T]` that is 0 for null and 1 for present. Getting the index backwards
//     produces a file that decodes into plausible garbage rather than failing.
//   * Blocks carry a count and a byte length, then the sync marker. The sync marker must be
//     the same 16 bytes in the header and after every block.
//
// Output is verified differentially against Python's `fastavro`, which is an independent
// implementation, rather than against my own idea of the bytes.

// The primitive Avro types a manifest field can have.
enum class AvroType : std::uint8_t {
  boolean,
  int32,   // Avro "int"
  int64,   // Avro "long"
  float32,
  float64,
  bytes,
  string,
  // An already-encoded value, written through verbatim. The schema JSON for it is supplied
  // by the caller. This is how nested records, arrays and maps are handled without teaching
  // this writer their structure.
  //
  // On the READ side an `encoded` field may instead declare `nested`, and then the reader walks
  // the sub-fields itself. Both directions are needed for a manifest: the writer hand-encodes
  // `data_file` because it is nested, and something has to read that back.
  encoded,
  // Reader-only. An Avro array of ints — zero or more blocks of a count then that many values,
  // terminated by a zero count. Returned as a comma-joined string. It exists because
  // `data_file.equality_ids` is one and it sits in the middle of the record, so it cannot be
  // left undecoded without shifting everything after it.
  int_array,
  // Reader-only. Iceberg's `map<int, bytes>` — which Avro cannot express directly, because Avro
  // map keys are always strings, so the spec encodes it as an ARRAY of {key, value} records
  // carrying `"logicalType":"map"`. Returned as `id=hex,id=hex`: the values are binary, and hex
  // is the only framing that cannot collide with them.
  int_bytes_map,
  // Reader-only. A record with no fields: zero bytes on the wire. `data_file.partition` is one
  // under an unpartitioned spec, and "consumes nothing" has to be stated rather than assumed —
  // a reader that skipped a byte for it would shift the rest of the record.
  empty_record,
};

struct AvroField {
  std::string name;
  AvroType type = AvroType::string;
  bool nullable = false;
  // For `encoded`: the JSON schema of this field, e.g. R"({"type":"array","items":"long"})".
  std::string schema_json;
  // For `encoded`, on the READ side only: the sub-fields to decode, in wire order. When present
  // the reader walks them and appends their values to the flat record; when absent it refuses the
  // field rather than skipping a value whose length it cannot know.
  std::vector<AvroField> nested;
  // Iceberg annotates every manifest field with a field-id, and readers map by it — pyiceberg
  // refuses a manifest schema where one is missing.
  //
  // Optional rather than "0 means absent", because **0 is a real Iceberg field id**:
  // `manifest_entry.status` is id 0. A zero sentinel silently omitted it and pyiceberg
  // rejected the file. Same shape as the three-cell-states rule — absent and zero are
  // different things.
  std::optional<std::int32_t> field_id;
};

// Builds one record's body, in schema order.
//
// It holds the schema rather than being a bare byte buffer, and that is the whole point: Avro
// is positional and carries no field names on the wire, so a nullable field's union branch
// prefix has to be emitted for every present value — and a caller expected to remember that
// per field will eventually forget, producing a file that decodes into shifted values rather
// than failing. Knowing the schema, each setter emits its own prefix.
class AvroRecord {
 public:
  // `fields` must outlive the record. In practice it is the writer's own vector.
  explicit AvroRecord(const std::vector<AvroField>& fields) : fields_(&fields) {}

  // A NULL. Fails for a non-nullable field rather than writing a branch index the schema has
  // no union for.
  std::expected<void, Error> null_field();
  std::expected<void, Error> boolean_field(bool v);
  std::expected<void, Error> int32_field(std::int32_t v);
  std::expected<void, Error> int64_field(std::int64_t v);
  std::expected<void, Error> float32_field(float v);
  std::expected<void, Error> float64_field(double v);
  std::expected<void, Error> bytes_field(std::string_view v);
  std::expected<void, Error> string_field(std::string_view v);
  // A pre-encoded value, written verbatim. The caller owns matching the field's schema.
  std::expected<void, Error> encoded_field(std::string_view v);

  const std::string& bytes() const { return out_; }
  std::size_t fields() const { return next_; }

 private:
  // Checks the next field is of `want` (or that any type is acceptable), emits the union
  // prefix when nullable, and advances.
  std::expected<void, Error> begin_field(AvroType want, bool any_type = false);

  const std::vector<AvroField>* fields_ = nullptr;
  std::string out_;
  std::size_t next_ = 0;
};

class AvroWriter {
 public:
  // `record_name` becomes the schema's `name`, which Iceberg readers do not care about but
  // which Avro requires.
  AvroWriter(std::string record_name, std::vector<AvroField> fields);

  // Appends one record. Fails when the field count does not match the schema: Avro is
  // positional, so a mismatch does not produce a bad file, it produces a file that decodes
  // into wrong values.
  std::expected<void, Error> append(const AvroRecord& record);

  // Extra key/value pairs for the file metadata. Iceberg stores its own schema and partition
  // spec here, which is how a reader knows what the manifest describes.
  void set_metadata(std::string key, std::string value);

  // A record bound to this writer's schema, so every setter knows its field's nullability.
  AvroRecord record() const { return AvroRecord(fields_); }

  // The complete file. Callable once.
  std::string finish();

  std::size_t records() const { return records_; }

  // The schema JSON this writer will declare. Exposed because Iceberg needs the identical
  // string in its own metadata, and generating it twice is how the two come to disagree.
  const std::string& schema_json() const { return schema_json_; }

 private:
  std::string record_name_;
  std::vector<AvroField> fields_;
  std::string schema_json_;
  std::string block_;
  std::size_t records_ = 0;
  std::vector<std::pair<std::string, std::string>> metadata_;
};

// A minimal reader, for the one thing that needs it: carrying a manifest list forward.
//
// A new Iceberg snapshot must list every manifest still live, not just its own, so the previous
// snapshot's list has to be read back. Concatenating Avro blocks would also work — and would be
// valid, since this writer uses a fixed sync marker — but only for files this writer produced,
// and the REST catalog explicitly invites other writers. So it is a real reader.
//
// Scope matches the writer's: flat records of primitives, `["null", T]` unions, null codec. A
// deflate-compressed file is refused by name rather than mis-decoded, because this project links
// no zlib.
class AvroReader {
 public:
  // Values of one record, positionally. `nullopt` is a null union branch.
  using Record = std::vector<std::optional<std::string>>;

  // `field_types` is what the caller expects, in schema order — checked against the file's own
  // declared schema, because a file whose fields moved would otherwise decode into shifted
  // values that read as real data.
  static std::expected<std::vector<Record>, Error> read(std::string_view file,
                                                        const std::vector<AvroField>& expected);

  // The file's declared schema JSON, for diagnostics.
  static std::expected<std::string, Error> schema_of(std::string_view file);
};

// Reads a zigzag varint at `offset`, advancing it. nullopt when the buffer runs out — a
// truncated file must not be read as a valid short one.
std::optional<std::int64_t> avro_read_zigzag(std::string_view in, std::size_t& offset);

// --- pure helpers, exposed for testing ---

// Zigzag varint, Avro's only integer encoding.
std::string avro_zigzag(std::int64_t v);
// Length-prefixed bytes: zigzag(length) then the bytes.
std::string avro_bytes(std::string_view v);
// The schema JSON for a flat record of these fields.
std::string avro_schema_json(std::string_view record_name, const std::vector<AvroField>& fields);

}  // namespace lb::format
