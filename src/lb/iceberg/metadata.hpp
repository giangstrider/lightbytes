#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/format/avro.hpp"
#include "lb/format/json.hpp"
#include "lb/format/parquet.hpp"
#include "lb/relation.hpp"
#include "lb/schema.hpp"

namespace lb::iceberg {

// The Iceberg v2 metadata model: table metadata JSON, manifests, manifest lists.
//
// Everything here is a pure function of its arguments, and that is deliberate — an Iceberg
// table is three layers of cross-referencing files where a wrong count or a missing required
// field produces a table that *loads* and then reads the wrong rows. So the whole model is
// generated without touching a network, and the test loads the result with **pyiceberg** and
// scans it. That is the only way to know it is right; asserting on the JSON I chose would only
// confirm I am self-consistent.
//
// Structure, briefly, because the three layers are easy to confuse:
//
//   metadata.json  — the table: schema, partition spec, and the list of snapshots. One file
//                    per commit; the "current" one is named by the catalog.
//     └ snapshot   — one commit. Points at exactly one manifest LIST.
//         └ manifest list (Avro) — points at N manifests, with per-manifest counts.
//             └ manifest (Avro)  — points at N data or delete FILES, with per-file counts.
//                 └ data file (Parquet)
//
// Two things about v2 specifically:
//   * **Sequence numbers order deletes against data.** An equality-delete file with sequence
//     number S applies to data files with sequence number < S, and not to later ones. Get it
//     wrong and a delete either does nothing or deletes rows written after it. This is the
//     mechanism that makes merge-on-read correct, and it is why the sink must allocate a new
//     sequence number per commit and never reuse one.
//   * **Deletes live in their own manifests.** A manifest is either all data (content=0) or
//     all deletes (content=1); mixing them is invalid.

// Iceberg primitive type name for one of our logical types, and the Parquet column type that
// must back it. The two have to agree — Iceberg trusts its own schema and reads the Parquet by
// field-id, so a mismatch is read as the declared type and silently reinterprets the bytes.
struct IcebergType {
  std::string name;   // "long", "decimal(20, 4)", "timestamptz", ...
  format::ColumnType parquet = format::ColumnType::utf8;
};
IcebergType iceberg_type_for(const LogicalType& logical);

// One field of the table schema. Ids are assigned from 1 in column order and are what both
// Iceberg and the Parquet files map by.
struct SchemaField {
  std::int32_t id = 0;
  std::string name;
  bool required = false;
  std::string type;
};

// The schema of a relation, plus the Parquet column specs that match it. Produced together so
// they cannot drift.
struct RelationSchema {
  std::vector<SchemaField> fields;
  std::vector<format::ColumnSpec> parquet;
  // Field ids of the replica-identity columns — what an equality delete matches on.
  std::vector<std::int32_t> equality_ids;
  std::int32_t last_column_id = 0;
};
std::expected<RelationSchema, Error> schema_for(const RelationInfo& rel);

// --- manifests -------------------------------------------------------------------

enum class FileContent : std::int32_t {
  data = 0,
  position_deletes = 1,
  equality_deletes = 2,
};

// A per-column bound: the Iceberg field id, and the value in Iceberg's **single-value binary**
// representation — which is NOT the same as its Parquet encoding for every type, so it has its own
// encoder rather than borrowing one.
struct ColumnBound {
  std::int32_t field_id = 0;
  std::string value;
};

struct DataFileMeta {
  FileContent content = FileContent::data;
  std::string path;              // full URI, e.g. s3://bucket/warehouse/....parquet
  std::int64_t record_count = 0;
  std::int64_t file_size = 0;
  // Required for an equality-delete file, and meaningless otherwise. Iceberg rejects an
  // equality delete with no equality_ids rather than guessing the key.
  std::vector<std::int32_t> equality_ids;
  // Per-column min and max, for the KEY columns only.
  //
  // Two things use them. Every query engine prunes files with them, which is reason enough. And
  // this sink needs them to answer "which file holds this key?" without reading every file — the
  // question both the `position` and `copy-on-write` delete modes are built on, and the reason a
  // full-table scan per apply is not the only option.
  //
  // Bounds are a promise, not a hint: a reader that prunes on them will never look inside a file
  // whose range excludes the key. A wrong bound therefore loses data silently, which is why they
  // are computed in one place from the rows actually written.
  std::vector<ColumnBound> lower_bounds;
  std::vector<ColumnBound> upper_bounds;
};

// A value in Iceberg's single-value binary representation, from the same text the Parquet writer
// takes. Mostly agrees with Parquet's PLAIN encoding, and deliberately does not assume so: the
// differences are real (a decimal is minimum-width here and sign-extended to a fixed width there,
// and a boolean is one byte rather than one bit), and a bound encoded the Parquet way is read by
// every engine as a different number.
std::expected<std::string, Error> encode_bound(format::ColumnType type, std::int32_t scale,
                                               const std::string& text);

// The inverse: a bound's bytes back to the same text form. `nullopt` when the bytes cannot be a
// value of that type — a caller that prunes on bounds must then treat the file as a candidate
// rather than guess, because a misread bound prunes away a file that holds the key.
std::optional<std::string> decode_bound(format::ColumnType type, std::int32_t scale,
                                        const std::string& encoded);

// Orders two values of one type the way Iceberg orders them: numerically for numbers, by UTF-8
// bytes for strings. Returns <0, 0 or >0.
//
// This exists because min/max cannot be taken on the text. `"10" < "9"` lexicographically and
// `10 > 9` numerically, so a bound computed on text excludes rows that are inside it — and a
// reader pruning on that bound skips a file that holds the key, which is a silent delete of a row
// that should have been retired.
std::expected<int, Error> compare_typed(format::ColumnType type, const std::string& a,
                                       const std::string& b);

// Lower and upper bounds for `field_ids`, computed over `rows` — each row being the full cell list
// in schema order. NULLs take no part in a bound, as the spec requires: a bound describes the
// non-null values, and null-counts are how a reader learns about the rest.
std::expected<void, Error> compute_bounds(
    const RelationSchema& schema, const std::vector<std::int32_t>& field_ids,
    const std::vector<std::vector<std::optional<std::string>>>& rows, DataFileMeta& into);

// One manifest, listing files added by one snapshot. All entries must share a content kind:
// a manifest is either data or deletes, never both.
std::expected<std::string, Error> write_manifest(const std::vector<DataFileMeta>& files,
                                                 std::int64_t snapshot_id,
                                                 std::int64_t sequence_number,
                                                 std::int32_t partition_spec_id = 0);

// One entry of a manifest: a file, plus the status and sequence number that say how it counts.
//
// **`status` is 0 = EXISTING, 1 = ADDED, 2 = DELETED**, and the order is not the intuitive one.
// Assuming 0 meant DELETED — which reads naturally and is wrong — inverted every rewritten
// manifest: the files a commit removed were marked EXISTING and stayed live, the files it kept were
// marked DELETED and vanished. The row counts in the manifest were right, because they were
// computed from the same wrong constants, and only comparing the table against the source caught
// it. Use `EntryStatus` below rather than literals.
//
// A DELETED entry is how a snapshot removes a file without rewriting history, so anything computing
// the LIVE set of files must honour it — treating a manifest as "the files it lists" resurrects
// deleted data.
enum class EntryStatus : std::int32_t {
  existing = 0,
  added = 1,
  deleted = 2,
};
struct ManifestEntry {
  std::int32_t status = 0;
  std::int64_t sequence_number = 0;
  DataFileMeta file;
};

// Reads a manifest back. The inverse of `write_manifest`, and it shares that function's field
// list rather than restating it: Avro is positional, so a reader that described the record
// separately would decode into shifted values the moment the two drifted.
//
// Manifests written by other engines declare the optional statistics fields this project omits,
// which makes their records a different shape — `AvroReader` refuses them by name rather than
// decoding them into shifted values. This sink is the sole writer of its table, so that is a
// limitation on reading FOREIGN tables, not on reading our own.
std::expected<std::vector<ManifestEntry>, Error> parse_manifest(std::string_view manifest);

struct ManifestMeta {
  std::string path;
  std::int64_t length = 0;
  std::int32_t partition_spec_id = 0;
  // 0 = data manifest, 1 = delete manifest.
  std::int32_t content = 0;
  std::int64_t sequence_number = 0;
  std::int64_t min_sequence_number = 0;
  std::int64_t added_snapshot_id = 0;
  std::int32_t added_files_count = 0;
  std::int32_t existing_files_count = 0;
  std::int32_t deleted_files_count = 0;
  std::int64_t added_rows_count = 0;
  std::int64_t existing_rows_count = 0;
  std::int64_t deleted_rows_count = 0;
};

// A manifest built from explicit ENTRIES rather than from a list of new files.
//
// `write_manifest` writes every entry as ADDED at one sequence number, which is all an
// append-only snapshot needs. Removing a file needs more: the manifest that listed it has to be
// rewritten with that entry marked DELETED and every other entry marked EXISTING — and an
// EXISTING entry must keep its **original** data sequence number, not the new snapshot's.
//
// That last point is the whole hazard. A delete file at sequence S applies to data below S; if a
// carried-forward data file's sequence number were bumped to the current snapshot's, every delete
// written before it would stop applying and the rows it retired would come back. Silently, and
// only for tables old enough to have had a file rewritten.
std::expected<std::string, Error> write_manifest_entries(const std::vector<ManifestEntry>& entries,
                                                        std::int64_t snapshot_id,
                                                        std::int32_t partition_spec_id = 0);

// The counts for a manifest written from entries. Same role as `describe_manifest`, and separate
// for the same reason: nothing validates these against the manifest, so a reader simply trusts
// them, and there must be exactly one place they are derived.
ManifestMeta describe_manifest_entries(const std::vector<ManifestEntry>& entries, std::string path,
                                       std::int64_t length, std::int64_t snapshot_id,
                                       std::int32_t partition_spec_id = 0);

std::expected<std::string, Error> write_manifest_list(const std::vector<ManifestMeta>& manifests);

// The manifest_file record's fields, in spec order. Shared by the writer and the reader so the
// two cannot disagree about the layout — which, Avro being positional, would decode into
// shifted values rather than failing.
std::vector<format::AvroField> manifest_file_fields();

// The manifest_entry record's fields, including the nested `data_file` sub-fields. Shared by the
// writer, the reader and the tests for the same reason as `manifest_file_fields()`.
std::vector<format::AvroField> manifest_entry_fields();

// Describes a manifest well enough to list it, computed from what was written. Keeping this
// derivation in one place is what stops the counts in the list disagreeing with the manifest
// they describe — a discrepancy Iceberg does not check and a reader silently trusts.
ManifestMeta describe_manifest(const std::vector<DataFileMeta>& files, std::string path,
                               std::int64_t length, std::int64_t snapshot_id,
                               std::int64_t sequence_number, std::int32_t partition_spec_id = 0);

// --- table metadata --------------------------------------------------------------

struct Snapshot {
  std::int64_t snapshot_id = 0;
  std::int64_t parent_snapshot_id = 0;  // 0 means none
  std::int64_t sequence_number = 0;
  std::int64_t timestamp_ms = 0;
  std::string manifest_list;
  // Free-form, and the reason this sink can honour invariant 2: the pipeline's watermark goes
  // in here and commits atomically WITH the data files, which the object-store sink cannot do.
  std::vector<std::pair<std::string, std::string>> summary;
  std::int32_t schema_id = 0;
};

struct TableMetadata {
  std::string table_uuid;
  std::string location;
  std::int64_t last_sequence_number = 0;
  std::int64_t last_updated_ms = 0;
  std::int32_t last_column_id = 0;
  std::vector<SchemaField> fields;
  std::int32_t current_schema_id = 0;
  std::int64_t current_snapshot_id = -1;  // -1 means the table has no snapshot yet
  std::vector<Snapshot> snapshots;
  std::vector<std::pair<std::string, std::string>> properties;
  // (timestamp_ms, metadata file) pairs. Iceberg keeps this so a reader can find previous
  // metadata; the catalog's retention policy trims it.
  std::vector<std::pair<std::int64_t, std::string>> metadata_log;
};

std::string write_table_metadata(const TableMetadata& meta);

// Reads table metadata back. Only the fields this sink acts on are extracted — the schema, the
// snapshots and their summaries, the sequence number — because everything else is carried
// forward verbatim by the caller writing a fresh document, and parsing a field we never use is
// a field that can fail to parse for no benefit.
//
// A document that does not parse, or that lacks a required field, is an ERROR. Treating an
// unreadable table as "no table yet" would create a second table over the top of the first and
// lose every snapshot.
std::expected<TableMetadata, Error> parse_table_metadata(std::string_view json);
// Same, from an already-parsed document. The REST catalog embeds the metadata inside its
// loadTable response, and this overload lets it be read in place rather than re-serialised and
// re-parsed — which would silently drop anything the writer does not model.
std::expected<TableMetadata, Error> parse_table_metadata(const format::Value& doc);

// The `summary` key the watermark is stored under. Prefixed, because the summary is a
// user-visible namespace an operator may also write to.
inline constexpr const char* kWatermarkKey = "lightbytes.position";
inline constexpr const char* kWatermarkKindKey = "lightbytes.position-kind";

// Reads the watermark back out of a snapshot summary. Absent is a normal answer (a table
// somebody else created); present-but-unparseable is not, and the caller must refuse rather
// than treat it as absent.
std::pair<std::string, std::string> watermark_from_summary(const Snapshot& snapshot);

// Deterministic file names. An Iceberg commit is only atomic at the metadata pointer, so a
// crash can leave orphan data files — but it must never leave a data file that a *later*
// commit would collide with, which is why every name carries the snapshot id.
std::string data_file_name(std::int64_t snapshot_id, std::int32_t task, bool is_delete);
std::string manifest_name(std::int64_t snapshot_id, std::int32_t index, bool is_delete);
std::string manifest_list_name(std::int64_t snapshot_id);
std::string metadata_file_name(std::int32_t version);

}  // namespace lb::iceberg
