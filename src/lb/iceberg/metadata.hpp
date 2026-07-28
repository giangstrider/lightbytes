#pragma once

#include <cstdint>
#include <expected>
#include <string>
#include <vector>

#include "lb/error.hpp"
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

struct DataFileMeta {
  FileContent content = FileContent::data;
  std::string path;              // full URI, e.g. s3://bucket/warehouse/....parquet
  std::int64_t record_count = 0;
  std::int64_t file_size = 0;
  // Required for an equality-delete file, and meaningless otherwise. Iceberg rejects an
  // equality delete with no equality_ids rather than guessing the key.
  std::vector<std::int32_t> equality_ids;
};

// One manifest, listing files added by one snapshot. All entries must share a content kind:
// a manifest is either data or deletes, never both.
std::expected<std::string, Error> write_manifest(const std::vector<DataFileMeta>& files,
                                                 std::int64_t snapshot_id,
                                                 std::int64_t sequence_number,
                                                 std::int32_t partition_spec_id = 0);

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

std::expected<std::string, Error> write_manifest_list(const std::vector<ManifestMeta>& manifests);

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
