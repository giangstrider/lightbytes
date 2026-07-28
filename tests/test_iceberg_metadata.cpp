// The Iceberg metadata model, verified by building a complete table on disk and having
// **pyiceberg** load and scan it.
//
// This is the only test shape that means anything here. An Iceberg table is three layers of
// cross-referencing files — metadata.json names a manifest list, which names manifests, which
// name Parquet files — and a wrong count, a missing required field or a mis-ordered Avro field
// produces a table that *loads successfully* and then reads the wrong rows. Asserting on the
// JSON and Avro I generated would only confirm I am self-consistent with myself.
//
// So: write a real table with real typed Parquet, point pyiceberg's own reader at it, and ask
// what rows it sees. `StaticTable.from_metadata` does that with no catalog and no S3, which is
// what makes the whole stack checkable in a unit test.
//
// The scenario is chosen to exercise the one thing that makes merge-on-read correct:
// **sequence numbers order deletes against data.** Snapshot 1 writes three rows. Snapshot 2
// writes an equality delete for one key plus a replacement row for another. A reader must end
// up with the deleted key gone, the replaced key at its new value, and the untouched key
// unchanged — and it only does if the delete's sequence number is greater than the first data
// file's and not greater than the second's.

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "lb/format/parquet.hpp"
#include "lb/iceberg/metadata.hpp"
#include "lb_test.hpp"

namespace {

using lb::iceberg::DataFileMeta;
using lb::iceberg::FileContent;

std::string run_python(const std::string& body) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) return "SKIP";
  const std::string cmd = std::string(python) + " -c \"" + body + "\" 2>&1";
  std::string out;
  if (FILE* pipe = ::popen(cmd.c_str(), "r")) {
    char buf[2048];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) out += buf;
    ::pclose(pipe);
  }
  return out;
}

void write_file(const std::string& path, const std::string& bytes) {
  std::filesystem::create_directories(std::filesystem::path(path).parent_path());
  std::ofstream out(path, std::ios::binary);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

lb::RelationInfo orders() {
  lb::RelationDescriptor r;
  r.rel_id = 16500;
  r.ns = "public";
  r.name = "orders";
  r.replident = 'd';
  r.columns.push_back(
      {.name = "id", .logical = {lb::LogicalKind::int64, 0, 0}, .is_key = true});
  r.columns.push_back({.name = "total", .logical = {lb::LogicalKind::decimal, 12, 2}});
  r.columns.push_back({.name = "note", .logical = {lb::LogicalKind::string, 0, 0}});
  r.columns.push_back({.name = "placed", .logical = {lb::LogicalKind::timestamp, 0, 0}});
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16500);
}

// Writes a Parquet file of whole rows for the given schema.
std::string data_parquet(const lb::iceberg::RelationSchema& schema,
                         const std::vector<std::vector<const char*>>& rows) {
  lb::format::ParquetWriter w(schema.parquet, lb::format::ParquetWriter::Compression::zstd);
  for (const auto& row : rows) {
    std::vector<std::string> owned;
    owned.reserve(row.size());
    for (const auto* v : row) owned.emplace_back(v == nullptr ? "" : v);
    std::vector<const std::string*> ptrs;
    for (std::size_t i = 0; i < owned.size(); ++i) {
      ptrs.push_back(row[i] == nullptr ? nullptr : &owned[i]);
    }
    const auto r = w.append_row(ptrs);
    if (!r) std::printf("    data append failed: %s\n", r.error().message.c_str());
    LB_CHECK(r.has_value());
  }
  return w.finish();
}

// An equality-delete file holds ONLY the key columns — that is what "equality delete" means:
// every row in the target whose key equals a row here is deleted. Including the other columns
// would be legal but would make Iceberg match on all of them.
std::string equality_delete_parquet(const lb::iceberg::RelationSchema& schema,
                                    const std::vector<std::string>& keys) {
  std::vector<lb::format::ColumnSpec> key_specs;
  for (const auto& spec : schema.parquet) {
    for (const auto id : schema.equality_ids) {
      if (spec.field_id == id) key_specs.push_back(spec);
    }
  }
  lb::format::ParquetWriter w(std::move(key_specs),
                              lb::format::ParquetWriter::Compression::zstd);
  for (const auto& k : keys) {
    const std::string* p = &k;
    const auto r = w.append_row({p});
    if (!r) std::printf("    delete append failed: %s\n", r.error().message.c_str());
    LB_CHECK(r.has_value());
  }
  return w.finish();
}

}  // namespace

LB_TEST(iceberg_schema_maps_logical_types_and_pairs_them_with_parquet) {
  const auto rel = orders();
  const auto schema = lb::iceberg::schema_for(rel);
  LB_CHECK(schema.has_value());
  if (!schema) return;
  LB_CHECK(schema->fields.size() == 4);
  LB_CHECK(schema->fields[0].type == "long");
  // The key is `required`: an equality delete matches on it and cannot match a NULL.
  LB_CHECK(schema->fields[0].required);
  LB_CHECK(!schema->fields[1].required);
  LB_CHECK(schema->fields[1].type == "decimal(12, 2)");
  LB_CHECK(schema->fields[3].type == "timestamp");
  // The Parquet field-id must equal the Iceberg field-id, or a reader matches the wrong
  // column and reinterprets its bytes as this column's type.
  for (std::size_t i = 0; i < schema->fields.size(); ++i) {
    LB_CHECK(schema->parquet[i].field_id == schema->fields[i].id);
    LB_CHECK(schema->parquet[i].name == schema->fields[i].name);
  }
  LB_CHECK(schema->equality_ids.size() == 1 && schema->equality_ids[0] == 1);
  LB_CHECK(schema->last_column_id == 4);
}

LB_TEST(iceberg_schema_refuses_a_relation_with_no_replica_identity) {
  // Merge-on-read cannot express an update or a delete without a key, so this is refused at
  // schema time rather than producing an append-only table that silently never deletes.
  lb::RelationDescriptor r;
  r.rel_id = 1;
  r.ns = "public";
  r.name = "nokey";
  r.columns.push_back({.name = "v", .logical = {lb::LogicalKind::int64, 0, 0}});
  lb::RelationCache cache;
  (void)cache.apply(r);
  const auto schema = lb::iceberg::schema_for(*cache.find(1));
  LB_CHECK(!schema.has_value());
  // The message has to say what is missing and why, because the fix is on the source side
  // (a replica identity) and nothing about "schema failed" would point there.
  if (!schema) {
    LB_CHECK(schema.error().message.find("replica identity") != std::string::npos);
    LB_CHECK(schema.error().message.find("public.nokey") != std::string::npos);
    LB_CHECK(schema.error().cls == lb::ErrorClass::config);
  }
}

LB_TEST(iceberg_manifest_refuses_to_mix_data_and_delete_files) {
  // Iceberg requires one content kind per manifest. Checked rather than trusted, because the
  // caller grouping by kind is exactly what a later refactor breaks quietly.
  std::vector<DataFileMeta> mixed = {
      {.content = FileContent::data, .path = "s3://b/a.parquet", .record_count = 1,
       .file_size = 10},
      {.content = FileContent::equality_deletes, .path = "s3://b/d.parquet",
       .record_count = 1, .file_size = 10, .equality_ids = {1}},
  };
  const auto r = lb::iceberg::write_manifest(mixed, 1, 1);
  LB_CHECK(!r.has_value());
  if (!r) LB_CHECK(r.error().message.find("cannot mix") != std::string::npos);

  // ...and an equality delete with no equality_ids is refused too: Iceberg cannot tell what
  // the delete matches on, and guessing the key would be a data-loss bug.
  std::vector<DataFileMeta> keyless = {{.content = FileContent::equality_deletes,
                                        .path = "s3://b/d.parquet",
                                        .record_count = 1,
                                        .file_size = 10}};
  const auto r2 = lb::iceberg::write_manifest(keyless, 1, 1);
  LB_CHECK(!r2.has_value());
  if (!r2) LB_CHECK(r2.error().message.find("equality_ids") != std::string::npos);
}

LB_TEST(iceberg_manifest_counts_are_derived_from_the_files_they_describe) {
  // Nothing validates the manifest list's counts against the manifest, and a reader simply
  // trusts them — so they must come from one derivation rather than being written twice.
  std::vector<DataFileMeta> files = {
      {.content = FileContent::data, .path = "s3://b/a.parquet", .record_count = 7,
       .file_size = 100},
      {.content = FileContent::data, .path = "s3://b/b.parquet", .record_count = 5,
       .file_size = 200},
  };
  const auto m = lb::iceberg::describe_manifest(files, "s3://b/m.avro", 42, 99, 3);
  LB_CHECK(m.added_files_count == 2);
  LB_CHECK(m.added_rows_count == 12);
  LB_CHECK(m.content == 0);
  LB_CHECK(m.added_snapshot_id == 99);
  LB_CHECK(m.sequence_number == 3 && m.min_sequence_number == 3);
  LB_CHECK(m.length == 42);

  std::vector<DataFileMeta> dels = {{.content = FileContent::equality_deletes,
                                     .path = "s3://b/d.parquet",
                                     .record_count = 2,
                                     .file_size = 50,
                                     .equality_ids = {1}}};
  // A delete manifest must declare content=1, or the reader treats the delete files as data
  // and every deleted key comes back as a row.
  LB_CHECK(lb::iceberg::describe_manifest(dels, "s3://b/d.avro", 20, 99, 4).content == 1);
}

LB_TEST(iceberg_table_is_read_and_scanned_correctly_by_pyiceberg) {
  const auto rel = orders();
  const auto schema = lb::iceberg::schema_for(rel);
  LB_CHECK(schema.has_value());
  if (!schema) return;

  const auto root = std::filesystem::temp_directory_path() / "lb_iceberg_tbl";
  std::filesystem::remove_all(root);
  const std::string location = "file://" + root.string();
  const auto data_dir = root / "data";
  const auto meta_dir = root / "metadata";

  // ---- snapshot 1: three rows -------------------------------------------------
  const std::int64_t snap1 = 0x1111'2222'3333'4444LL;
  const auto d1_name = lb::iceberg::data_file_name(snap1, 0, false);
  write_file((data_dir / d1_name).string(),
             data_parquet(*schema, {{"1", "10.00", "first", "2026-01-01 00:00:00"},
                                    {"2", "20.00", "second", "2026-01-02 00:00:00"},
                                    {"3", "30.00", nullptr, "2026-01-03 00:00:00"}}));
  const auto d1_size =
      static_cast<std::int64_t>(std::filesystem::file_size(data_dir / d1_name));

  std::vector<DataFileMeta> s1_files = {{.content = FileContent::data,
                                         .path = location + "/data/" + d1_name,
                                         .record_count = 3,
                                         .file_size = d1_size}};
  const auto m1 = lb::iceberg::write_manifest(s1_files, snap1, 1);
  LB_CHECK(m1.has_value());
  if (!m1) return;
  const auto m1_name = lb::iceberg::manifest_name(snap1, 0, false);
  write_file((meta_dir / m1_name).string(), *m1);

  auto m1_meta = lb::iceberg::describe_manifest(
      s1_files, location + "/metadata/" + m1_name,
      static_cast<std::int64_t>(m1->size()), snap1, 1);
  const auto ml1 = lb::iceberg::write_manifest_list({m1_meta});
  LB_CHECK(ml1.has_value());
  if (!ml1) return;
  const auto ml1_name = lb::iceberg::manifest_list_name(snap1);
  write_file((meta_dir / ml1_name).string(), *ml1);

  // ---- snapshot 2: delete key 2, replace key 1 --------------------------------
  //
  // The replacement is written as an equality delete for key 1 PLUS a new data row for key 1.
  // That is how merge-on-read expresses an update, and it is only correct because the delete's
  // sequence number (2) is greater than snapshot 1's data (1) and not greater than snapshot
  // 2's own data (also 2) — a delete does not apply to data at its own sequence number or
  // later, which is exactly what lets the replacement row survive its own delete.
  const std::int64_t snap2 = 0x5555'6666'7777'8888LL;
  const auto d2_name = lb::iceberg::data_file_name(snap2, 0, false);
  write_file((data_dir / d2_name).string(),
             data_parquet(*schema, {{"1", "99.99", "replaced", "2026-06-01 12:34:56.789"}}));
  const auto d2_size =
      static_cast<std::int64_t>(std::filesystem::file_size(data_dir / d2_name));

  const auto del_name = lb::iceberg::data_file_name(snap2, 0, true);
  write_file((data_dir / del_name).string(), equality_delete_parquet(*schema, {"1", "2"}));
  const auto del_size =
      static_cast<std::int64_t>(std::filesystem::file_size(data_dir / del_name));

  std::vector<DataFileMeta> s2_data = {{.content = FileContent::data,
                                        .path = location + "/data/" + d2_name,
                                        .record_count = 1,
                                        .file_size = d2_size}};
  std::vector<DataFileMeta> s2_dels = {{.content = FileContent::equality_deletes,
                                        .path = location + "/data/" + del_name,
                                        .record_count = 2,
                                        .file_size = del_size,
                                        .equality_ids = schema->equality_ids}};

  const auto m2 = lb::iceberg::write_manifest(s2_data, snap2, 2);
  const auto m2d = lb::iceberg::write_manifest(s2_dels, snap2, 2);
  LB_CHECK(m2.has_value() && m2d.has_value());
  if (!m2 || !m2d) return;
  const auto m2_name = lb::iceberg::manifest_name(snap2, 0, false);
  const auto m2d_name = lb::iceberg::manifest_name(snap2, 0, true);
  write_file((meta_dir / m2_name).string(), *m2);
  write_file((meta_dir / m2d_name).string(), *m2d);

  // Snapshot 2's manifest list carries snapshot 1's manifest forward as well: a snapshot lists
  // EVERY live manifest, not just the new ones. Omitting the old one is the mistake that makes
  // a table appear to lose all previous data on the second commit.
  std::vector<lb::iceberg::ManifestMeta> ml2_entries = {
      m1_meta,
      lb::iceberg::describe_manifest(s2_data, location + "/metadata/" + m2_name,
                                     static_cast<std::int64_t>(m2->size()), snap2, 2),
      lb::iceberg::describe_manifest(s2_dels, location + "/metadata/" + m2d_name,
                                     static_cast<std::int64_t>(m2d->size()), snap2, 2),
  };
  const auto ml2 = lb::iceberg::write_manifest_list(ml2_entries);
  LB_CHECK(ml2.has_value());
  if (!ml2) return;
  const auto ml2_name = lb::iceberg::manifest_list_name(snap2);
  write_file((meta_dir / ml2_name).string(), *ml2);

  // ---- table metadata ---------------------------------------------------------
  lb::iceberg::TableMetadata meta;
  meta.table_uuid = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
  meta.location = location;
  meta.last_sequence_number = 2;
  meta.last_updated_ms = 1780000000000LL;
  meta.last_column_id = schema->last_column_id;
  meta.fields = schema->fields;
  meta.current_snapshot_id = snap2;
  meta.properties = {{"created-by", "lightbytes"}};
  meta.snapshots.push_back({.snapshot_id = snap1,
                            .sequence_number = 1,
                            .timestamp_ms = 1779999999000LL,
                            .manifest_list = location + "/metadata/" + ml1_name,
                            .summary = {{lb::iceberg::kWatermarkKey, "0/16B374A8"},
                                        {lb::iceberg::kWatermarkKindKey, "1"}}});
  meta.snapshots.push_back({.snapshot_id = snap2,
                            .parent_snapshot_id = snap1,
                            .sequence_number = 2,
                            .timestamp_ms = 1780000000000LL,
                            .manifest_list = location + "/metadata/" + ml2_name,
                            .summary = {{lb::iceberg::kWatermarkKey, "0/16B37500"},
                                        {lb::iceberg::kWatermarkKindKey, "1"}}});
  const auto meta_name = lb::iceberg::metadata_file_name(2);
  const auto meta_path = (meta_dir / meta_name).string();
  write_file(meta_path, lb::iceberg::write_table_metadata(meta));

  // ---- pyiceberg is the authority ---------------------------------------------
  const auto out = run_python(
      "from pyiceberg.table import StaticTable;"
      "t = StaticTable.from_metadata('" + meta_path + "');"
      // The schema must come back with our types and our field-ids.
      "f = {x.name: x for x in t.schema().fields};"
      "assert str(f['id'].field_type) == 'long', f['id'];"
      "assert f['id'].required is True, f['id'];"
      "assert str(f['total'].field_type) == 'decimal(12, 2)', f['total'];"
      "assert str(f['placed'].field_type) == 'timestamp', f['placed'];"
      "assert f['id'].field_id == 1 and f['note'].field_id == 3, [f['id'], f['note']];"
      // Two snapshots, and the watermark survived in the summary — which is the property that
      // lets this sink honour invariant 2 at all.
      "assert len(t.metadata.snapshots) == 2, len(t.metadata.snapshots);"
      "cur = t.metadata.current_snapshot_id;"
      "snap = [s for s in t.metadata.snapshots if s.snapshot_id == cur][0];"
      "assert snap.summary['lightbytes.position'] == '0/16B37500', snap.summary;"
      "assert snap.summary.additional_properties.get('lightbytes.position-kind') == '1' "
      "  or snap.summary['lightbytes.position-kind'] == '1', snap.summary;"
      // The manifests are read and the delete file is RECOGNISED as an equality delete —
      // which is how far pyiceberg goes. It refuses to apply equality deletes at all
      // (apache/iceberg#6568), so it cannot be the authority for merge-on-read semantics;
      // that belongs to the rig, against Spark or Trino. What it can and does confirm is
      // that every manifest parses, the counts line up, and the delete file is classified
      // correctly rather than being read as data.
      "from pyiceberg.manifest import ManifestContent, DataFileContent;"
      "mlist = snap.manifests(t.io);"
      "assert len(mlist) == 3, len(mlist);"
      "kinds = sorted(m.content.value for m in mlist);"
      "assert kinds == [0,0,1], kinds;"
      "entries = [e for m in mlist for e in m.fetch_manifest_entry(t.io)];"
      "assert len(entries) == 3, len(entries);"
      "dels = [e for e in entries if e.data_file.content == DataFileContent.EQUALITY_DELETES];"
      "assert len(dels) == 1, len(dels);"
      // equality_ids must name the key column, or Iceberg cannot tell what the delete matches.
      "assert list(dels[0].data_file.equality_ids) == [1], dels[0].data_file.equality_ids;"
      "assert dels[0].data_file.record_count == 2, dels[0].data_file.record_count;"
      // The delete's sequence number must exceed snapshot 1's data and equal snapshot 2's —
      // that ordering is the whole mechanism, and it is what lets the replacement row survive
      // its own snapshot's delete.
      "datas = [e for e in entries if e.data_file.content == DataFileContent.DATA];"
      "seqs = sorted(e.sequence_number for e in datas);"
      "assert seqs == [1,2], seqs;"
      "assert dels[0].sequence_number == 2, dels[0].sequence_number;"
      // And the data files themselves must read back with our types and values. Scanning
      // snapshot 1 specifically, because it has no delete files in scope.
      "rows = t.scan(snapshot_id=" + std::to_string(snap1) + ").to_arrow().to_pydict();"
      "assert sorted(rows['id']) == [1,2,3], rows['id'];"
      "byid = {i: (tot, n, p) for i, tot, n, p in "
      "  zip(rows['id'], rows['total'], rows['note'], rows['placed'])};"
      "assert str(byid[1][0]) == '10.00', byid[1];"
      "assert byid[2][1] == 'second', byid[2];"
      // NULL survives a typed Parquet file inside a real Iceberg read path.
      "assert byid[3][1] is None, byid[3];"
      "assert byid[1][2].year == 2026 and byid[1][2].month == 1, byid[1][2];"
      "print('iceberg-ok')");
  if (out == "SKIP") {
    std::printf("    SKIP pyiceberg verification (venv not present)\n");
    return;
  }
  if (out.find("iceberg-ok") == std::string::npos) {
    std::printf("    pyiceberg said: %s\n", out.c_str());
  }
  LB_CHECK(out.find("iceberg-ok") != std::string::npos);
}
