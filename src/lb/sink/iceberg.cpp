#include "lb/sink/iceberg.hpp"

#include <set>
#include <string_view>

#include <algorithm>
#include <chrono>
#include <cstdio>

#include "lb/format/parquet.hpp"

namespace lb::sink {
namespace {

std::int64_t now_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// A snapshot id must be unique within the table and is a signed 64-bit value. Derived from the
// commit position rather than a clock or a random number: two attempts at the same commit then
// produce the same id, so a retry after a lost response cannot add a second snapshot for the
// same data.
std::int64_t snapshot_id_for(std::string_view pipeline_id, std::uint64_t ordinal,
                             std::int64_t sequence_number) {
  std::uint64_t h = 0xcbf29ce484222325ULL;
  const auto mix = [&h](std::uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      h ^= (v >> (8 * i)) & 0xFF;
      h *= 0x100000001b3ULL;
    }
  };
  for (const char c : pipeline_id) {
    h ^= static_cast<std::uint8_t>(c);
    h *= 0x100000001b3ULL;
  }
  mix(ordinal);
  mix(static_cast<std::uint64_t>(sequence_number));
  // Cleared top bit: Iceberg's snapshot id is signed, and -1 is its "no snapshot" sentinel, so
  // staying positive avoids ever colliding with it.
  return static_cast<std::int64_t>(h & 0x7FFF'FFFF'FFFF'FFFFULL);
}

std::string encode_key(const ColumnBatch& batch, std::size_t row,
                       const std::vector<std::size_t>& keys) {
  // Delegates to `iceberg::encode_key`, which is the one definition of the format. It used to be
  // spelled out here as well, and the second copy in the locate path used a different separator —
  // so every lookup missed and no row was ever retired, which the rig saw as a decode error rather
  // than as a silent no-op only because the two spellings were different enough to fail loudly.
  std::vector<std::string_view> parts;
  parts.reserve(keys.size());
  for (const auto k : keys) parts.push_back(batch.value_at(row, k));
  return iceberg::encode_key(parts);
}

}  // namespace

std::vector<IcebergRow> collapse_for_iceberg(
    const RelationInfo& rel, const std::vector<const ColumnBatch*>& batches,
    const std::map<std::string, std::vector<std::optional<std::string>>>& last_images) {
  const auto keys = rel.key_indices();
  const auto ncols = rel.columns.size();

  struct Entry {
    std::uint64_t lsn = 0;
    std::uint32_t seq = 0;
    IcebergRow row;
  };
  std::map<std::string, Entry> latest;

  for (const auto* batch : batches) {
    for (std::size_t r = 0; r < batch->rows(); ++r) {
      const auto key = encode_key(*batch, r, keys);
      const auto lsn = batch->lsn_at(r).value;
      const auto seq = batch->txn_seq_at(r);

      auto it = latest.find(key);
      // Strictly newer, on (lsn, txn_seq): equal positions within one apply group are ordered
      // by txn_seq, and comparing on lsn alone would make the surviving row arbitrary.
      const bool newer =
          it == latest.end() || lsn > it->second.lsn ||
          (lsn == it->second.lsn && seq >= it->second.seq);
      if (!newer) continue;

      // What this key already showed us in THIS batch, if anything, followed by what the
      // process last wrote for it. Both are sources for a masked cell.
      const std::vector<std::optional<std::string>>* previous = nullptr;
      if (it != latest.end()) {
        previous = &it->second.row.cells;
      } else if (const auto cached = last_images.find(key); cached != last_images.end()) {
        previous = &cached->second;
      }

      Entry e;
      e.lsn = lsn;
      e.seq = seq;
      e.row.key = key;
      e.row.deleted = batch->op_at(r) == Op::del;
      // A key that already existed — in this batch, in the cache, or because the change is an
      // update or a delete rather than an insert — needs an equality delete to retire its old
      // version. A brand-new insert does not, and emitting one anyway would double the file
      // count on an insert-only workload.
      e.row.needs_delete = it != latest.end() ||
                           last_images.find(key) != last_images.end() ||
                           batch->op_at(r) != Op::insert;
      e.row.cells.resize(ncols);
      for (std::size_t c = 0; c < ncols; ++c) {
        switch (batch->state_at(r, c)) {
          case CellState::value:
            e.row.cells[c] = std::string(batch->value_at(r, c));
            break;
          case CellState::null:
            e.row.cells[c] = std::nullopt;
            break;
          case CellState::unchanged_toast:
            // Three cell states, never two. A placeholder means "whatever the destination
            // already holds" — resolving it to NULL destroys a real value.
            if (previous != nullptr && (*previous)[c].has_value()) {
              e.row.cells[c] = (*previous)[c];
            } else {
              // A placeholder cannot refer to a NULL (nothing is stored out of line), so a
              // previous version that was NULL here does not resolve it either — it stays
              // unresolved and the apply refuses.
              e.row.unresolved.push_back(c);
            }
            break;
        }
      }
      for (const auto k : keys) {
        e.row.key_values.push_back(e.row.cells[k].value_or(std::string()));
      }
      latest.insert_or_assign(key, std::move(e));
    }
  }

  std::vector<IcebergRow> out;
  out.reserve(latest.size());
  for (auto& [key, entry] : latest) out.push_back(std::move(entry.row));
  return out;
}

std::expected<std::unique_ptr<IcebergSink>, Error> IcebergSink::open(const SinkIceberg& cfg,
                                                                   std::string pipeline_id) {
  if (cfg.bucket.empty()) {
    return std::unexpected(Error{ErrorClass::config, "sink.iceberg.bucket is required"});
  }
  S3Config s3;
  s3.bucket = cfg.bucket;
  s3.region = cfg.region;
  s3.endpoint = cfg.endpoint;
  if (cfg.addressing == "path") s3.path_style = true;
  if (cfg.addressing == "virtual") s3.path_style = false;
  s3.creds.access_key_id = cfg.access_key_id;
  s3.creds.secret_access_key = cfg.secret_access_key;
  s3.creds.session_token = cfg.session_token;

  auto files = S3Client::open(s3);
  if (!files) return std::unexpected(files.error());

  std::unique_ptr<iceberg::IcebergCatalog> catalog;
  if (cfg.catalog == "rest") {
    iceberg::RestCatalog::Config rc;
    rc.uri = cfg.rest_uri;
    rc.warehouse = cfg.warehouse;
    rc.namespace_ = cfg.namespace_;
    rc.table = cfg.table;
    rc.token = cfg.rest_token;
    auto c = iceberg::RestCatalog::open(std::move(rc));
    if (!c) return std::unexpected(c.error());
    catalog = std::move(*c);
  } else if (cfg.catalog == "filesystem") {
    auto client = S3Client::open(s3);
    if (!client) return std::unexpected(client.error());
    auto c = iceberg::FilesystemCatalog::open(std::move(*client), cfg.table_prefix());
    if (!c) return std::unexpected(c.error());
    catalog = std::move(*c);
  } else {
    return std::unexpected(Error{ErrorClass::config,
                                 "sink.iceberg.catalog must be 'filesystem' or 'rest', got '" +
                                     cfg.catalog + "'"});
  }

  // Refused at construction, not silently degraded. Falling back to equality deletes would
  // leave an operator believing their table is portable when it is not.
  const auto mode = iceberg_delete_mode_support(cfg.delete_mode);
  if (!mode.known || !mode.implemented) {
    return std::unexpected(Error{ErrorClass::config,
                                 "sink.iceberg.delete_mode = '" + cfg.delete_mode + "': " +
                                     (mode.known ? mode.note
                                                 : std::string("choose 'equality', 'position' or "
                                                               "'copy-on-write'"))});
  }
  if (cfg.delete_mode == "equality") {
    // Printed every start, because the consequence lands on whoever queries the table rather
    // than on whoever configured it.
    std::fprintf(stderr,
                 "NOTE: this Iceberg table uses EQUALITY deletes. Spark, Trino and Flink read "
                 "them; pyiceberg cannot (apache/iceberg#6568). Confirm your query engine before "
                 "relying on this table, and see sink.iceberg.delete_mode for the alternatives.\n");
  }

  return std::unique_ptr<IcebergSink>(new IcebergSink(cfg, std::move(pipeline_id),
                                                      std::move(catalog), std::move(*files)));
}

std::string IcebergSink::describe() const {
  return "Iceberg v2 (merge-on-read) " + cfg_.namespace_ + "." + cfg_.table + " — " +
         catalog_->describe();
}

std::expected<void, Error> IcebergSink::ensure_metadata() {
  // Nothing to do until a relation is known: the table's schema comes from the first relation
  // that arrives, and creating a schemaless table would need a later evolution to fix.
  return {};
}

std::expected<void, Error> IcebergSink::ensure_target_table(const RelationInfo& rel) {
  if (schema_) return {};
  auto schema = iceberg::schema_for(rel);
  if (!schema) return std::unexpected(schema.error());

  iceberg::TableMetadata initial;
  // A stable uuid per (pipeline, table): a fresh random one on every start would make each run
  // look like a different table to a reader that caches by uuid.
  initial.table_uuid = cfg_.table_uuid.empty() ? "00000000-0000-4000-8000-000000000000"
                                               : cfg_.table_uuid;
  initial.location = catalog_->table_location();
  initial.last_column_id = schema->last_column_id;
  initial.fields = schema->fields;
  initial.current_snapshot_id = -1;
  initial.last_updated_ms = now_ms();
  initial.properties = {{"created-by", "lightbytes"},
                        {"write.format.default", "parquet"},
                        {"write.delete.mode", "merge-on-read"},
                        {"write.update.mode", "merge-on-read"},
                        {"format-version", "2"},
                        // Recording progress means committing a snapshot, so an idle pipeline
                        // accumulates them. These let a maintenance job trim the history
                        // without an operator having to work out safe values.
                        {"history.expire.max-snapshot-age-ms", "604800000"},
                        {"history.expire.min-snapshots-to-keep", "10"}};
  if (auto r = catalog_->ensure_table(initial); !r) return std::unexpected(r.error());

  // A location is required before anything can be written. The REST catalog assigns it, so it
  // is only known after the table exists — and an empty one silently produced data-file paths
  // with no scheme that no reader could open.
  if (catalog_->table_location().empty()) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the catalog reports no location for " + rel.qualified_name() +
                                     ", so data files cannot be addressed"});
  }
  schema_ = std::move(*schema);
  relation_name_ = rel.qualified_name();
  table_exists_ = true;
  return {};
}

std::expected<Position, Error> IcebergSink::read_watermark() {
  auto loaded = catalog_->load();
  if (!loaded) return std::unexpected(loaded.error());
  watermark_ = Position();
  if (!loaded->metadata) return watermark_;
  // The table exists, which is all `advance_watermark` needs to know: an idle advance commits a
  // snapshot with no data files, so it needs no column layout at all.
  //
  // What it must NOT do is synthesise a `schema_`. An earlier version did, filling in the Iceberg
  // fields from the table metadata but leaving `parquet` empty — and every write after a restart
  // then built a ParquetWriter with ZERO columns, producing files with `columns: 0` that pyarrow
  // reported cheerfully and Iceberg's reader died on. `schema_` comes from `schema_for(rel)` and
  // nowhere else, so it is always paired with the Parquet specs that match it.
  table_exists_ = true;
  if (loaded->metadata->current_snapshot_id == -1) return watermark_;

  // The watermark lives in the CURRENT snapshot's summary, found by id rather than by taking
  // the last element: the snapshot list is not required to be ordered, and reading an older
  // snapshot's watermark would replay everything since.
  for (const auto& snap : loaded->metadata->snapshots) {
    if (snap.snapshot_id != loaded->metadata->current_snapshot_id) continue;
    const auto [text, kind_text] = iceberg::watermark_from_summary(snap);
    if (text.empty()) return watermark_;  // a table somebody else created
    if (kind_text.empty()) {
      return std::unexpected(Error{ErrorClass::sink_connectivity,
                                   "the current snapshot records a position but not its kind, "
                                   "so it cannot be compared safely"});
    }
    auto parsed = Position::parse(static_cast<PositionKind>(std::stoi(kind_text)), text);
    if (!parsed) {
      return std::unexpected(Error{ErrorClass::sink_connectivity,
                                   "the snapshot's recorded position '" + text +
                                       "' did not parse. Reading it as unset would replay the "
                                       "entire history as duplicates, so it is refused"});
    }
    watermark_ = *parsed;
    return watermark_;
  }
  return watermark_;
}

std::expected<void, Error> IcebergSink::commit_snapshot(
    const std::vector<iceberg::DataFileMeta>& data,
    const std::vector<iceberg::DataFileMeta>& deletes, const Position& watermark,
    const std::set<std::string>& removed) {
  // Optimistic concurrency: re-read, rebuild, CAS, and retry a lost race. The data files are
  // already durable and are simply re-listed, so a retry copies nothing.
  for (int attempt = 0; attempt < 8; ++attempt) {
    auto base = catalog_->load();
    if (!base) return std::unexpected(base.error());

    iceberg::TableMetadata next = base->metadata.value_or(iceberg::TableMetadata{});
    if (!base->metadata) {
      next.table_uuid = cfg_.table_uuid.empty() ? "00000000-0000-4000-8000-000000000000"
                                                : cfg_.table_uuid;
      next.location = catalog_->table_location();
      next.fields = schema_->fields;
      next.last_column_id = schema_->last_column_id;
    }
    // A NEW sequence number per commit, always. The delete files written at this number apply
    // to every data file below it and to none at it — which is precisely what lets the
    // replacement rows in this same commit survive their own deletes.
    const std::int64_t seq = next.last_sequence_number + 1;
    const std::int64_t snap_id = snapshot_id_for(pipeline_id_, watermark.ordinal(), seq);

    std::vector<iceberg::ManifestMeta> manifests;
    // Every manifest still live from earlier snapshots is carried forward. A snapshot lists ALL
    // live manifests, not just its own — omitting the old ones is the mistake that makes a
    // table appear to lose every previous row on the second commit.
    if (base->metadata && base->metadata->current_snapshot_id != -1) {
      bool found_parent = false;
      for (const auto& snap : base->metadata->snapshots) {
        if (snap.snapshot_id != base->metadata->current_snapshot_id) continue;
        found_parent = true;
        auto prior = iceberg::read_manifest_list(files_, cfg_, snap.manifest_list);
        if (!prior) return std::unexpected(prior.error());
        manifests = std::move(*prior);
      }
      // A table with a current snapshot MUST yield its manifests, and they must be non-empty.
      // Carrying nothing forward does not fail — it commits a snapshot that silently drops
      // every row written before it, which is how a REST-catalog table came out holding only
      // the five rows of its most recent batch.
      if (!found_parent) {
        return std::unexpected(Error{
            ErrorClass::sink_apply,
            "the table's current snapshot " +
                std::to_string(base->metadata->current_snapshot_id) +
                " is not in the snapshot list the catalog returned, so its manifests cannot be "
                "carried forward. Committing would drop every row written before it"});
      }
      if (manifests.empty()) {
        return std::unexpected(Error{
            ErrorClass::sink_apply,
            "the current snapshot's manifest list resolved to nothing. Committing would drop "
            "every row written before it, so it is refused"});
      }
    }

    const auto prefix = cfg_.table_prefix();

    // Any carried-forward manifest that lists a removed file is rewritten in place of the
    // original: its entry becomes DELETED and the rest become EXISTING, keeping their own data
    // sequence numbers. Manifests that list none are carried forward untouched, so the cost is
    // proportional to the files actually affected rather than to the table.
    if (!removed.empty()) {
      std::vector<iceberg::ManifestMeta> rebuilt;
      int rewrites = 0;
      for (const auto& m : manifests) {
        if (m.content != 0) {  // a delete manifest lists no data files
          rebuilt.push_back(m);
          continue;
        }
        auto body = files_.get_object(iceberg::object_key_for(m.path));
        if (!body) return std::unexpected(body.error());
        if (!*body) {
          return std::unexpected(Error{
              ErrorClass::sink_apply,
              "manifest " + m.path +
                  " is listed by the current snapshot but is not in the store, so the files it "
                  "lists cannot be rewritten. Carrying it forward unchanged would keep a file this "
                  "commit is removing"});
        }
        auto entries = iceberg::parse_manifest(**body);
        if (!entries) return std::unexpected(entries.error());
        bool touched = false;
        std::vector<iceberg::ManifestEntry> next_entries;
        for (auto& e : *entries) {
          // Already dead: a rewrite need not carry it, and a reader ignores DELETED entries in
          // scans anyway — they exist only to record what a snapshot removed.
          if (static_cast<iceberg::EntryStatus>(e.status) == iceberg::EntryStatus::deleted) {
            continue;
          }
          if (removed.count(e.file.path) != 0) {
            e.status = static_cast<std::int32_t>(iceberg::EntryStatus::deleted);
            touched = true;
          } else {
            e.status = static_cast<std::int32_t>(iceberg::EntryStatus::existing);
          }
          next_entries.push_back(std::move(e));
        }
        if (!touched) {
          rebuilt.push_back(m);
          continue;
        }
        // Every entry dead means the manifest holds nothing; dropping it is the same statement as
        // writing one full of DELETED entries, and cheaper for every later reader.
        bool any_live = false;
        for (const auto& e : next_entries) {
          any_live = any_live ||
                     static_cast<iceberg::EntryStatus>(e.status) != iceberg::EntryStatus::deleted;
        }
        if (!any_live) {
          ++rewrites;
          continue;
        }
        auto rewritten = iceberg::write_manifest_entries(next_entries, snap_id);
        if (!rewritten) return std::unexpected(rewritten.error());
        const auto name = iceberg::manifest_name(snap_id, 100 + rewrites, false);
        if (auto r = files_.put_object(prefix + "/metadata/" + name, *rewritten); !r) {
          return std::unexpected(r.error());
        }
        rebuilt.push_back(iceberg::describe_manifest_entries(
            next_entries, catalog_->table_location() + "/metadata/" + name,
            static_cast<std::int64_t>(rewritten->size()), snap_id));
        ++rewrites;
      }
      if (rewrites == 0) {
        // Nothing listed the files this commit claims to remove. Committing anyway would report a
        // rewrite that did not happen and leave the old rows visible.
        return std::unexpected(Error{
            ErrorClass::sink_apply,
            "this commit removes " + std::to_string(removed.size()) +
                " data file(s), but no manifest in the current snapshot lists any of them. "
                "Committing would leave the rows they hold visible"});
      }
      manifests = std::move(rebuilt);
    }

    const auto write_group = [&](const std::vector<iceberg::DataFileMeta>& files, bool is_delete)
        -> std::expected<void, Error> {
      if (files.empty()) return {};
      auto body = iceberg::write_manifest(files, snap_id, seq);
      if (!body) return std::unexpected(body.error());
      const auto name = iceberg::manifest_name(snap_id, 0, is_delete);
      const auto key = prefix + "/metadata/" + name;
      if (auto r = files_.put_object(key, *body); !r) return std::unexpected(r.error());
      manifests.push_back(iceberg::describe_manifest(
          files, catalog_->table_location() + "/metadata/" + name,
          static_cast<std::int64_t>(body->size()), snap_id, seq));
      return {};
    };
    if (auto r = write_group(data, false); !r) return std::unexpected(r.error());
    if (auto r = write_group(deletes, true); !r) return std::unexpected(r.error());

    auto list_body = iceberg::write_manifest_list(manifests);
    if (!list_body) return std::unexpected(list_body.error());
    const auto list_name = iceberg::manifest_list_name(snap_id);
    if (auto r = files_.put_object(prefix + "/metadata/" + list_name, *list_body); !r) {
      return std::unexpected(r.error());
    }

    iceberg::Snapshot snap;
    snap.snapshot_id = snap_id;
    snap.parent_snapshot_id =
        base->metadata ? std::max<std::int64_t>(base->metadata->current_snapshot_id, 0) : 0;
    snap.sequence_number = seq;
    snap.timestamp_ms = now_ms();
    snap.manifest_list = catalog_->table_location() + "/metadata/" + list_name;
    snap.schema_id = next.current_schema_id;
    // The watermark, committing atomically with the data. This is invariant 2, restored.
    snap.summary = {{iceberg::kWatermarkKey, watermark.to_string()},
                    {iceberg::kWatermarkKindKey,
                     std::to_string(static_cast<int>(watermark.kind()))},
                    {"lightbytes.pipeline", pipeline_id_}};
    next.snapshots.push_back(std::move(snap));
    next.current_snapshot_id = snap_id;
    next.last_sequence_number = seq;
    next.last_updated_ms = now_ms();
    if (!base->metadata_location.empty()) {
      next.metadata_log.emplace_back(base->metadata ? base->metadata->last_updated_ms : 0,
                                     base->metadata_location);
    }

    auto outcome = catalog_->commit(*base, next);
    if (!outcome) return std::unexpected(outcome.error());
    if (*outcome == iceberg::CommitOutcome::committed) return {};
    // Lost the race. Not an error — re-read and rebuild from the new base.
  }
  return std::unexpected(Error{ErrorClass::sink_apply,
                               "could not commit an Iceberg snapshot after 8 attempts; another "
                               "writer is committing continuously to " +
                                   relation_name_});
}

std::expected<void, Error> IcebergSink::check_delete_mode_matches_table() {
  if (delete_mode_checked_) return {};
  auto live = read_live_files();
  if (!live) return std::unexpected(live.error());
  const bool position_mode = cfg_.delete_mode == "position";
  const bool cow_mode = cfg_.delete_mode == "copy-on-write";
  const bool has_equality = !live->equality_deletes.empty();
  const bool has_position = !live->position_deletes.empty();
  if (cow_mode && (has_equality || has_position)) {
    return std::unexpected(Error{
        ErrorClass::config,
        relation_name_ +
            " already holds delete files, so sink.iceberg.delete_mode = \"copy-on-write\" cannot "
            "be honoured: the table would still need a reader that resolves them, which is what "
            "this mode exists to avoid. Rebuild the table with `resync --table` under the new "
            "mode"});
  }
  if (position_mode && has_equality) {
    return std::unexpected(Error{
        ErrorClass::config,
        relation_name_ + " already holds equality-delete files, so sink.iceberg.delete_mode = "
                         "\"position\" cannot be honoured: reading the table would still need "
                         "equality-delete support, which is what this mode exists to avoid. Either "
                         "keep delete_mode = \"equality\", or rebuild the table with `resync "
                         "--table` under the new mode"});
  }
  if (!position_mode && has_position) {
    return std::unexpected(Error{
        ErrorClass::config,
        relation_name_ + " already holds position-delete files, so switching to delete_mode = "
                         "\"" + cfg_.delete_mode +
            "\" would leave the table needing both kinds. Either keep delete_mode = "
            "\"position\", or rebuild the table with `resync --table`"});
  }
  delete_mode_checked_ = true;
  return {};
}

std::expected<iceberg::LiveFiles, Error> IcebergSink::read_live_files() {
  auto base = catalog_->load();
  if (!base) return std::unexpected(base.error());
  if (!base->metadata || base->metadata->current_snapshot_id == -1) return iceberg::LiveFiles{};

  const iceberg::Snapshot* current = nullptr;
  for (const auto& snap : base->metadata->snapshots) {
    if (snap.snapshot_id == base->metadata->current_snapshot_id) current = &snap;
  }
  if (current == nullptr) {
    // The same guard `commit_snapshot` makes, for the same reason: a current snapshot that is not
    // in the list means the metadata is inconsistent, and proceeding would locate keys against a
    // partial view of the table — which retires nothing and reads as a delete that did not happen.
    return std::unexpected(Error{
        ErrorClass::sink_apply,
        "the table's current snapshot " + std::to_string(base->metadata->current_snapshot_id) +
            " is not in the snapshot list the catalog returned, so its files cannot be listed"});
  }
  auto manifests = iceberg::read_manifest_list(files_, cfg_, current->manifest_list);
  if (!manifests) return std::unexpected(manifests.error());

  std::vector<iceberg::ManifestEntry> entries;
  for (const auto& m : *manifests) {
    auto body = files_.get_object(iceberg::object_key_for(m.path));
    if (!body) return std::unexpected(body.error());
    if (!*body) {
      return std::unexpected(Error{ErrorClass::sink_apply,
                                   "manifest " + m.path +
                                       " is listed by the current snapshot but is not in the "
                                       "store. Treating it as empty would drop the files it lists"});
    }
    auto parsed = iceberg::parse_manifest(**body);
    if (!parsed) return std::unexpected(parsed.error());
    entries.insert(entries.end(), parsed->begin(), parsed->end());
  }
  return iceberg::live_files(entries);
}

std::expected<std::map<std::string, iceberg::RowLocation>, Error> IcebergSink::locate_keys(
    const std::vector<std::string>& keys, const std::vector<std::string>& first_values) {
  std::map<std::string, iceberg::RowLocation> found;
  if (keys.empty()) return found;

  auto live = read_live_files();
  if (!live) return std::unexpected(live.error());
  if (live->data.empty()) return found;

  // Pruning uses ONE key column: the first of the replica identity. A composite key's remaining
  // columns still have to match inside the file, which `index_by_key` does — pruning on a prefix
  // is sound because a file that cannot contain the prefix cannot contain the whole key.
  const auto& key_specs = schema_->parquet;
  std::size_t first_key_index = key_specs.size();
  for (std::size_t i = 0; i < key_specs.size(); ++i) {
    if (!schema_->equality_ids.empty() && key_specs[i].field_id == schema_->equality_ids.front()) {
      first_key_index = i;
    }
  }
  if (first_key_index == key_specs.size()) {
    return std::unexpected(Error{ErrorClass::internal,
                                 "the relation schema has no column for its first key field id"});
  }
  auto candidates =
      iceberg::candidates_for_keys(live->data, schema_->equality_ids.front(),
                                   key_specs[first_key_index].type,
                                   key_specs[first_key_index].scale, first_values);
  if (!candidates) return std::unexpected(candidates.error());

  // Positions already retired, so a row is not deleted twice.
  std::set<iceberg::DeletedPosition> already;
  for (const auto& file : live->position_deletes) {
    auto body = files_.get_object(iceberg::object_key_for(file.path));
    if (!body) return std::unexpected(body.error());
    if (!*body) continue;  // an orphan from a killed run; its snapshot never committed
    auto reader = format::ParquetReader::open(**body);
    if (!reader) return std::unexpected(reader.error());
    auto rows = reader->read_all();
    if (!rows) return std::unexpected(rows.error());
    auto pairs = iceberg::parse_position_deletes(*rows);
    if (!pairs) return std::unexpected(pairs.error());
    for (auto& p : *pairs) already.insert(std::move(p));
  }

  std::vector<std::size_t> key_indices;
  for (const auto id : schema_->equality_ids) {
    for (std::size_t i = 0; i < key_specs.size(); ++i) {
      if (key_specs[i].field_id == id) key_indices.push_back(i);
    }
  }

  for (const auto& file : *candidates) {
    auto body = files_.get_object(iceberg::object_key_for(file.path));
    if (!body) return std::unexpected(body.error());
    if (!*body) continue;
    auto reader = format::ParquetReader::open(**body);
    if (!reader) return std::unexpected(reader.error());
    auto rows = reader->read_all();
    if (!rows) return std::unexpected(rows.error());
    auto index = iceberg::index_by_key(*rows, key_indices, keys);
    if (!index) return std::unexpected(index.error());
    for (auto& [key, where] : *index) {
      if (already.count({file.path, where.position}) != 0) continue;
      auto located = where;
      located.file_path = file.path;
      // A key present in more than one live file means an earlier delete did not land. Retiring
      // only one copy leaves the other visible, so both are recorded and both get a delete.
      auto [it, fresh] = found.try_emplace(key, located);
      if (!fresh) it->second.also_in.push_back({file.path, where.position});
    }
  }
  return found;
}

std::expected<ApplyStats, Error> IcebergSink::apply(const std::vector<BatchPtr>& batches) {
  ApplyStats stats;
  stats.watermark = watermark_;
  if (batches.empty()) return stats;

  // One relation per table, which is what an Iceberg table is. A second relation would need
  // its own table and its own catalog entry.
  const RelationInfo* rel = nullptr;
  std::vector<const ColumnBatch*> live;
  Position furthest = watermark_;
  for (const auto& b : batches) {
    if (b->empty()) continue;
    if (!watermark_.unset() && b->last_lsn().value <= watermark_.ordinal()) continue;
    if (rel == nullptr) {
      rel = &b->relation();
    } else if (rel->qualified_name() != b->relation().qualified_name()) {
      return std::unexpected(Error{
          ErrorClass::config,
          "the Iceberg sink writes one table, but this pipeline carries both " +
              rel->qualified_name() + " and " + b->relation().qualified_name() +
              ". Configure one pipeline per table, or narrow [tables] include"});
    }
    live.push_back(b.get());
    stats.rows_in += b->rows();
    const auto pos =
        b->commit_position().unset() ? Position::pg(b->last_lsn()) : b->commit_position();
    if (furthest.unset() || pos.ordinal() > furthest.ordinal()) furthest = pos;
  }
  if (rel == nullptr) return stats;
  if (auto r = ensure_target_table(*rel); !r) return std::unexpected(r.error());
  if (auto r = check_delete_mode_matches_table(); !r) return std::unexpected(r.error());

  auto& cache = images_[rel->oid];
  auto rows = collapse_for_iceberg(*rel, live, cache.rows);

  // Any unresolved placeholder stops the apply. Writing NULL over a value we cannot see is the
  // one thing invariant 3 exists to prevent, and there is no table to read the value back from.
  for (const auto& row : rows) {
    if (row.unresolved.empty()) continue;
    std::string cols;
    for (const auto c : row.unresolved) {
      if (!cols.empty()) cols += ", ";
      cols += rel->columns[c].name;
    }
    return std::unexpected(Error{
        ErrorClass::data_quality,
        rel->qualified_name() + " sent an unchanged-TOAST placeholder for column(s) " + cols +
            " on a key this process has not seen in full (" + row.key_values.front() +
            "). Merge-on-read replaces whole rows, so writing NULL there would destroy the "
            "stored value. Either update those columns together with the rest of the row, or "
            "set REPLICA IDENTITY FULL on the source table."});
  }

  const auto prefix = cfg_.table_prefix();
  const std::int64_t provisional_seq = 1;  // only used for the file name; the commit re-derives
  const auto snap_hint = snapshot_id_for(pipeline_id_, furthest.ordinal(), provisional_seq);

  // --- the data file: every surviving non-deleted row, typed --------------------
  std::vector<iceberg::DataFileMeta> data_files;
  std::int64_t inserted = 0;
  {
    format::ParquetWriter w(schema_->parquet, format::ParquetWriter::Compression::zstd);
    // Kept so the file's key bounds are computed from exactly the rows that went into it. Deriving
    // them from anything else — the batch, the collapsed set before deletes were dropped — would
    // produce a bound wider or narrower than the file, and a narrow bound loses rows silently.
    std::vector<std::vector<std::optional<std::string>>> written;
    for (const auto& row : rows) {
      if (row.deleted) continue;
      std::vector<const std::string*> ptrs;
      for (const auto& cell : row.cells) ptrs.push_back(cell ? &*cell : nullptr);
      if (auto r = w.append_row(ptrs); !r) return std::unexpected(r.error());
      written.push_back(row.cells);
      ++inserted;
    }
    if (inserted > 0) {
      const auto body = w.finish();
      if (body.empty()) {
        return std::unexpected(Error{ErrorClass::internal,
                                     "the Parquet writer produced nothing for " +
                                         rel->qualified_name() +
                                         ", which means it was built with no columns"});
      }
      const auto name = iceberg::data_file_name(snap_hint, 0, false);
      if (auto r = files_.put_object(prefix + "/data/" + name, body); !r) {
        return std::unexpected(r.error());
      }
      iceberg::DataFileMeta meta{.content = iceberg::FileContent::data,
                                 .path = catalog_->table_location() + "/data/" + name,
                                 .record_count = inserted,
                                 .file_size = static_cast<std::int64_t>(body.size())};
      // Key bounds. Every engine prunes on them, and they are what lets this sink answer "which
      // file holds this key?" without reading every file — see the delete-mode note in the header.
      if (auto b = iceberg::compute_bounds(*schema_, schema_->equality_ids, written, meta); !b) {
        return std::unexpected(b.error());
      }
      data_files.push_back(std::move(meta));
    }
  }

  // --- the delete file: how a retired row is expressed ---------------------------
  //
  // `equality` names the KEY and lets the reader anti-join. `position` names the (file, row) the
  // key currently occupies, which costs a read of the table but is far cheaper and more portable to
  // query. The two are interchangeable to a reader and are never mixed within one table, because
  // `delete_mode` cannot change once a table has data.
  std::vector<iceberg::DataFileMeta> delete_files;
  std::set<std::string> removed_files;
  const bool position_mode = cfg_.delete_mode == "position";
  const bool cow_mode = cfg_.delete_mode == "copy-on-write";
  {
    // The keys being retired: everything that was deleted, and everything that changed (an update
    // is delete-then-insert under merge-on-read). A key new in this batch has nothing to retire.
    std::vector<std::string> retiring;
    std::vector<std::string> first_values;
    std::vector<const IcebergRow*> retiring_rows;
    for (const auto& row : rows) {
      if (!row.deleted && !row.needs_delete) continue;
      retiring.push_back(row.key);
      // The first key column's raw value, which is what a manifest bound describes. Taken from
      // `key_values` rather than parsed back out of the encoded key — one decode fewer, and a
      // decode of the key format is the sort of thing that drifts.
      first_values.push_back(row.key_values.empty() ? std::string() : row.key_values.front());
      retiring_rows.push_back(&row);
    }

    if (cow_mode && !retiring.empty()) {
      // Copy-on-write: no delete file at all. Every data file holding a retired row is read,
      // rewritten without those rows, and marked DELETED in the new manifest. The result is a
      // table with no delete files, readable by anything that reads Parquet — which is the entire
      // trade, paid for in write amplification proportional to file size.
      auto located = locate_keys(retiring, first_values);
      if (!located) return std::unexpected(located.error());

      // Grouped by file, because a file is rewritten once however many of its rows go.
      std::map<std::string, std::set<std::int64_t>> by_file;
      for (const auto& key : retiring) {
        const auto it = located->find(key);
        if (it == located->end()) continue;  // nothing in the table to retire
        by_file[it->second.file_path].insert(it->second.position);
        for (const auto& [path, pos] : it->second.also_in) by_file[path].insert(pos);
      }

      int task = 1;
      for (const auto& [path, positions] : by_file) {
        auto body = files_.get_object(iceberg::object_key_for(path));
        if (!body) return std::unexpected(body.error());
        if (!*body) {
          return std::unexpected(Error{
              ErrorClass::sink_apply,
              "data file " + path +
                  " holds rows this commit retires but is not in the store. Skipping it would "
                  "leave those rows visible for as long as the file is listed"});
        }
        auto reader = format::ParquetReader::open(**body);
        if (!reader) return std::unexpected(reader.error());
        auto all = reader->read_all();
        if (!all) return std::unexpected(all.error());

        format::ParquetWriter rw(schema_->parquet, format::ParquetWriter::Compression::zstd);
        std::vector<std::vector<std::optional<std::string>>> kept;
        for (std::size_t i = 0; i < all->size(); ++i) {
          if (positions.count(static_cast<std::int64_t>(i)) != 0) continue;
          std::vector<const std::string*> ptrs;
          for (const auto& cell : (*all)[i]) ptrs.push_back(cell ? &*cell : nullptr);
          if (auto r = rw.append_row(ptrs); !r) return std::unexpected(r.error());
          kept.push_back((*all)[i]);
        }
        // A file whose every row went is simply removed; writing an empty replacement would be a
        // valid Parquet file that some readers refuse and that carries no rows either way.
        if (!kept.empty()) {
          const auto rewritten = rw.finish();
          if (rewritten.empty()) {
            return std::unexpected(Error{ErrorClass::internal,
                                         "the copy-on-write rewriter produced nothing for " +
                                             rel->qualified_name()});
          }
          const auto name = iceberg::data_file_name(snap_hint, task, false);
          if (auto r = files_.put_object(prefix + "/data/" + name, rewritten); !r) {
            return std::unexpected(r.error());
          }
          iceberg::DataFileMeta meta{
              .content = iceberg::FileContent::data,
              .path = catalog_->table_location() + "/data/" + name,
              .record_count = static_cast<std::int64_t>(kept.size()),
              .file_size = static_cast<std::int64_t>(rewritten.size())};
          if (auto b = iceberg::compute_bounds(*schema_, schema_->equality_ids, kept, meta); !b) {
            return std::unexpected(b.error());
          }
          data_files.push_back(std::move(meta));
        }
        removed_files.insert(path);
        ++task;
      }
    } else if (position_mode && !retiring.empty()) {
      auto located = locate_keys(retiring, first_values);
      if (!located) return std::unexpected(located.error());

      // Sorted by (file_path, pos), which the spec requires of a position-delete file: a reader is
      // entitled to merge-join it against the data file rather than build a hash set.
      std::vector<iceberg::DeletedPosition> pairs;
      for (const auto& key : retiring) {
        const auto it = located->find(key);
        // A key we cannot find is not an error. It is what happens when the row was already
        // retired, or was inserted and deleted without ever being committed — and there is nothing
        // to delete. Emitting an equality delete instead would break the portability that is the
        // entire reason for this mode.
        if (it == located->end()) continue;
        pairs.push_back({it->second.file_path, it->second.position});
        for (const auto& [path, pos] : it->second.also_in) pairs.push_back({path, pos});
      }
      std::sort(pairs.begin(), pairs.end());
      pairs.erase(std::unique(pairs.begin(), pairs.end(),
                              [](const auto& a, const auto& b) {
                                return a.path == b.path && a.position == b.position;
                              }),
                  pairs.end());

      if (!pairs.empty()) {
        format::ParquetWriter w(iceberg::position_delete_columns(),
                                format::ParquetWriter::Compression::zstd);
        for (const auto& p : pairs) {
          const std::string pos = std::to_string(p.position);
          const std::vector<const std::string*> ptrs = {&p.path, &pos};
          if (auto r = w.append_row(ptrs); !r) return std::unexpected(r.error());
        }
        const auto body = w.finish();
        if (body.empty()) {
          return std::unexpected(Error{ErrorClass::internal,
                                       "the position-delete writer produced nothing for " +
                                           rel->qualified_name()});
        }
        const auto name = iceberg::data_file_name(snap_hint, 0, true);
        if (auto r = files_.put_object(prefix + "/data/" + name, body); !r) {
          return std::unexpected(r.error());
        }
        // No equality_ids: a position delete names rows, not keys, and Iceberg reads the presence
        // of equality_ids as the signal that a delete file is the other kind.
        delete_files.push_back({.content = iceberg::FileContent::position_deletes,
                                .path = catalog_->table_location() + "/data/" + name,
                                .record_count = static_cast<std::int64_t>(pairs.size()),
                                .file_size = static_cast<std::int64_t>(body.size())});
      }
    } else if (!retiring.empty()) {
      std::vector<format::ColumnSpec> key_specs;
      for (const auto id : schema_->equality_ids) {
        for (const auto& spec : schema_->parquet) {
          if (spec.field_id == id) key_specs.push_back(spec);
        }
      }
      format::ParquetWriter w(std::move(key_specs), format::ParquetWriter::Compression::zstd);
      std::int64_t deleted = 0;
      for (const auto* row : retiring_rows) {
        std::vector<const std::string*> ptrs;
        for (const auto& v : row->key_values) ptrs.push_back(&v);
        if (auto r = w.append_row(ptrs); !r) return std::unexpected(r.error());
        ++deleted;
      }
      const auto body = w.finish();
      if (body.empty()) {
        return std::unexpected(Error{ErrorClass::internal,
                                     "the equality-delete writer produced nothing for " +
                                         rel->qualified_name() + "; its key columns are missing"});
      }
      const auto name = iceberg::data_file_name(snap_hint, 0, true);
      if (auto r = files_.put_object(prefix + "/data/" + name, body); !r) {
        return std::unexpected(r.error());
      }
      delete_files.push_back({.content = iceberg::FileContent::equality_deletes,
                              .path = catalog_->table_location() + "/data/" + name,
                              .record_count = deleted,
                              .file_size = static_cast<std::int64_t>(body.size()),
                              .equality_ids = schema_->equality_ids});
    }
  }

  if (data_files.empty() && delete_files.empty() && removed_files.empty()) return stats;
  if (auto r = commit_snapshot(data_files, delete_files, furthest, removed_files); !r) {
    return std::unexpected(r.error());
  }

  // Only now: the cache records what is durable. Updating it before the commit would let a
  // failed apply resolve a later mask from a row that was never written.
  for (auto& row : rows) {
    if (row.deleted) {
      cache.rows.erase(row.key);
    } else {
      cache.rows.insert_or_assign(row.key, row.cells);
    }
  }
  // Bounded. An unbounded map keyed on every row ever seen is a memory leak shaped like a
  // cache; dropping entries only costs a loud error later, never correctness.
  while (cache.rows.size() > kLastImageCacheKeys) cache.rows.erase(cache.rows.begin());

  watermark_ = furthest;
  stats.watermark = watermark_;
  stats.rows_applied = stats.rows_in;
  stats.batches = live.size();
  return stats;
}

std::expected<void, Error> IcebergSink::advance_watermark(const Position& pos) {
  if (pos.unset()) return {};
  if (!watermark_.unset() && pos.ordinal() <= watermark_.ordinal()) return {};
  if (!table_exists_) {
    // An ERROR, not a quiet success. This returned `{}` in the first version and it was wrong in
    // precisely the way `ISink` warns about: the pipeline treats success as "durable" and
    // advances the slot, so the slot moved past a position the table never recorded — and the
    // next start's invalidation check correctly reported that something outside the pipeline had
    // moved its slot. Failure here is treated as a deferral and costs nothing but a retry.
    return std::unexpected(Error{
        ErrorClass::sink_apply,
        "the Iceberg table does not exist yet, so there is no snapshot to record a position in. "
        "The watermark advances with the first applied batch"});
  }
  // A snapshot carrying no data files, purely to move the watermark. That IS what invariant 2
  // costs here: the watermark's only atomic home is a snapshot summary, so recording progress
  // means committing a snapshot. `idle_watermark_interval()` is long for exactly this reason,
  // and the table sets an expiry policy so a maintenance job can trim them.
  if (auto r = commit_snapshot({}, {}, pos); !r) return std::unexpected(r.error());
  watermark_ = pos;
  return {};
}

}  // namespace lb::sink
