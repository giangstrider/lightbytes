#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <set>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/iceberg/catalog.hpp"
#include "lb/iceberg/locate.hpp"
#include "lb/iceberg/metadata.hpp"
#include "lb/sink/sink.hpp"

namespace lb::sink {

// Iceberg v2 sink, merge-on-read.
//
// ============================ WHY THIS AND NOT THE S3 SINK ====================
//
// **Invariant 2 holds here literally.** An Iceberg commit is one atomic pointer swap, and a
// snapshot summary carries arbitrary properties — so the watermark rides inside the metadata
// being committed and advances in the same atomic step as the data files. The plain
// object-store sink cannot do that and replaces it with a reader contract that consumers must
// implement. Here `SELECT *` is simply correct.
//
// That is the whole argument for this sink existing, and it is worth stating because the file
// layout underneath is otherwise very similar.
//
// ================================ HOW A BATCH LANDS ===========================
//
// Per relation, per apply:
//   1. collapse to one row per key (last wins), resolving unchanged-TOAST masks — see below;
//   2. write one Parquet data file of the surviving non-deleted rows, typed;
//   3. write one Parquet equality-delete file holding the KEYS of every row that changed or
//      was deleted — an update is expressed as delete-then-insert, which is what
//      merge-on-read means;
//   4. write a data manifest and a delete manifest (a manifest is one content kind, never
//      both), then a manifest list carrying those plus every manifest still live from earlier
//      snapshots;
//   5. commit: compare-and-swap the metadata pointer, with the watermark in the summary.
//
// **Sequence numbers are what make step 3 correct.** A delete file at sequence number S
// applies to data with sequence number < S and not to data at S or later — which is exactly
// why the replacement row, written at the same S as its own delete, survives it. Reusing a
// sequence number, or writing the delete at a lower one, silently either deletes the
// replacement or fails to delete the old version.
//
// **A lost commit is not a failure.** Another writer may have committed since we read, so the
// CAS can lose; the sink re-reads and rebuilds the manifest list from the new base. Data files
// already written are still valid and are re-listed, so nothing is copied twice.
//
// ============================ THE DELETE MODE =================================
//
// `sink.iceberg.delete_mode` selects how an update or a delete is expressed, and it cannot be
// changed once a table has data — readers resolve whatever delete files they find. The three
// modes trade write cost against read cost against portability, and you cannot have all three:
//
//   equality       cheapest write (no read of the table at all), worst read, least portable —
//                  pyiceberg cannot read these files
//   position       medium write (reads the files that could hold the retiring keys), cheap read,
//                  portable to every Iceberg v2 engine
//   copy-on-write  worst write (rewrites a whole file to retire one row), zero read overhead,
//                  readable by anything that reads Parquet
//
// **All three are implemented and rig-verified.** The mode cannot change once a table holds delete
// files, and a configuration that would mix kinds is refused by name at startup — a silent
// fallback leaves an operator believing their table is portable when it is not.
//
// `position` and `copy-on-write` both rest on the same thing: **locating a key that is already in
// the table**. Each apply asks which data files could hold the keys it is retiring, pruning on the
// per-file key bounds this sink writes into every manifest entry, and reads only the survivors.
// Without those bounds it would be a full table scan per apply, which is why they are written
// whatever the mode. Then:
//
//   * `position` writes a delete file naming (file_path, pos) for each retired row. A reader
//     merge-joins it against the data file, which is far cheaper than the anti-join an equality
//     delete needs, and every Iceberg v2 engine can do it — including pyiceberg, which cannot read
//     equality deletes at all.
//   * `copy-on-write` writes no delete file. It rewrites each affected data file without the
//     retired rows and marks the original DELETED in the manifest, which means REWRITING the
//     manifest that listed it: there is no way to un-list a file by appending. A carried-forward
//     entry keeps its **original** data sequence number, and getting that wrong un-applies every
//     delete written before it.
//
// One shortcut that does NOT work, recorded so it is not tried: keeping `(file, position)` in the
// per-key cache and falling back to an equality delete for cold keys. Iceberg permits both kinds
// in one table, so it would function — but a reader then still needs equality-delete support,
// which is the entire thing `position` mode was chosen to avoid.
//
// ========================= THE UNCHANGED-TOAST TRAP ===========================
//
// Merge-on-read replaces whole rows, so a placeholder cell that reached a data file would
// overwrite a real value — the same trap the ClickHouse sink has, for the same reason. That
// sink resolves it in three steps and the middle one is a `FINAL` point lookup against the
// target. **Iceberg has no query engine to ask**, so that step is replaced by the chain below. It
// is now technically possible to read the value back — `locate_keys` does exactly that for the
// other two delete modes — and the note at the end of this comment says why it is not yet wired in.
//
// So the chain is:
//   1. batch-scoped backfill from a superseded version of the same key (free, and covers a hot
//      row updated several times inside one window);
//   2. a bounded per-relation cache of the last full row this process wrote for a key, which
//      covers a row updated repeatedly across batches;
//   3. a **loud error** naming the table, the key and the remedy.
//
// Step 3 is a real limitation and is deliberately not papered over. The cache is
// process-lifetime, so a masked cell arriving for a cold key just after a restart errors. That
// is the correct behaviour under invariant 3 — writing NULL over a value we cannot see is the
// one thing that must never happen — but it means a workload that updates TOASTed columns
// without touching them needs either those columns updated together, or `REPLICA IDENTITY
// FULL`. Reading the previous value out of the table is the natural fix, and everything it needs
// now exists: `locate_keys` already returns the stored row for a key, and the `position` and
// `copy-on-write` modes call it on every apply. Wiring it into the mask chain as a fourth step —
// between the cache and the error — is the obvious next increment and is deliberately NOT done
// yet, because it would change the mask behaviour of the one mode (`equality`) that has been
// verified against a live workload for longest.

class IcebergSink final : public ISink {
 public:
  static std::expected<std::unique_ptr<IcebergSink>, Error> open(const SinkIceberg& cfg,
                                                                 std::string pipeline_id);

  std::expected<void, Error> ensure_metadata() override;
  std::expected<Position, Error> read_watermark() override;
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;
  std::expected<void, Error> advance_watermark(const Position& pos) override;
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;
  bool set_redirect(RelationRedirect) override { return false; }
  std::string describe() const override;
  // The watermark's only atomic home here is a snapshot summary, so recording progress on an
  // idle pipeline means committing a snapshot — there is no cheaper place to put it without
  // giving up invariant 2, which is the entire reason this sink exists. Fifteen minutes keeps
  // that to ~96 snapshots a day rather than ~8600, and the table carries an expiry policy so a
  // maintenance job can trim them.
  //
  // The alternative — refusing to advance while idle — is worse: the source's log is pinned for
  // as long as the pipeline has nothing to do, which is the classic CDC-caused disk-full.
  std::chrono::seconds idle_watermark_interval() const override {
    return std::chrono::seconds(900);
  }

 private:
  IcebergSink(SinkIceberg cfg, std::string pipeline_id,
              std::unique_ptr<iceberg::IcebergCatalog> catalog, S3Client files)
      : cfg_(std::move(cfg)),
        pipeline_id_(std::move(pipeline_id)),
        catalog_(std::move(catalog)),
        files_(std::move(files)) {}

  // One relation's per-key state: the last full row written, for mask resolution across
  // batches. Bounded, because an unbounded map keyed on every row ever seen is a memory leak
  // shaped like a cache.
  struct LastImages {
    std::map<std::string, std::vector<std::optional<std::string>>> rows;
  };

  // `removed` names data files this commit takes out of the table, for `copy-on-write`. Removing a
  // file means REWRITING the manifest that lists it — marking that entry DELETED and every other
  // one EXISTING — and referencing the rewritten manifest in place of the original. There is no
  // way to un-list a file by appending.
  std::expected<void, Error> commit_snapshot(const std::vector<iceberg::DataFileMeta>& data,
                                            const std::vector<iceberg::DataFileMeta>& deletes,
                                            const Position& watermark,
                                            const std::set<std::string>& removed = {});

  // Refuses a configured `delete_mode` that disagrees with the delete files the table already
  // holds. Checked once per process, on the first apply.
  //
  // A reader resolves whatever delete files it finds, so a table carrying both kinds is not
  // corrupt — but it is a table that needs equality-delete support to read, which is exactly what
  // an operator choosing `position` was buying their way out of. Silently mixing them would leave
  // them believing the table is portable when it is not.
  std::expected<void, Error> check_delete_mode_matches_table();

  // The live data and delete files of the current snapshot, read out of its manifests. Empty when
  // the table has no snapshot yet.
  std::expected<iceberg::LiveFiles, Error> read_live_files();

  // Where each of `keys` currently lives, for `position` and `copy-on-write`.
  //
  // Only the files whose key bounds could contain a wanted key are read — that pruning is the
  // whole reason manifest bounds are written, and without it this would be a full table scan on
  // every apply. Positions already retired by an existing position-delete file are excluded, so a
  // row is never deleted twice; deleting it twice is harmless to a reader but makes every
  // subsequent delete file carry the whole history.
  // `first_values` holds each key's FIRST column value, parallel to `keys`. That column is the one
  // a manifest bound describes, and pruning on a prefix is sound: a file that cannot contain the
  // prefix cannot contain the whole key.
  std::expected<std::map<std::string, iceberg::RowLocation>, Error> locate_keys(
      const std::vector<std::string>& keys, const std::vector<std::string>& first_values);

  SinkIceberg cfg_;
  std::string pipeline_id_;
  std::unique_ptr<iceberg::IcebergCatalog> catalog_;
  S3Client files_;
  Position watermark_;
  std::map<std::uint32_t, LastImages> images_;
  // The table exists in the catalog. Enough for `advance_watermark`, which commits a snapshot
  // with no data files and therefore needs no column layout.
  bool table_exists_ = false;
  bool delete_mode_checked_ = false;
  // Set only from `schema_for(rel)`, never reconstructed from table metadata: the Iceberg fields
  // and the Parquet column specs have to travel together, and a version that rebuilt only the
  // former wrote data files with no columns at all.
  std::optional<iceberg::RelationSchema> schema_;
  std::string relation_name_;
};

// --- pure helpers, exposed for testing -------------------------------------------

// One row per key, last wins, with masks resolved as far as the batch and the cache allow.
struct IcebergRow {
  std::string key;                                    // encoded key, for grouping
  std::vector<std::string> key_values;                // the key columns, in key order
  std::vector<std::optional<std::string>> cells;      // full row; nullopt = NULL
  bool deleted = false;
  // Columns still carrying an unresolved placeholder. Non-empty means the apply must fail.
  std::vector<std::size_t> unresolved;
  // True when this key existed before this batch, so it needs an equality delete. A key that
  // is new in this batch does not — emitting one anyway is harmless but writes a delete file
  // per insert, which doubles the file count on an insert-only workload.
  bool needs_delete = false;
};

std::vector<IcebergRow> collapse_for_iceberg(
    const RelationInfo& rel, const std::vector<const ColumnBatch*>& batches,
    const std::map<std::string, std::vector<std::optional<std::string>>>& last_images);

// How many keys the per-relation last-image cache holds before it starts evicting. A cache is
// only a cache if it is bounded.
inline constexpr std::size_t kLastImageCacheKeys = 100000;

}  // namespace lb::sink
