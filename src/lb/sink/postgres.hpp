#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <set>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lb/batch.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/pg/conn.hpp"
#include "lb/position.hpp"
#include "lb/sink/sink.hpp"

namespace lb::sink {

// One row staged for apply, after per-PK dedup collapsed a key's rows.
//
// `batch`/`row` locate the surviving (newest) row. `cells` exists because
// collapsing rows loses cell state: the survivor may carry unchanged-TOAST for a
// column whose real value was written by one of the rows that were dropped, and
// that value then exists nowhere else — the destination's copy predates this
// group. Such a column is redirected to the superseded row that last carried a
// value. Empty in the common case, so a row that needs no redirect allocates
// nothing.
struct StagedRow {
  struct CellSource {
    std::size_t column;
    std::size_t batch;
    std::size_t row;
  };

  std::size_t batch = 0;
  std::size_t row = 0;
  std::vector<CellSource> cells;

  // Where column `c` should be read from: the redirect if one was recorded,
  // otherwise the surviving row itself.
  std::pair<std::size_t, std::size_t> source_of(std::size_t c) const {
    for (const auto& s : cells) {
      if (s.column == c) return {s.batch, s.row};
    }
    return {batch, row};
  }
};

// Postgres apply sink (DESIGN §9).
//
// Per group-commit batch, in ONE target transaction:
//   dedup per PK (keep last in (lsn, txn_seq)) -> PK-sort -> COPY into an
//   UNLOGGED staging table -> MERGE (PG15+) or DELETE/UPDATE/INSERT (PG13-14)
//   with a CASE that preserves unchanged-TOAST columns -> update the watermark
//   -> COMMIT.
//
// Because data and watermark commit together, "applied" and "recorded as
// applied" cannot disagree: that atomicity is what makes replay idempotent and
// gives the exactly-once effect.
class PostgresSink final : public ISink {
 public:
  static std::expected<PostgresSink, Error> open(const std::string& dsn,
                                                 std::string pipeline_id);

  // Creates the lightbytes schema and apply_progress table if absent.
  std::expected<void, Error> ensure_metadata() override;

  // Additive, catalog-guarded upgrade of an existing progress table.
  std::expected<void, Error> migrate_metadata();

  // Watermark for this pipeline; LSN 0 when nothing has been applied.
  std::expected<Position, Error> read_watermark() override;

  // Applies batches in commit order. Batches at or below the watermark are
  // dropped (replay guard). Returns stats including the new watermark.
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;

  // Moves the recorded watermark forward with no rows attached, and never
  // backwards.
  //
  // ONLY legal when everything at or below `lsn` is already durable here: the
  // watermark is also the replay guard, so recording a position we have not
  // applied would make the guard drop real data. The pipeline calls this from
  // the idle-advance path, where the stream is caught up and nothing is
  // buffered — the same precondition that lets it advance the slot.
  //
  // Without it the progress row freezes while a publication is quiet even though
  // the slot keeps moving, which makes `status` lag meaningless and leaves
  // restart depending on START_REPLICATION clamping start_lsn up to
  // confirmed_flush — the clamp this project deliberately does not rely on.
  std::expected<void, Error> advance_watermark(const Position& pos) override;

  // Creates the destination table if missing, mirroring the source relation's
  // column names and built-in types.
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;

  // Switches this sink into resync mode. Set before the first apply.
  bool set_redirect(RelationRedirect redirect) override {
    redirect_ = std::move(redirect);
    return true;
  }

  std::string describe() const override;

  int server_version_num() const { return server_version_; }
  bool uses_merge() const { return server_version_ >= 150000; }

 private:
  PostgresSink(pg::Conn conn, std::string pipeline_id, int version)
      : conn_(std::move(conn)), pipeline_id_(std::move(pipeline_id)), server_version_(version) {}

  // Where a source relation's rows land, and whether they land at all. Without a
  // redirect both are the identity: the destination mirrors the source's names.
  bool applies(const RelationInfo& rel) const;
  std::string target_ns(const RelationInfo& rel) const;
  std::string target_name(const RelationInfo& rel) const;
  std::string target_relation(const RelationInfo& rel) const;  // quoted "ns"."name"
  std::string staging_name(const RelationInfo& rel) const;

  // Diffs the destination table against the source relation: adds new
  // columns, records source-dropped ones (kept, never written).
  // The destination type for one column: the source's own OID rendered by the
  // destination for a Postgres source, the portable logical type for anything else.
  std::expected<std::string, Error> column_type(const RelationInfo& rel,
                                                const ColumnDescriptor& col);
  std::expected<void, Error> reconcile_columns(const RelationInfo& rel);
  std::expected<void, Error> ensure_staging_table(const RelationInfo& rel);
  std::expected<void, Error> copy_into_staging(const RelationInfo& rel,
                                               const std::vector<const ColumnBatch*>& batches,
                                               const std::vector<StagedRow>& rows);
  std::expected<void, Error> merge_relation(const RelationInfo& rel);
  std::expected<void, Error> exec(const std::string& sql);
  // The PositionKind a source of this kind produces.
  static PositionKind space_for(SourceKind source);

  pg::Conn conn_;
  std::string pipeline_id_;
  std::optional<RelationRedirect> redirect_;
  int server_version_ = 0;
  // The recorded position, WITH its kind. Storing a bare Lsn is what allowed a MySQL
  // binlog ordinal to be read back as a Postgres LSN and silently satisfy the replay
  // guard, discarding rows below it (see docs/STATUS.md).
  Position watermark_;
  // The position space this pipeline's rows live in, learned from the first relation
  // applied. A batch from a different space is a bug, not a comparison.
  PositionKind space_ = PositionKind::none;
  std::map<std::uint32_t, std::uint32_t> staged_epoch_;  // oid -> epoch of staging DDL
  std::map<std::uint32_t, std::set<std::string>> dropped_columns_;
};

// The progress table's definition, in one place: the snapshot path seeds a
// watermark through its own connection and must not create a different shape
// from the one the sink migrates and writes.
std::string_view apply_progress_ddl();

// Escapes one value for COPY ... FROM STDIN (text format).
std::string copy_escape(std::string_view value);

// Collapses the given batches of one relation to one row per replica-identity
// key, keeping the last row in arrival (commit) order and carrying forward a
// source for cells the survivor reports as unchanged-TOAST. Exposed so the
// collapse can be tested without a server; see StagedRow for why it is not a
// plain keep-last.
std::vector<StagedRow> dedup_staged_rows(const RelationInfo& rel,
                                        const std::vector<const ColumnBatch*>& batches,
                                        const std::vector<std::size_t>& batch_indices);

}  // namespace lb::sink
