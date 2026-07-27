#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <set>
#include <memory>
#include <string>
#include <vector>

#include "lb/batch.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/pg/conn.hpp"

namespace lb::sink {

struct ApplyStats {
  std::size_t batches = 0;
  std::size_t rows_in = 0;      // rows received
  std::size_t rows_applied = 0; // rows after per-PK dedup
  Lsn watermark;
};

// Resync mode (DESIGN §7, §11): apply exactly one source relation into a
// differently named destination table, and ignore the rest of the stream.
//
// This is what carries a shadow table from the resync snapshot's consistent
// point up to the live pipeline's position, so the swap can be a rename instead
// of a stop-the-world. The live pipeline owns every other relation and keeps
// applying to the real tables throughout.
struct RelationRedirect {
  std::string source_qualified;  // "public.orders" — the only relation applied
  std::string dst_ns;
  std::string dst_name;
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
class PostgresSink {
 public:
  static std::expected<PostgresSink, Error> open(const std::string& dsn,
                                                 std::string pipeline_id);

  // Creates the lightbytes schema and apply_progress table if absent.
  std::expected<void, Error> ensure_metadata();

  // Watermark for this pipeline; LSN 0 when nothing has been applied.
  std::expected<Lsn, Error> read_watermark();

  // Applies batches in commit order. Batches at or below the watermark are
  // dropped (replay guard). Returns stats including the new watermark.
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches);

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
  std::expected<void, Error> advance_watermark(Lsn lsn);

  // Creates the destination table if missing, mirroring the source relation's
  // column names and built-in types.
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel);

  // Switches this sink into resync mode. Set before the first apply.
  void set_redirect(RelationRedirect redirect) { redirect_ = std::move(redirect); }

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
  std::expected<void, Error> reconcile_columns(const RelationInfo& rel);
  std::expected<void, Error> ensure_staging_table(const RelationInfo& rel);
  std::expected<void, Error> copy_into_staging(const RelationInfo& rel,
                                               const std::vector<const ColumnBatch*>& batches,
                                               const std::vector<std::pair<std::size_t, std::size_t>>& rows);
  std::expected<void, Error> merge_relation(const RelationInfo& rel);
  std::expected<void, Error> exec(const std::string& sql);

  pg::Conn conn_;
  std::string pipeline_id_;
  std::optional<RelationRedirect> redirect_;
  int server_version_ = 0;
  Lsn watermark_;
  std::map<std::uint32_t, std::uint32_t> staged_epoch_;  // oid -> epoch of staging DDL
  std::map<std::uint32_t, std::set<std::string>> dropped_columns_;
};

// Escapes one value for COPY ... FROM STDIN (text format).
std::string copy_escape(std::string_view value);

}  // namespace lb::sink
