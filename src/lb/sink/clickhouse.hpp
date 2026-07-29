#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "lb/net/http.hpp"
#include "lb/sink/sink.hpp"

namespace lb::sink {

struct ClickHouseConfig {
  std::string url = "http://127.0.0.1:8123";
  std::string database = "cdc";
  std::string user = "default";
  std::string password;
};

// One row ready to insert: every cell resolved, no placeholders left.
struct CollapsedRow {
  std::string key;                          // joined replica-identity values
  std::vector<std::optional<std::string>> cells;  // nullopt = NULL
  std::uint64_t version = 0;                // commit position
  bool deleted = false;
  // Columns this row could not resolve locally, because the value lives only in
  // the destination. Empty once `resolve_from_target` has filled them.
  std::vector<std::size_t> unresolved;
};

// ClickHouse sink.
//
// The target is a ReplacingMergeTree keyed on the replica identity, versioned by
// the commit position, with a delete flag — so "append with version" and "MERGE
// upsert" are the same batch rendered two ways, and the engine does the
// deduplication a MERGE would otherwise do explicitly.
//
// ========================= THE UNCHANGED-TOAST TRAP =========================
//
// ReplacingMergeTree replaces WHOLE ROWS. There is no read-modify-write and no
// per-column merge. So if an update carrying an unchanged-TOAST placeholder is
// inserted as-is, that row becomes the winning version and the merge DISCARDS the
// row that held the real value — silently destroying user data at some
// unpredictable later time, when a background merge happens to run. It is worse
// than the Postgres failure mode, because `SELECT` looks correct until the merge.
//
// Therefore no placeholder is ever inserted. A masked cell is resolved before the
// row is sent, in three steps:
//
//   1. from an earlier row for the same key in this same apply group;
//   2. failing that, by a single point lookup against the target — one query per
//      relation per apply, `... FINAL WHERE key IN (...)`, which is safe because
//      this sink is the only writer and inserted parts are immediately visible;
//   3. failing that, a loud error naming the table and the remedy.
//
// Step 3 matters: writing NULL for a value we cannot establish is exactly the
// corruption invariant 3 exists to prevent, and "the row is not in the target and
// not in this batch" means the destination is missing history we cannot invent.
class ClickHouseSink final : public ISink {
 public:
  static std::expected<ClickHouseSink, Error> open(ClickHouseConfig cfg, std::string pipeline_id);

  std::expected<void, Error> ensure_metadata() override;
  std::expected<Position, Error> read_watermark() override;
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;
  std::expected<void, Error> advance_watermark(const Position& pos) override;
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;
  std::string describe() const override;

 private:
  ClickHouseSink(ClickHouseConfig cfg, std::string pipeline_id)
      : cfg_(std::move(cfg)), pipeline_id_(std::move(pipeline_id)) {}

  // Runs a statement, expecting no result set.
  std::expected<void, Error> exec(const std::string& sql);
  // Runs a query, returning the body as TabSeparated text.
  std::expected<std::string, Error> query(const std::string& sql);
  // POSTs RowBinary data into a table.
  std::expected<void, Error> insert_rows(const std::string& sql, const std::string& body);
  // Step 2 of the trap: fills whatever the batch could not.
  std::expected<void, Error> resolve_from_target(const RelationInfo& rel,
                                                std::vector<CollapsedRow>& rows);
  std::expected<void, Error> write_progress(Lsn lsn);

  ClickHouseConfig cfg_;
  std::string pipeline_id_;
  net::HttpClient http_;
  Lsn watermark_;
  std::map<std::uint32_t, std::uint32_t> created_epoch_;  // oid -> epoch of the DDL we ran
};

// --- pure helpers, exposed for testing ---

// `CREATE TABLE ... ReplacingMergeTree(_lb_version, _lb_is_deleted) ORDER BY (keys)`.
//
// Every column is String in this version: values arrive as the source's text and
// this sink does not reinterpret them, which is lossless and leaves typing to the
// logical-type work. Key columns are non-nullable because they are the sorting key.
std::string target_ddl(const std::string& database, const RelationInfo& rel);

// The progress table: one row per pipeline, latest wins.
std::string progress_ddl(const std::string& database);

// `INSERT INTO db.tbl (cols) FORMAT RowBinary`, plus a deduplication token derived
// from the batch so a retried insert of the same block is discarded by ClickHouse.
// The token is a bonus, not the exactly-once story — that rests on the engine
// converging identical (key, version) rows.
std::string insert_sql(const std::string& database, const RelationInfo& rel,
                       const std::string& dedup_token);

// RowBinary body for the given rows.
//
// RowBinary rather than a text format because there is no escaping matrix at all:
// a Nullable column is one prefix byte, a String is a varint length and its bytes.
// Text formats need every separator, quote, newline and backslash considered, and
// that is a whole class of bug this does not have.
std::string rowbinary_encode(const RelationInfo& rel, const std::vector<CollapsedRow>& rows);

// Collapses batches to one row per key, keeping the greatest (lsn, txn_seq), and
// back-filling masked cells from earlier rows for the same key.
//
// The collapse is what makes a plain UInt64 version safe: (lsn, txn_seq) does not
// fit in 64 bits, but after collapsing, each (key, commit_lsn) pair appears at most
// once — a transaction's rows for one relation always sit inside a single apply
// group — so the position alone is a total order per key.
std::vector<CollapsedRow> collapse_per_pk(const RelationInfo& rel,
                                          const std::vector<const ColumnBatch*>& batches);

// `SELECT keys, cols FROM db.tbl FINAL WHERE (key tuple) IN (...)` for the rows
// that still carry placeholders.
std::string mask_lookup_sql(const std::string& database, const RelationInfo& rel,
                            const std::vector<CollapsedRow>& rows,
                            const std::vector<std::size_t>& columns);

// Escapes a string for a single-quoted ClickHouse SQL literal.
std::string ch_quote(std::string_view value);

}  // namespace lb::sink
