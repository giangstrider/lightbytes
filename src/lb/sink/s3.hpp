#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "lb/sink/journal.hpp"
#include "lb/sink/s3_client.hpp"
#include "lb/sink/sink.hpp"

namespace lb::sink {

// Object-store sink: a change journal published as Parquet, plus one small
// progress object.
//
// ============================ THE READER CONTRACT ============================
//
// S3 has no transaction spanning "the data objects" and "the progress object", so
// invariant 2 — data and its progress record commit together — cannot hold
// literally here. What replaces it is an ordering rule plus a contract the reader
// must honour, and both halves are load-bearing:
//
//   1. Data objects are written FIRST, the progress object LAST. A crash between
//      them leaves objects whose rows sit *above* the recorded watermark.
//   2. A replay does NOT necessarily reproduce the same object names. Batch
//      boundaries depend on seal timing, so a re-run can produce differently named
//      objects covering overlapping position ranges. File-name determinism is a
//      within-a-run property, not a cross-crash one, and anything that relies on
//      it for exactly-once is relying on luck.
//   3. Therefore the reader is the deduplicating authority, and the rule is:
//
//        - a row's identity is (relation, _LB_LSN, _LB_TXN_SEQ);
//        - the committed prefix is exactly the rows whose _LB_LSN is at or below
//          `last_applied_commit_lsn` in the progress object — rows above it may be
//          duplicated or incomplete and must be ignored;
//        - to reconstruct a table, keep the row with the greatest
//          (_LB_LSN, _LB_TXN_SEQ) per primary key, drop it if _LB_OP is 'D', and
//          resolve any column whose _LB_UNCHANGED flag is '1' from that key's
//          previous surviving version.
//
// The rig does not assert this contract in prose; its verifier executes it in
// pyarrow and compares the reconstructed table against the source. A contract
// that is only written down is a contract nobody has tested.
//
// Deletion is never performed here (invariant 6): retention is an S3 lifecycle
// policy the operator owns, not something this sink decides.
class S3Sink final : public ISink {
 public:
  static std::expected<S3Sink, Error> open(S3Config s3, std::string prefix,
                                           std::string pipeline_id);

  std::expected<void, Error> ensure_metadata() override;
  std::expected<Position, Error> read_watermark() override;
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;
  std::expected<void, Error> advance_watermark(const Position& pos) override;
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;
  std::string describe() const override;

 private:
  S3Sink(S3Client client, std::string prefix, std::string pipeline_id)
      : client_(std::move(client)),
        prefix_(std::move(prefix)),
        pipeline_id_(std::move(pipeline_id)) {}

  std::expected<void, Error> write_progress(Lsn lsn, std::uint64_t batch_id);

  S3Client client_;
  std::string prefix_;
  std::string pipeline_id_;
  Lsn watermark_;
  std::uint64_t last_batch_id_ = 0;
};

// --- pure helpers, exposed for testing ---

// Stable identity for a relation's shape.
//
// Deliberately NOT `RelationInfo::epoch`: that is an in-process counter that
// restarts at 1, so two runs would file different schemas under the same
// directory and the same schema under different ones. A digest of the column
// names and types is stable across restarts and changes exactly when the shape
// does, which keeps every directory readable as one dataset.
std::string schema_fingerprint(const RelationInfo& rel);

// Where a relation's journal files live:
//   <prefix>/<ns>.<table>/lb_schema=<fingerprint>/
//
// The `key=value` directory is Hive partition syntax on purpose — dataset readers
// expose the fingerprint as a column, so a consumer can filter by shape without
// opening files. It is prefixed rather than called `schema` because the key
// becomes a column name, and a source table with a column of that name would
// collide with it.
std::string relation_prefix(std::string_view prefix, const RelationInfo& rel);

// Object key for one journal file. Positions are zero-padded hex so lexical order
// is position order — listing a prefix comes back chronological for free.
std::string journal_key(std::string_view prefix, const RelationInfo& rel, Lsn first, Lsn last,
                        std::uint64_t batch_id);

// The single object recording how far the destination has durably got.
std::string progress_key(std::string_view prefix, std::string_view pipeline_id);

// Serialises the progress object.
std::string progress_json(std::string_view pipeline_id, Lsn lsn, std::uint64_t batch_id,
                          std::string_view updated_at);

// Reads it back. A document that does not parse, or that lacks the position, is an
// error rather than a zero: guessing zero would republish the entire history as
// duplicates and could also move the watermark backwards.
std::expected<Lsn, Error> parse_progress_json(std::string_view body);

}  // namespace lb::sink
