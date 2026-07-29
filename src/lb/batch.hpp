#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include "lb/lsn.hpp"
#include "lb/position.hpp"
#include "lb/cell.hpp"
#include "lb/relation.hpp"

namespace lb {

// Change operation carried by a batch row.
enum class Op : std::uint8_t { insert = 'I', update = 'U', del = 'D' };

// Per-cell state. NULL, unchanged-TOAST, and "has a value" are three distinct
// states — DESIGN principle 4. Conflating unchanged-TOAST with NULL silently
// overwrites real data in the destination, the classic CDC corruption bug.
enum class CellState : std::uint8_t { value = 0, null = 1, unchanged_toast = 2 };

// Fixed sizing knobs (tail values; the drain controller scales them in v0.2).
struct SealPolicy {
  std::size_t max_rows = 4096;
  std::size_t max_bytes = 8u << 20;
  std::chrono::milliseconds linger{200};
};

// A columnar batch of changes for ONE relation at ONE schema epoch.
//
// Layout per DESIGN §5.2: values live in a single append-only arena; each
// column holds parallel (offset, length) vectors plus a state vector, so the
// per-column data is contiguous and scannable. Row-level metadata (op, LSN,
// txn_seq) is stored once per row, not per cell.
//
// Mutable while building; immutable once sealed. Sealed batches are shared by
// std::shared_ptr so fan-out to multiple sinks is a pointer copy.
class ColumnBatch {
 public:
  ColumnBatch(const RelationInfo& rel, std::uint64_t batch_id);

  // --- building ---

  // Appends one change. `cells` must have exactly column_count() entries;
  // for deletes it is the old (key or full) image. Returns false if the batch
  // is already sealed.
  bool append(Op op, Lsn commit_lsn, std::int64_t commit_ts_us, std::uint32_t txn_seq,
              const std::vector<Cell>& cells);

  bool should_seal(const SealPolicy& policy,
                   std::chrono::steady_clock::time_point now) const;

  // Streamed transactions arrive before their commit LSN is known: chunks are
  // buffered with a placeholder, then stamped when Stream Commit says where
  // the transaction landed.
  void stamp_transaction(Lsn commit_lsn, std::int64_t commit_ts_us);

  // The position this batch's transaction committed at, in the source's own space.
  //
  // Carried on the batch because the sink records progress and only the source knows
  // what a position means: a MySQL position is an ordinal plus a GTID set, and the
  // sink cannot reconstruct the set from row ordinals. Unset means "a Postgres LSN,
  // take it from last_lsn()", which keeps the Pg->Pg path untouched.
  void set_commit_position(Position position) { commit_position_ = std::move(position); }
  const Position& commit_position() const { return commit_position_; }

  void seal() { sealed_ = true; }
  bool sealed() const { return sealed_; }

  // --- reading ---

  std::size_t rows() const { return rows_; }
  std::size_t column_count() const { return columns_.size(); }
  bool empty() const { return rows_ == 0; }
  std::size_t bytes() const { return arena_.size(); }

  const RelationInfo& relation() const { return *rel_; }
  std::uint32_t epoch() const { return epoch_; }
  std::uint64_t batch_id() const { return batch_id_; }
  Lsn first_lsn() const { return first_lsn_; }
  Lsn last_lsn() const { return last_lsn_; }
  std::chrono::steady_clock::time_point opened_at() const { return opened_at_; }

  Op op_at(std::size_t row) const { return ops_[row]; }
  Lsn lsn_at(std::size_t row) const { return lsns_[row]; }
  std::int64_t commit_ts_at(std::size_t row) const { return commit_ts_[row]; }
  std::uint32_t txn_seq_at(std::size_t row) const { return txn_seqs_[row]; }

  CellState state_at(std::size_t row, std::size_t col) const {
    return columns_[col].states[row];
  }

  // Valid only while this batch is alive (points into the arena).
  std::string_view value_at(std::size_t row, std::size_t col) const;

 private:
  struct Column {
    std::vector<std::uint32_t> offsets;
    std::vector<std::uint32_t> lengths;
    std::vector<CellState> states;
  };

  const RelationInfo* rel_;
  std::uint32_t epoch_;
  std::uint64_t batch_id_;
  std::size_t rows_ = 0;
  bool sealed_ = false;

  std::chrono::steady_clock::time_point opened_at_;
  Lsn first_lsn_;
  Lsn last_lsn_;

  std::vector<Op> ops_;
  std::vector<Lsn> lsns_;
  std::vector<std::int64_t> commit_ts_;
  std::vector<std::uint32_t> txn_seqs_;
  std::vector<Column> columns_;
  std::vector<char> arena_;
  Position commit_position_;
};

using BatchPtr = std::shared_ptr<const ColumnBatch>;

}  // namespace lb
