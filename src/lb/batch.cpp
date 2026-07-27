#include "lb/batch.hpp"

namespace lb {

ColumnBatch::ColumnBatch(const RelationInfo& rel, std::uint64_t batch_id)
    : rel_(&rel),
      epoch_(rel.epoch),
      batch_id_(batch_id),
      opened_at_(std::chrono::steady_clock::now()),
      columns_(rel.columns.size()) {}

bool ColumnBatch::append(Op op, Lsn commit_lsn, std::int64_t commit_ts_us,
                         std::uint32_t txn_seq, const std::vector<pgoutput::Cell>& cells) {
  if (sealed_ || cells.size() != columns_.size()) return false;

  for (std::size_t c = 0; c < cells.size(); ++c) {
    const auto& cell = cells[c];
    Column& col = columns_[c];
    switch (cell.kind) {
      case pgoutput::CellKind::null:
        col.states.push_back(CellState::null);
        col.offsets.push_back(0);
        col.lengths.push_back(0);
        break;
      case pgoutput::CellKind::unchanged_toast:
        col.states.push_back(CellState::unchanged_toast);
        col.offsets.push_back(0);
        col.lengths.push_back(0);
        break;
      case pgoutput::CellKind::text:
      case pgoutput::CellKind::binary: {
        // The single copy out of the receive buffer: after this the batch owns
        // its bytes and the frame can be recycled.
        const auto offset = static_cast<std::uint32_t>(arena_.size());
        const auto* src = reinterpret_cast<const char*>(cell.data.data());
        arena_.insert(arena_.end(), src, src + cell.data.size());
        col.states.push_back(CellState::value);
        col.offsets.push_back(offset);
        col.lengths.push_back(static_cast<std::uint32_t>(cell.data.size()));
        break;
      }
    }
  }

  if (rows_ == 0) first_lsn_ = commit_lsn;
  last_lsn_ = commit_lsn;
  ops_.push_back(op);
  lsns_.push_back(commit_lsn);
  commit_ts_.push_back(commit_ts_us);
  txn_seqs_.push_back(txn_seq);
  ++rows_;
  return true;
}

void ColumnBatch::stamp_transaction(Lsn commit_lsn, std::int64_t commit_ts_us) {
  for (std::size_t i = 0; i < rows_; ++i) {
    lsns_[i] = commit_lsn;
    commit_ts_[i] = commit_ts_us;
  }
  first_lsn_ = commit_lsn;
  last_lsn_ = commit_lsn;
}

bool ColumnBatch::should_seal(const SealPolicy& policy,
                              std::chrono::steady_clock::time_point now) const {
  if (rows_ == 0) return false;
  if (rows_ >= policy.max_rows) return true;
  if (arena_.size() >= policy.max_bytes) return true;
  // The timer path is the common case on low-traffic tables, not an exception.
  return now - opened_at_ >= policy.linger;
}

std::string_view ColumnBatch::value_at(std::size_t row, std::size_t col) const {
  const Column& c = columns_[col];
  if (c.states[row] != CellState::value) return {};
  return std::string_view(arena_.data() + c.offsets[row], c.lengths[row]);
}

}  // namespace lb
