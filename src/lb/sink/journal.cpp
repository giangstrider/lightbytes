#include "lb/sink/journal.hpp"

#include <algorithm>
#include <utility>

#include "lb/format/parquet.hpp"

namespace lb::sink {
namespace {

std::string upper(std::string_view s) {
  std::string out(s);
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return out;
}

}  // namespace

std::vector<std::string> journal_column_names(const RelationInfo& rel, NameCase name_case) {
  std::vector<std::string> names;
  names.reserve(rel.columns.size() + kMetaColumnCount);
  for (const auto& col : rel.columns) {
    names.push_back(name_case == NameCase::upper_case ? upper(col.name) : col.name);
  }
  names.insert(names.end(), {kMetaOp, kMetaLsn, kMetaTxnSeq, kMetaBatchId, kMetaUnchanged});
  return names;
}

std::string journal_parquet(const RelationInfo& rel,
                            const std::vector<const ColumnBatch*>& batches, NameCase name_case) {
  const std::size_t ncols = rel.columns.size();
  const std::size_t total = ncols + kMetaColumnCount;

  format::ParquetWriter writer(journal_column_names(rel, name_case),
                               format::ParquetWriter::Compression::zstd);

  // Hoisted out of the row loop: the writer copies each value, so these are
  // scratch, and a per-row allocation here is per-row work at drain volumes.
  std::vector<std::string> storage(total);
  std::vector<const std::string*> values(total, nullptr);
  std::string mask;
  mask.reserve(ncols);

  for (const auto* batch : batches) {
    for (std::size_t row = 0; row < batch->rows(); ++row) {
      mask.clear();
      for (std::size_t c = 0; c < ncols; ++c) {
        const auto state = batch->state_at(row, c);
        mask.push_back(state == CellState::unchanged_toast ? '1' : '0');
        if (state == CellState::value) {
          storage[c].assign(batch->value_at(row, c));
          values[c] = &storage[c];
        } else {
          // NULL and unchanged-TOAST both write NULL; the mask distinguishes them.
          values[c] = nullptr;
        }
      }
      storage[ncols] = std::string(1, static_cast<char>(batch->op_at(row)));
      storage[ncols + 1] = std::to_string(batch->lsn_at(row).value);
      storage[ncols + 2] = std::to_string(batch->txn_seq_at(row));
      storage[ncols + 3] = std::to_string(batch->batch_id());
      storage[ncols + 4] = mask;
      for (std::size_t i = ncols; i < total; ++i) values[i] = &storage[i];

      // The journal is all-string, and the utf8 encoder is the one path that cannot fail —
      // there is nothing to parse. A typed writer's append_row is fallible and its callers
      // must check; this one genuinely has no error to propagate.
      (void)writer.append_row(values);
    }
  }
  return writer.finish();
}

}  // namespace lb::sink
