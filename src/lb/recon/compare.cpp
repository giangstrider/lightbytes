#include "lb/recon/compare.hpp"

#include <cstdint>
#include <optional>

namespace lb::recon {
namespace {

std::string render_key(const KeyTuple& k) {
  std::string s;
  for (const auto& v : k) s += (s.empty() ? "" : ", ") + v;
  return s;
}

// One side of the join: pulls from a cursor and asserts the stream ascends.
class Side {
 public:
  Side(IDigestCursor& cursor, const std::vector<ColumnInfo>& keys, const char* label)
      : cursor_(cursor), keys_(keys), label_(label) {}

  std::expected<void, Error> advance() {
    auto row = cursor_.next();
    if (!row) return std::unexpected(row.error());
    if (!row->has_value()) {
      current_.reset();
      return {};
    }
    if (current_.has_value()) {
      const int c = compare_keys(keys_, current_->key, (*row)->key);
      if (c > 0) {
        return std::unexpected(Error{
            ErrorClass::internal,
            std::string("the ") + label_ +
                " side returned rows out of order: '" + render_key(current_->key) + "' before '" +
                render_key((*row)->key) +
                "'. The engine's ORDER BY and this comparison disagree, which would report "
                "every row as missing on both sides — refusing rather than reporting that. "
                "A text key whose collation cannot be forced to byte order is the usual cause"});
      }
      if (c == 0) ++duplicates_;
    }
    current_ = std::move(**row);
    ++rows_;
    return {};
  }

  bool done() const { return !current_.has_value(); }
  const DigestRow& row() const { return *current_; }
  std::uint64_t rows() const { return rows_; }
  std::uint64_t duplicates() const { return duplicates_; }

 private:
  IDigestCursor& cursor_;
  const std::vector<ColumnInfo>& keys_;
  const char* label_;
  std::optional<DigestRow> current_;
  std::uint64_t rows_ = 0;
  std::uint64_t duplicates_ = 0;
};

void sample(std::vector<KeyTuple>& into, const KeyTuple& key, std::size_t max) {
  if (into.size() < max) into.push_back(key);
}

}  // namespace

std::expected<CompareStats, Error> merge_compare(IDigestCursor& left_cursor,
                                                 IDigestCursor& right_cursor,
                                                 const std::vector<ColumnInfo>& key_columns,
                                                 std::size_t max_samples,
                                                 bool duplicates_expected, const DiffSink* sink) {
  CompareStats st;
  st.duplicates_expected = duplicates_expected;
  Side left(left_cursor, key_columns, "left");
  Side right(right_cursor, key_columns, "right");

  if (auto r = left.advance(); !r) return std::unexpected(r.error());
  if (auto r = right.advance(); !r) return std::unexpected(r.error());

  while (!left.done() || !right.done()) {
    if (right.done()) {
      ++st.only_left;
      sample(st.sample_only_left, left.row().key, max_samples);
      if (sink != nullptr) {
        if (auto r = (*sink)("only_left", left.row().key); !r) return std::unexpected(r.error());
      }
      if (auto r = left.advance(); !r) return std::unexpected(r.error());
      continue;
    }
    if (left.done()) {
      ++st.only_right;
      sample(st.sample_only_right, right.row().key, max_samples);
      if (sink != nullptr) {
        if (auto r = (*sink)("only_right", right.row().key); !r) return std::unexpected(r.error());
      }
      if (auto r = right.advance(); !r) return std::unexpected(r.error());
      continue;
    }

    const int c = compare_keys(key_columns, left.row().key, right.row().key);
    if (c < 0) {
      ++st.only_left;
      sample(st.sample_only_left, left.row().key, max_samples);
      if (sink != nullptr) {
        if (auto r = (*sink)("only_left", left.row().key); !r) return std::unexpected(r.error());
      }
      if (auto r = left.advance(); !r) return std::unexpected(r.error());
    } else if (c > 0) {
      ++st.only_right;
      sample(st.sample_only_right, right.row().key, max_samples);
      if (sink != nullptr) {
        if (auto r = (*sink)("only_right", right.row().key); !r) return std::unexpected(r.error());
      }
      if (auto r = right.advance(); !r) return std::unexpected(r.error());
    } else {
      // `recon keys` requests no digest, so both are empty and every matched key
      // counts as identical — which is exactly what membership-only means.
      if (left.row().row_digest == right.row().row_digest) {
        ++st.matched_identical;
      } else {
        ++st.matched_differing;
        sample(st.sample_differing, left.row().key, max_samples);
        if (sink != nullptr) {
          if (auto r = (*sink)("differs", left.row().key); !r) return std::unexpected(r.error());
        }
      }
      if (auto r = left.advance(); !r) return std::unexpected(r.error());
      if (auto r = right.advance(); !r) return std::unexpected(r.error());
    }
  }

  st.left_rows = left.rows();
  st.right_rows = right.rows();
  st.duplicate_left = left.duplicates();
  st.duplicate_right = right.duplicates();
  return st;
}

}  // namespace lb::recon
