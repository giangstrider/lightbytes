#pragma once

#include <cstdint>
#include <expected>
#include <functional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {

// The merge join (DESIGN §17.5).
//
// Two ordered (key, digest) streams in, five counts and a bounded sample of keys
// out, in constant memory regardless of table size. Only the keys that actually
// differ are ever materialised, and only up to `max_samples` of them.

using KeyTuple = std::vector<std::string>;

struct CompareStats {
  std::uint64_t left_rows = 0;
  std::uint64_t right_rows = 0;
  std::uint64_t only_left = 0;
  std::uint64_t only_right = 0;
  std::uint64_t matched_identical = 0;
  std::uint64_t matched_differing = 0;
  // A key seen twice in one stream. For a keyed comparison that is a finding
  // about that side on its own — a table with a primary key should not have one.
  // For a keyless comparison it is the data: the "key" is the row digest, so two
  // identical rows repeat it by definition. `duplicates_expected` says which
  // question was asked, because counting them as anomalies made every multiset
  // comparison report differences.
  std::uint64_t duplicate_left = 0;
  std::uint64_t duplicate_right = 0;
  bool duplicates_expected = false;

  std::vector<KeyTuple> sample_only_left;
  std::vector<KeyTuple> sample_only_right;
  std::vector<KeyTuple> sample_differing;

  bool identical() const {
    if (only_left != 0 || only_right != 0 || matched_differing != 0) return false;
    return duplicates_expected || (duplicate_left == 0 && duplicate_right == 0);
  }
  std::uint64_t differences() const {
    return only_left + only_right + matched_differing;
  }
};

// Runs the join. Fails — rather than reporting differences — if either stream is
// not ascending under `compare_keys`.
//
// That check is the safety net for the worst failure this design has. If the
// comparator and an engine's ORDER BY disagree, the join walks straight past
// matching rows and reports every single one as missing on *both* sides: a total
// false positive, with no error anywhere and a report that looks like a
// catastrophe at the destination. Detecting the disagreement directly converts
// it into a loud, specific error instead.
// Called for every difference, in key order, as the join finds it.
//
// The samples in CompareStats are for the summary on stdout and are bounded; a
// caller that wants the complete set — which is the only kind an operator can
// act on — passes this. The join already sees every difference, so streaming
// them out costs nothing and stays O(1) in memory.
using DiffSink = std::function<std::expected<void, Error>(std::string_view change,
                                                          const KeyTuple& key)>;

std::expected<CompareStats, Error> merge_compare(IDigestCursor& left, IDigestCursor& right,
                                                 const std::vector<ColumnInfo>& key_columns,
                                                 std::size_t max_samples,
                                                 bool duplicates_expected = false,
                                                 const DiffSink* sink = nullptr);

}  // namespace lb::recon
