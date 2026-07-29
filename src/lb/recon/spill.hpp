#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {

// An external merge sort for (key, digest) rows.
//
// Two callers need it and neither can push the ordering down: a file has no
// engine to ask, and a keyless comparison orders by a digest no index covers. A
// plain in-memory sort works until it does not, and "until it does not" is a
// billion-row CSV on a laptop — which is the case the north star says this tool
// exists for, so an in-memory-only answer contradicts the design rather than
// merely limiting it.
//
// Rows accumulate until the budget is reached, then that batch is sorted and
// written to a temporary file as one sorted run. `finish()` k-way merges every
// run plus whatever is still in memory. Peak memory is the budget, not the input.

class SortedSpiller {
 public:
  // `budget_bytes` counts key and digest bytes, not allocator overhead, so the
  // real high-water mark is a small multiple of it. `dir` is where runs go; the
  // files are unlinked as soon as they are opened, so an interrupted run leaves
  // nothing behind.
  static std::expected<std::unique_ptr<SortedSpiller>, Error> create(
      std::vector<ColumnInfo> key_columns, std::size_t budget_bytes, std::string dir);

  virtual ~SortedSpiller() = default;

  virtual std::expected<void, Error> add(DigestRow row) = 0;
  // Consumes the spiller and returns a cursor over every row in key order.
  virtual std::expected<std::unique_ptr<IDigestCursor>, Error> finish() = 0;

  // For the report and the rigs: how much actually went to disk.
  virtual std::size_t runs_spilled() const = 0;
  virtual std::uint64_t rows() const = 0;
};

// Default budget for a file endpoint's sort. Deliberately modest so the spill
// path is exercised by ordinary use rather than only by the largest inputs —
// a code path that only runs on a customer's biggest table is a code path
// nobody has tested.
inline constexpr std::size_t kDefaultSpillBudget = 64u * 1024 * 1024;

}  // namespace lb::recon
