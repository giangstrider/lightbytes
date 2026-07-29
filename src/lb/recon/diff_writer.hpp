#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/report.hpp"

namespace lb::recon {

// The complete set of differences, written to a file as the join finds them.
//
// A summary answers "is it broken?". It does not answer "fix it", and the
// bounded sample on stdout actively misleads about the second: twenty keys out
// of two million is not a list an operator can act on, and truncating silently
// is the same failure as a rig that cannot fail.
//
// The join already sees every difference and throws away everything past the
// sample bound. Streaming them out costs nothing extra and stays O(1) in memory.
//
// Long format, one row per fact:
//
//   id,change,column,left,right
//   7,only_left,,,
//   99991,only_right,,,
//   11,differs,amount,12.10,12.11
//
// Key columns come first and are named, so a composite key stays structured
// rather than being flattened into one field that then needs its own escaping
// rule. `column`, `left` and `right` are empty for a membership difference,
// because there is no row on one side to have values from.

enum class DiffFormat { csv, ndjson };

std::optional<DiffFormat> diff_format_from_string(std::string_view text);

class DiffWriter {
 public:
  static std::expected<std::unique_ptr<DiffWriter>, Error> create(
      const std::string& path, DiffFormat format, std::vector<std::string> key_columns);

  virtual ~DiffWriter() = default;

  // A row present on one side only. No values: the scan carries digests, not
  // rows, so there is nothing to report beyond the key.
  virtual std::expected<void, Error> membership(std::string_view change,
                                                const std::vector<std::string>& key) = 0;

  // One differing column of one row.
  virtual std::expected<void, Error> value_difference(const std::vector<std::string>& key,
                                                      const std::string& column,
                                                      const std::optional<std::string>& left,
                                                      const std::optional<std::string>& right) = 0;

  // A row whose digest differs but whose per-column values were not fetched —
  // `--explain` off. Recorded so the file is complete either way.
  virtual std::expected<void, Error> differs_unexplained(
      const std::vector<std::string>& key) = 0;

  virtual std::expected<void, Error> finish() = 0;
  virtual std::uint64_t rows_written() const = 0;
};

}  // namespace lb::recon
