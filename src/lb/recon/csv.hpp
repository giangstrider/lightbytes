#pragma once

#include <cstdint>
#include <cstdio>
#include <expected>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"

namespace lb::recon {

// RFC 4180 CSV, read a record at a time.
//
// A record, not a line: a quoted field may contain the record separator, so
// splitting on newlines is wrong for any file that has ever held a free-text
// column. That is not a corner case — it is what a CSV export of a `notes`
// column looks like.

struct CsvDialect {
  char delimiter = ',';
  char quote = '"';
  bool header = true;
  // Text that means NULL. Empty by default, meaning nothing does: an unquoted
  // empty field is the empty string. A CSV cannot express both, so this is the
  // knob that says which one the file meant — and picking silently would
  // collapse the two states invariant 3 exists to keep apart.
  std::optional<std::string> null_token;
};

class CsvReader {
 public:
  static std::expected<CsvReader, Error> open(const std::string& path, CsvDialect dialect);

  CsvReader(CsvReader&&) noexcept;
  CsvReader& operator=(CsvReader&&) noexcept;
  CsvReader(const CsvReader&) = delete;
  CsvReader& operator=(const CsvReader&) = delete;
  ~CsvReader();

  // Column names from the header row, or c1..cN when the dialect has none.
  const std::vector<std::string>& columns() const { return columns_; }

  // Next record; nullopt at end of file. A short record is padded with NULL and
  // a long one is an error — silently dropping columns is how a comparison comes
  // to ignore the only field that changed.
  std::expected<std::optional<std::vector<std::optional<std::string>>>, Error> next();

  std::uint64_t record_number() const { return record_; }

 private:
  CsvReader() = default;
  std::expected<std::optional<std::vector<std::optional<std::string>>>, Error> read_record();

  std::FILE* file_ = nullptr;
  std::string path_;
  CsvDialect dialect_;
  std::vector<std::string> columns_;
  std::uint64_t record_ = 0;
};

// Splits one already-buffered record. Exposed because it is the part worth
// testing without a file: quoting, doubled quotes, embedded delimiters and
// embedded newlines.
std::vector<std::optional<std::string>> parse_csv_record(std::string_view text,
                                                         const CsvDialect& dialect);

}  // namespace lb::recon
