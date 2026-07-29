#include "lb/recon/csv.hpp"

#include <cstddef>
#include <cstdio>
#include <utility>

namespace lb::recon {

std::vector<std::optional<std::string>> parse_csv_record(std::string_view text,
                                                         const CsvDialect& dialect) {
  std::vector<std::optional<std::string>> out;
  std::string field;
  bool quoted = false;
  bool was_quoted = false;

  const auto flush = [&] {
    // A quoted empty field is the empty string; an unquoted one is the empty
    // string too, unless the dialect names a NULL token. The distinction the
    // file cannot express is the operator's to declare.
    if (!was_quoted && dialect.null_token.has_value() && field == *dialect.null_token) {
      out.emplace_back(std::nullopt);
    } else {
      out.emplace_back(field);
    }
    field.clear();
    was_quoted = false;
  };

  for (std::size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (quoted) {
      if (c == dialect.quote) {
        // A doubled quote is a literal one; a lone quote ends the field.
        if (i + 1 < text.size() && text[i + 1] == dialect.quote) {
          field.push_back(dialect.quote);
          ++i;
        } else {
          quoted = false;
        }
      } else {
        field.push_back(c);
      }
      continue;
    }
    if (c == dialect.quote && field.empty()) {
      quoted = true;
      was_quoted = true;
    } else if (c == dialect.delimiter) {
      flush();
    } else {
      field.push_back(c);
    }
  }
  flush();
  return out;
}

std::expected<CsvReader, Error> CsvReader::open(const std::string& path, CsvDialect dialect) {
  CsvReader r;
  r.file_ = std::fopen(path.c_str(), "rb");
  if (r.file_ == nullptr) {
    return std::unexpected(Error{ErrorClass::config, "cannot open '" + path + "'"});
  }
  r.path_ = path;
  r.dialect_ = dialect;

  auto first = r.read_record();
  if (!first) return std::unexpected(first.error());
  if (!first->has_value()) {
    return std::unexpected(Error{ErrorClass::config, "'" + path + "' is empty"});
  }
  if (dialect.header) {
    for (const auto& v : **first) r.columns_.push_back(v.value_or(""));
  } else {
    for (std::size_t i = 0; i < (*first)->size(); ++i) {
      r.columns_.push_back("c" + std::to_string(i + 1));
    }
    // No header, so the first record is data: rewind and read it again.
    std::fseek(r.file_, 0, SEEK_SET);
  }
  return r;
}

CsvReader::CsvReader(CsvReader&& other) noexcept
    : file_(other.file_),
      path_(std::move(other.path_)),
      dialect_(other.dialect_),
      columns_(std::move(other.columns_)),
      record_(other.record_) {
  other.file_ = nullptr;
}

CsvReader& CsvReader::operator=(CsvReader&& other) noexcept {
  if (this != &other) {
    if (file_ != nullptr) std::fclose(file_);
    file_ = other.file_;
    path_ = std::move(other.path_);
    dialect_ = other.dialect_;
    columns_ = std::move(other.columns_);
    record_ = other.record_;
    other.file_ = nullptr;
  }
  return *this;
}

CsvReader::~CsvReader() {
  if (file_ != nullptr) std::fclose(file_);
}

std::expected<std::optional<std::vector<std::optional<std::string>>>, Error>
CsvReader::read_record() {
  std::string buf;
  bool quoted = false;
  int c = 0;
  while ((c = std::fgetc(file_)) != EOF) {
    const char ch = static_cast<char>(c);
    if (ch == dialect_.quote) {
      quoted = !quoted;
      buf.push_back(ch);
      continue;
    }
    // A newline inside quotes belongs to the field. Reading records by line
    // rather than by quote state is the single most common CSV bug there is.
    if (!quoted && (ch == '\n' || ch == '\r')) {
      if (ch == '\r') {
        const int nxt = std::fgetc(file_);
        if (nxt != '\n' && nxt != EOF) std::ungetc(nxt, file_);
      }
      return parse_csv_record(buf, dialect_);
    }
    buf.push_back(ch);
  }
  if (buf.empty()) return std::nullopt;
  return parse_csv_record(buf, dialect_);
}

std::expected<std::optional<std::vector<std::optional<std::string>>>, Error> CsvReader::next() {
  auto rec = read_record();
  if (!rec) return std::unexpected(rec.error());
  if (!rec->has_value()) return std::nullopt;
  auto& row = **rec;
  ++record_;

  if (row.size() > columns_.size()) {
    return std::unexpected(Error{
        ErrorClass::config, "'" + path_ + "' record " + std::to_string(record_) + " has " +
                                std::to_string(row.size()) + " fields but the header declares " +
                                std::to_string(columns_.size()) +
                                "; refusing rather than dropping the extras"});
  }
  // A short record is padded, because a trailing empty field is routinely
  // omitted by hand-edited files and that is recoverable. A long one is not:
  // dropping columns is how a comparison comes to ignore the field that changed.
  while (row.size() < columns_.size()) row.emplace_back(std::nullopt);
  return row;
}

}  // namespace lb::recon
