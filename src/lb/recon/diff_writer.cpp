#include "lb/recon/diff_writer.hpp"

#include <cstdint>
#include <cstdio>

#include "lb/format/json.hpp"

namespace lb::recon {
namespace {

std::string csv_field(std::string_view v) {
  bool needs_quotes = false;
  for (const char c : v) {
    if (c == ',' || c == '"' || c == '\n' || c == '\r') {
      needs_quotes = true;
      break;
    }
  }
  if (!needs_quotes) return std::string(v);
  std::string out = "\"";
  for (const char c : v) {
    if (c == '"') out.push_back('"');
    out.push_back(c);
  }
  return out + "\"";
}

// NULL and the empty string must land as different bytes, and `csv_field("")`
// alone gives an unquoted empty field for both. Quoting a present-but-empty
// value is what keeps them apart — the same convention Postgres' CSV export
// uses, and the one this project's own CSV reader understands.
std::string csv_value(const std::optional<std::string>& v) {
  if (!v.has_value()) return "";
  if (v->empty()) return "\"\"";
  return csv_field(*v);
}

class Writer final : public DiffWriter {
 public:
  Writer(std::FILE* f, DiffFormat format, std::vector<std::string> keys, std::string path)
      : file_(f), format_(format), keys_(std::move(keys)), path_(std::move(path)) {}

  ~Writer() override {
    if (file_ != nullptr) std::fclose(file_);
  }

  std::expected<void, Error> header() {
    if (format_ != DiffFormat::csv) return {};
    std::string line;
    for (const auto& k : keys_) line += csv_field(k) + ",";
    line += "change,column,left,right\n";
    return put(line);
  }

  std::expected<void, Error> membership(std::string_view change,
                                        const std::vector<std::string>& key) override {
    return emit(change, key, {}, std::nullopt, std::nullopt);
  }

  std::expected<void, Error> value_difference(const std::vector<std::string>& key,
                                              const std::string& column,
                                              const std::optional<std::string>& left,
                                              const std::optional<std::string>& right) override {
    return emit("differs", key, column, left, right);
  }

  std::expected<void, Error> differs_unexplained(const std::vector<std::string>& key) override {
    return emit("differs", key, {}, std::nullopt, std::nullopt);
  }

  std::expected<void, Error> finish() override {
    if (file_ == nullptr) return {};
    const bool ok = std::fflush(file_) == 0;
    std::fclose(file_);
    file_ = nullptr;
    if (!ok) {
      return std::unexpected(
          Error{ErrorClass::resource, "failed writing " + path_ + " (disk full?)"});
    }
    return {};
  }

  std::uint64_t rows_written() const override { return rows_; }

 private:
  std::expected<void, Error> put(const std::string& s) {
    if (std::fwrite(s.data(), 1, s.size(), file_) != s.size()) {
      return std::unexpected(
          Error{ErrorClass::resource, "failed writing " + path_ + " (disk full?)"});
    }
    return {};
  }

  std::expected<void, Error> emit(std::string_view change, const std::vector<std::string>& key,
                                  const std::string& column,
                                  const std::optional<std::string>& left,
                                  const std::optional<std::string>& right) {
    ++rows_;
    if (format_ == DiffFormat::csv) {
      std::string line;
      for (std::size_t i = 0; i < keys_.size(); ++i) {
        line += csv_field(i < key.size() ? key[i] : "") + ",";
      }
      line += csv_field(change) + "," + csv_field(column) + "," + csv_value(left) + "," +
              csv_value(right) + "\n";
      return put(line);
    }
    std::string line = "{\"change\":\"" + format::escape(change) + "\",\"key\":{";
    for (std::size_t i = 0; i < keys_.size(); ++i) {
      line += (i ? "," : "") + std::string("\"") + format::escape(keys_[i]) + "\":\"" +
              format::escape(i < key.size() ? key[i] : "") + "\"";
    }
    line += "}";
    if (!column.empty()) {
      line += ",\"column\":\"" + format::escape(column) + "\"";
      line += ",\"left\":" + (left.has_value() ? "\"" + format::escape(*left) + "\"" : "null");
      line += ",\"right\":" + (right.has_value() ? "\"" + format::escape(*right) + "\"" : "null");
    }
    return put(line + "}\n");
  }

  std::FILE* file_ = nullptr;
  DiffFormat format_;
  std::vector<std::string> keys_;
  std::string path_;
  std::uint64_t rows_ = 0;
};

}  // namespace

std::optional<DiffFormat> diff_format_from_string(std::string_view text) {
  if (text.empty() || text == "csv") return DiffFormat::csv;
  if (text == "ndjson" || text == "jsonl" || text == "json") return DiffFormat::ndjson;
  return std::nullopt;
}

std::expected<std::unique_ptr<DiffWriter>, Error> DiffWriter::create(
    const std::string& path, DiffFormat format, std::vector<std::string> key_columns) {
  std::FILE* f = std::fopen(path.c_str(), "wb");
  if (f == nullptr) {
    return std::unexpected(Error{ErrorClass::config, "cannot write to '" + path + "'"});
  }
  auto w = std::make_unique<Writer>(f, format, std::move(key_columns), path);
  if (auto r = w->header(); !r) return std::unexpected(r.error());
  return w;
}

}  // namespace lb::recon
