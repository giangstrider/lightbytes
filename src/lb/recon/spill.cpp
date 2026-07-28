#include "lb/recon/spill.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <queue>
#include <unistd.h>

namespace lb::recon {
namespace {

std::size_t row_bytes(const DigestRow& r) {
  std::size_t n = r.row_digest.size();
  for (const auto& k : r.key) n += k.size() + sizeof(std::uint32_t);
  return n + 2 * sizeof(std::uint32_t);
}

// Length-prefixed and fixed-width, so a run reads back exactly as written with
// no delimiter to escape — the same argument as the canonical row form, one
// layer down.
bool write_u32(std::FILE* f, std::uint32_t v) {
  return std::fwrite(&v, sizeof(v), 1, f) == 1;
}
bool write_str(std::FILE* f, const std::string& s) {
  return write_u32(f, static_cast<std::uint32_t>(s.size())) &&
         (s.empty() || std::fwrite(s.data(), 1, s.size(), f) == s.size());
}
bool read_u32(std::FILE* f, std::uint32_t& v) {
  return std::fread(&v, sizeof(v), 1, f) == 1;
}
bool read_str(std::FILE* f, std::string& s) {
  std::uint32_t n = 0;
  if (!read_u32(f, n)) return false;
  s.resize(n);
  return n == 0 || std::fread(s.data(), 1, n, f) == n;
}

// One spilled run, read back a row at a time.
class Run {
 public:
  explicit Run(std::FILE* f) : file_(f) {}
  Run(Run&& o) noexcept : file_(o.file_) { o.file_ = nullptr; }
  ~Run() {
    if (file_ != nullptr) std::fclose(file_);
  }
  Run(const Run&) = delete;
  Run& operator=(const Run&) = delete;

  bool next(DigestRow& out) {
    std::uint32_t nkeys = 0;
    if (!read_u32(file_, nkeys)) return false;
    out.key.assign(nkeys, {});
    for (std::uint32_t i = 0; i < nkeys; ++i) {
      if (!read_str(file_, out.key[i])) return false;
    }
    return read_str(file_, out.row_digest);
  }

 private:
  std::FILE* file_ = nullptr;
};

class MergeCursor final : public IDigestCursor {
 public:
  MergeCursor(std::vector<ColumnInfo> keys, std::vector<Run> runs, std::vector<DigestRow> memory)
      : keys_(std::move(keys)), runs_(std::move(runs)), memory_(std::move(memory)) {
    // Index 0 is the in-memory batch; runs follow. One `heads_` slot each, and
    // a linear pick over them — k is the number of runs, which is input size
    // over budget, so it is small enough that a heap would be ceremony.
    heads_.resize(runs_.size() + 1);
    live_.assign(runs_.size() + 1, false);
    if (!memory_.empty()) {
      heads_[0] = memory_[0];
      live_[0] = true;
    }
    for (std::size_t i = 0; i < runs_.size(); ++i) {
      live_[i + 1] = runs_[i].next(heads_[i + 1]);
    }
  }

  std::expected<std::optional<DigestRow>, Error> next() override {
    std::size_t best = SIZE_MAX;
    for (std::size_t i = 0; i < heads_.size(); ++i) {
      if (!live_[i]) continue;
      if (best == SIZE_MAX || compare_keys(keys_, heads_[i].key, heads_[best].key) < 0) best = i;
    }
    if (best == SIZE_MAX) return std::nullopt;
    DigestRow out = heads_[best];
    if (best == 0) {
      if (++at_ < memory_.size()) {
        heads_[0] = memory_[at_];
      } else {
        live_[0] = false;
      }
    } else {
      live_[best] = runs_[best - 1].next(heads_[best]);
    }
    return out;
  }

 private:
  std::vector<ColumnInfo> keys_;
  std::vector<Run> runs_;
  std::vector<DigestRow> memory_;
  std::vector<DigestRow> heads_;
  std::vector<bool> live_;
  std::size_t at_ = 0;
};

class Spiller final : public SortedSpiller {
 public:
  Spiller(std::vector<ColumnInfo> keys, std::size_t budget, std::string dir)
      : keys_(std::move(keys)), budget_(budget), dir_(std::move(dir)) {}

  std::expected<void, Error> add(DigestRow row) override {
    bytes_ += row_bytes(row);
    batch_.push_back(std::move(row));
    ++rows_;
    if (bytes_ >= budget_) return flush();
    return {};
  }

  std::expected<std::unique_ptr<IDigestCursor>, Error> finish() override {
    sort_batch();
    return std::make_unique<MergeCursor>(keys_, std::move(runs_), std::move(batch_));
  }

  std::size_t runs_spilled() const override { return spilled_; }
  std::uint64_t rows() const override { return rows_; }

 private:
  void sort_batch() {
    std::stable_sort(batch_.begin(), batch_.end(), [&](const DigestRow& a, const DigestRow& b) {
      return compare_keys(keys_, a.key, b.key) < 0;
    });
  }

  std::expected<void, Error> flush() {
    sort_batch();
    const std::string path = dir_ + "/lb-recon-spill-" + std::to_string(spilled_) + "-" +
                             std::to_string(::getpid());
    std::FILE* f = std::fopen(path.c_str(), "w+b");
    if (f == nullptr) {
      return std::unexpected(Error{ErrorClass::resource, "cannot create a spill file at " + path});
    }
    // Unlinked immediately: the handle keeps it alive, and an interrupted run
    // leaves no litter for the next one to trip over.
    ::unlink(path.c_str());

    for (const auto& r : batch_) {
      if (!write_u32(f, static_cast<std::uint32_t>(r.key.size()))) return io_error(f, path);
      for (const auto& k : r.key) {
        if (!write_str(f, k)) return io_error(f, path);
      }
      if (!write_str(f, r.row_digest)) return io_error(f, path);
    }
    if (std::fflush(f) != 0 || std::fseek(f, 0, SEEK_SET) != 0) return io_error(f, path);

    runs_.emplace_back(f);
    ++spilled_;
    batch_.clear();
    bytes_ = 0;
    return {};
  }

  std::expected<void, Error> io_error(std::FILE* f, const std::string& path) {
    std::fclose(f);
    return std::unexpected(
        Error{ErrorClass::resource, "failed writing the spill file " + path + " (disk full?)"});
  }

  std::vector<ColumnInfo> keys_;
  std::size_t budget_;
  std::string dir_;
  std::vector<DigestRow> batch_;
  std::vector<Run> runs_;
  std::size_t bytes_ = 0;
  std::size_t spilled_ = 0;
  std::uint64_t rows_ = 0;
};

}  // namespace

std::expected<std::unique_ptr<SortedSpiller>, Error> SortedSpiller::create(
    std::vector<ColumnInfo> key_columns, std::size_t budget_bytes, std::string dir) {
  if (dir.empty()) {
    const char* tmp = std::getenv("TMPDIR");
    dir = tmp != nullptr ? tmp : "/tmp";
    while (dir.size() > 1 && dir.back() == '/') dir.pop_back();
  }
  return std::make_unique<Spiller>(std::move(key_columns), budget_bytes == 0 ? 1 : budget_bytes,
                                   std::move(dir));
}

}  // namespace lb::recon
