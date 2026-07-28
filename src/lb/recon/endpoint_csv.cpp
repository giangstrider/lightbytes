#include <algorithm>
#include <map>
#include <utility>

#include "lb/recon/canonical_local.hpp"
#include "lb/recon/csv.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {
namespace {

// A CSV endpoint.
//
// It owes the comparison exactly two things — a schema, and rows in key order —
// and it has no query engine to push anything down to, so both are done here.
//
// The typing rule is the opinionated part. **A CSV has no types, and inferring
// them is how `00123` comes to be compared against `123`.** So every column is
// `string` unless the other side has real types, in which case its schema is
// adopted and the file is rendered through it. Comparing a CSV against a table
// is the most common reconciliation there is, and adopting the table's types is
// what makes it give the right answer without being told.
class CsvEndpoint final : public IEndpoint {
 public:
  CsvEndpoint(std::string path, CsvDialect dialect)
      : path_(std::move(path)), dialect_(dialect) {}

  EndpointKind kind() const override { return EndpointKind::csv; }
  std::string describe() const override { return "CSV (" + path_ + ")"; }

  Capabilities capabilities() const override {
    // No types of its own, nothing to push a digest down to, no SQL. It can
    // produce rows in key order, but only by sorting them here.
    return {.describes_types = false,
            .digest_pushdown = false,
            .ordered_scan = false,
            .arbitrary_sql = false};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    return std::vector<QualifiedName>{{"", basename()}};
  }

  std::expected<RelationSchema, Error> describe_relation(const QualifiedName&) override {
    auto reader = CsvReader::open(path_, dialect_);
    if (!reader) return std::unexpected(reader.error());
    RelationSchema s;
    s.engine = EndpointKind::csv;
    s.name = {"", basename()};
    int pos = 1;
    for (const auto& name : reader->columns()) {
      ColumnInfo c;
      c.name = name;
      c.logical = LogicalType{LogicalKind::string, 0, 0};
      c.native_type = "text";
      c.nullable = true;
      c.position = pos++;
      s.columns.push_back(std::move(c));
    }
    // No key: a file declares none, so one must be configured or adopted. The
    // schema pass turns that into a blocker with the remedy named, rather than
    // this guessing at the first column.
    return s;
  }

  std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) override {
    auto rows = load(plan);
    if (!rows) return std::unexpected(rows.error());
    return std::make_unique<VectorCursor>(std::move(*rows));
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    std::vector<std::vector<std::optional<std::string>>> out;
    auto each = [&](const std::vector<std::optional<std::string>>& key,
                    const std::vector<std::optional<std::string>>& values) {
      std::vector<std::string> flat;
      for (const auto& k : key) flat.push_back(k.value_or(""));
      if (std::find(keys.begin(), keys.end(), flat) == keys.end()) return;
      std::vector<std::optional<std::string>> row = key;
      row.insert(row.end(), values.begin(), values.end());
      out.push_back(std::move(row));
    };
    if (auto r = walk(plan, each); !r) return std::unexpected(r.error());
    return out;
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string&) override {
    return std::unexpected(Error{ErrorClass::config,
                                 "a CSV endpoint has no SQL engine; custom metrics need one on "
                                 "both sides"});
  }

 private:
  class VectorCursor final : public IDigestCursor {
   public:
    explicit VectorCursor(std::vector<DigestRow> rows) : rows_(std::move(rows)) {}
    std::expected<std::optional<DigestRow>, Error> next() override {
      if (at_ >= rows_.size()) return std::nullopt;
      return rows_[at_++];
    }

   private:
    std::vector<DigestRow> rows_;
    std::size_t at_ = 0;
  };

  std::string basename() const {
    const auto slash = path_.find_last_of('/');
    return slash == std::string::npos ? path_ : path_.substr(slash + 1);
  }

  // One pass over the file, handing each row's canonical key and values to `fn`.
  template <typename Fn>
  std::expected<void, Error> walk(const ScanPlan& plan, Fn&& fn) {
    auto reader = CsvReader::open(path_, dialect_);
    if (!reader) return std::unexpected(reader.error());

    // Column name -> position, so the plan's columns can be located whatever
    // order the file lists them in.
    std::map<std::string, std::size_t> at;
    for (std::size_t i = 0; i < reader->columns().size(); ++i) at[reader->columns()[i]] = i;
    const auto locate = [&](const ColumnInfo& c) -> std::expected<std::size_t, Error> {
      const auto it = at.find(c.name);
      if (it == at.end()) {
        return std::unexpected(Error{ErrorClass::config,
                                     "'" + path_ + "' has no column named '" + c.name + "'"});
      }
      return it->second;
    };

    std::vector<std::size_t> key_at, value_at;
    for (const auto& c : plan.key_columns) {
      auto i = locate(c);
      if (!i) return std::unexpected(i.error());
      key_at.push_back(*i);
    }
    for (const auto& c : plan.value_columns) {
      auto i = locate(c);
      if (!i) return std::unexpected(i.error());
      value_at.push_back(*i);
    }

    while (true) {
      auto rec = reader->next();
      if (!rec) return std::unexpected(rec.error());
      if (!rec->has_value()) break;
      const auto& row = **rec;

      std::vector<std::optional<std::string>> key, values;
      for (std::size_t i = 0; i < key_at.size(); ++i) {
        auto v = canonical_value(plan.key_columns[i], row[key_at[i]], plan.canonical);
        if (!v) return std::unexpected(v.error());
        key.push_back(std::move(*v));
      }
      for (std::size_t i = 0; i < value_at.size(); ++i) {
        auto v = canonical_value(plan.value_columns[i], row[value_at[i]], plan.canonical);
        if (!v) return std::unexpected(v.error());
        values.push_back(std::move(*v));
      }
      fn(key, values);
    }
    return {};
  }

  std::expected<std::vector<DigestRow>, Error> load(const ScanPlan& plan) {
    std::vector<DigestRow> rows;
    auto each = [&](const std::vector<std::optional<std::string>>& key,
                    const std::vector<std::optional<std::string>>& values) {
      DigestRow r;
      for (const auto& k : key) r.key.push_back(k.value_or(""));
      if (plan.need_row_digest) {
        // The digest covers the key columns too, exactly as the pushdown side
        // does — the two renderings have to agree byte for byte, and any
        // difference in what is hashed is a difference in the digest.
        std::vector<std::optional<std::string>> all = key;
        all.insert(all.end(), values.begin(), values.end());
        r.row_digest = md5_hex_local(concat_canonical_local(all));
      }
      rows.push_back(std::move(r));
    };
    if (auto r = walk(plan, each); !r) return std::unexpected(r.error());

    // Sorted here because a file cannot be asked to do it. Held in memory: a
    // (key, digest) pair is tens of bytes, so millions of rows are comfortable
    // and a billion are not. External spill is the honest next step and is NOT
    // implemented — DESIGN §17.8 says so rather than leaving it to be discovered
    // by an operator with a large file.
    std::stable_sort(rows.begin(), rows.end(),
                     [&](const DigestRow& a, const DigestRow& b) {
                       return compare_keys(plan.key_columns, a.key, b.key) < 0;
                     });
    return rows;
  }

  std::string path_;
  CsvDialect dialect_;
};

}  // namespace

std::expected<std::unique_ptr<IEndpoint>, Error> make_csv_endpoint(const EndpointSpec& spec) {
  CsvDialect d;
  if (spec.path.ends_with(".tsv")) d.delimiter = '\t';
  // An unquoted empty field means NULL and a quoted one means the empty string,
  // which is precisely how Postgres' CSV export distinguishes them — so the two
  // states survive a round trip instead of collapsing into one.
  d.null_token = "";
  auto probe = CsvReader::open(spec.path, d);
  if (!probe) return std::unexpected(probe.error());
  return std::make_unique<CsvEndpoint>(spec.path, d);
}

}  // namespace lb::recon
