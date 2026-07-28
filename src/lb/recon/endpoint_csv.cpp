#include <algorithm>
#include <map>
#include <utility>

#include "lb/recon/canonical_local.hpp"
#include "lb/recon/csv.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/local_scan.hpp"
#include "lb/recon/scan.hpp"
#include "lb/recon/spill.hpp"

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
    auto reader = CsvReader::open(path_, dialect_);
    if (!reader) return std::unexpected(reader.error());
    const std::vector<std::string> names = reader->columns();
    return local_sorted_scan(plan, names, source(*reader));
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    auto reader = CsvReader::open(path_, dialect_);
    if (!reader) return std::unexpected(reader.error());
    const std::vector<std::string> names = reader->columns();
    return local_fetch(plan, names, source(*reader), keys);
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string&) override {
    return std::unexpected(Error{ErrorClass::config,
                                 "a CSV endpoint has no SQL engine; custom metrics need one on "
                                 "both sides"});
  }

 private:
  std::string basename() const {
    const auto slash = path_.find_last_of('/');
    return slash == std::string::npos ? path_ : path_.substr(slash + 1);
  }

  static RowSource source(CsvReader& reader) {
    return [&reader](std::vector<std::optional<std::string>>& row) -> std::expected<bool, Error> {
      auto rec = reader.next();
      if (!rec) return std::unexpected(rec.error());
      if (!rec->has_value()) return false;
      row = std::move(**rec);
      return true;
    };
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
