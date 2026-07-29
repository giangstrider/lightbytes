#pragma once

#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/canonical.hpp"
#include "lb/recon/endpoint.hpp"

namespace lb::recon {

// The ordered (key, digest) stream a comparison consumes (DESIGN §17.5).

struct ScanPlan {
  QualifiedName relation;
  // In key order. The order is the join's order and a composite key compared in
  // the wrong order joins nothing.
  std::vector<ColumnInfo> key_columns;
  // Compared payload columns. Empty for `recon keys`, which answers membership
  // only and does not need a row digest at all.
  std::vector<ColumnInfo> value_columns;
  CanonicalOptions canonical;
  // Extra predicate in the endpoint's own SQL, applied verbatim to both sides.
  std::string where;
  bool need_row_digest = true;
  // Rows per round trip. Memory is O(this), not O(table).
  std::size_t page = 10000;
  // Resume point: canonical key text, exclusive. Empty for the whole relation.
  std::vector<std::string> after_key;
  // Upper bound, INCLUSIVE — deliberately the complement of `after_key`, which
  // is exclusive. Two exclusive ends do not tile: `:500` and `500:` would both
  // omit key 500, and the row would vanish from every shard while each one
  // reported itself clean. So a shard is `(after, until]` and consecutive
  // ranges share their boundary value.
  std::vector<std::string> until_key;

  // Compare as multisets: no key, order by the row digest itself.
  //
  // This answers "do these hold the same rows?" exactly, and can name a
  // differing row by content but never by identity — there is no identity. It
  // is the usual shape for CSV-against-CSV, where neither side declares a key.
  // `key_columns` then holds one synthetic string column standing for the digest,
  // so the comparator and the merge join need no special case.
  bool keyless = false;
  // Where a file endpoint or a keyless scan may spill its sort. Empty means
  // $TMPDIR.
  std::string spill_dir;
  std::size_t spill_budget = 0;  // 0 = the default
};

// The synthetic key column a keyless plan carries. A string, because the digest
// is lowercase hex and byte order is what every engine's ORDER BY gives it.
ColumnInfo keyless_key_column();

struct DigestRow {
  // Canonical text, one per key column, in key order.
  std::vector<std::string> key;
  // md5 of the length-prefixed canonical row. Empty when not requested.
  std::string row_digest;
};

class IDigestCursor {
 public:
  virtual ~IDigestCursor() = default;
  // nullopt means the stream ended.
  virtual std::expected<std::optional<DigestRow>, Error> next() = 0;
};

// One page of results: rows of nullable strings, in the order the SELECT listed.
using PageFn = std::function<
    std::expected<std::vector<std::vector<std::optional<std::string>>>, Error>(const std::string&)>;

// `SELECT key_canon…, md5(row_canon) FROM rel WHERE … ORDER BY key… LIMIT n`,
// keyset-paginated.
//
// Keyset rather than a server-side cursor because it is the one shape all three
// engines have — ClickHouse has no cursors and MySQL's client protocol
// materialises a result set — and because it is index-served, resumable and
// shardable for free. The page boundary is a row-constructor comparison,
// `(a, b) > (…)`, which Postgres, MySQL and ClickHouse all support and all
// evaluate lexicographically.
//
// `inclusive` makes the boundary `>=` instead of `>`, for a key that is not
// unique. Strict `>` silently drops every row that shares the last page's key —
// invisible for a primary key and guaranteed for a keyless digest, where
// duplicates are the whole point.
std::expected<std::string, Error> build_scan_sql(EndpointKind engine, const ScanPlan& plan,
                                                 const std::vector<std::string>& after_key,
                                                 std::size_t limit, bool inclusive = false);

// `SELECT key_canon…, value_canon… FROM rel WHERE (keys) IN (…)` — the second
// pass that turns "this row differs" into "amount: left=10.50 right=10.5".
std::expected<std::string, Error> build_fetch_sql(
    EndpointKind engine, const ScanPlan& plan,
    const std::vector<std::vector<std::string>>& keys);

std::unique_ptr<IDigestCursor> make_keyset_cursor(EndpointKind engine, ScanPlan plan, PageFn page);

// Three-way comparison of two canonical key tuples, kind by kind.
//
// This MUST agree with the ORDER BY that `build_scan_sql` emits. When it does
// not, the merge join walks past matching rows and reports every one of them as
// missing on *both* sides — a total false positive with no error anywhere, which
// is why the join also checks that each cursor is actually ascending and fails
// loudly if it is not.
int compare_keys(const std::vector<ColumnInfo>& key_columns, const std::vector<std::string>& a,
                 const std::vector<std::string>& b);

// Empty if this column can be a key; otherwise why not.
//
// A key has to do two things a payload column does not: order identically on
// both engines, and survive being written back as a literal for the next page's
// boundary. Hex-rendered binary fails the second — a bytea column compared
// against 'a1b2' compares against the four ASCII bytes — and a float fails the
// first, since it only compares within a rounding.
std::string key_column_usable(const ColumnInfo& col);

// Numeric comparison of two canonical decimal strings ("-10.5", "3", "0").
// Exposed for testing: it is the part of the comparator most likely to disagree
// with an engine's ORDER BY.
int compare_numeric_text(std::string_view a, std::string_view b);

}  // namespace lb::recon
