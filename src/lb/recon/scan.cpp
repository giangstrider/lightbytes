#include "lb/recon/scan.hpp"

#include <algorithm>
#include <cstddef>
#include <deque>

namespace lb::recon {
namespace {

using K = LogicalKind;

std::string qualified(EndpointKind engine, const QualifiedName& n) {
  if (n.ns.empty()) return quote_ident(engine, n.name);
  return quote_ident(engine, n.ns) + "." + quote_ident(engine, n.name);
}

// Whether a kind's canonical text orders the same way lexically as the engine
// orders the underlying value. True for everything whose canonical form is
// fixed-width or already order-preserving: ISO dates and timestamps, lowercase
// hex, dashed uuids, '0'/'1'.
bool lexical_ordered(K kind) {
  switch (kind) {
    case K::int16:
    case K::int32:
    case K::int64:
    case K::decimal:
    case K::float32:
    case K::float64: return false;  // "10" < "9" lexically
    default: return true;
  }
}

}  // namespace

ColumnInfo keyless_key_column() {
  ColumnInfo c;
  c.name = "_lb_row";
  c.logical = LogicalType{K::string, 0, 0};
  c.native_type = "text";
  return c;
}

std::string key_column_usable(const ColumnInfo& col) {
  switch (col.logical.kind) {
    case K::int16:
    case K::int32:
    case K::int64:
    case K::decimal:
    case K::boolean:
    case K::string:
    case K::uuid:
    case K::date:
    case K::time:
    case K::timestamp:
    case K::timestamptz:
      return {};
    case K::binary:
      // The canonical rendering is hex, and hex fed back as a literal for a
      // binary column compares against the ASCII bytes of the hex digits. The
      // page boundary would then be nonsense at every step.
      return "key column '" + col.name +
             "' is binary: its canonical rendering is hex, which is not a literal of its own "
             "type, so a paged scan cannot resume from it";
    case K::float32:
    case K::float64:
      return "key column '" + col.name +
             "' is floating point: a key must compare exactly, and a float only compares "
             "within a rounding";
    case K::interval:
    case K::json:
    case K::source_native:
      return "key column '" + col.name + "' (" + col.native_type +
             ") has no canonical rendering that orders the same way the engine does";
  }
  return "key column '" + col.name + "' has an unclassified type";
}

int compare_numeric_text(std::string_view a, std::string_view b) {
  // Zero has no sign, whatever the text says. The canonical rules already map
  // -0 to 0, so this only matters for input that came from somewhere else — but
  // a comparator that ordered -0 below 0 would put an engine's ORDER BY and this
  // function into disagreement over a value both of them call zero, and that
  // disagreement is the failure the whole ordering guard exists to prevent.
  const auto is_zero = [](std::string_view s) {
    if (!s.empty() && (s.front() == '-' || s.front() == '+')) s.remove_prefix(1);
    if (s.empty()) return false;
    for (const char c : s) {
      if (c != '0' && c != '.') return false;
    }
    return true;
  };
  if (is_zero(a) && is_zero(b)) return 0;

  const bool an = !a.empty() && a.front() == '-';
  const bool bn = !b.empty() && b.front() == '-';
  if (an != bn) return an ? -1 : 1;
  if (an) {
    a.remove_prefix(1);
    b.remove_prefix(1);
  }

  const auto split = [](std::string_view s) {
    const auto dot = s.find('.');
    return dot == std::string_view::npos
               ? std::pair<std::string_view, std::string_view>{s, {}}
               : std::pair<std::string_view, std::string_view>{s.substr(0, dot),
                                                               s.substr(dot + 1)};
  };
  auto [ai, af] = split(a);
  auto [bi, bf] = split(b);

  // The canonical form has no leading zeros, so a longer integer part is a
  // larger magnitude. Guard anyway: a non-canonical input must not silently
  // compare wrong.
  const auto strip = [](std::string_view s) {
    while (s.size() > 1 && s.front() == '0') s.remove_prefix(1);
    return s;
  };
  ai = strip(ai);
  bi = strip(bi);

  int cmp = 0;
  if (ai.size() != bi.size()) {
    cmp = ai.size() < bi.size() ? -1 : 1;
  } else if (ai != bi) {
    cmp = ai < bi ? -1 : 1;
  } else {
    // Same integer part: compare fractions positionally, padding the shorter.
    const std::size_t n = std::max(af.size(), bf.size());
    for (std::size_t i = 0; i < n && cmp == 0; ++i) {
      const char ca = i < af.size() ? af[i] : '0';
      const char cb = i < bf.size() ? bf[i] : '0';
      if (ca != cb) cmp = ca < cb ? -1 : 1;
    }
  }
  return an ? -cmp : cmp;
}

int compare_keys(const std::vector<ColumnInfo>& key_columns, const std::vector<std::string>& a,
                 const std::vector<std::string>& b) {
  const std::size_t n = std::min({key_columns.size(), a.size(), b.size()});
  for (std::size_t i = 0; i < n; ++i) {
    const int c = lexical_ordered(key_columns[i].logical.kind)
                      ? (a[i] == b[i] ? 0 : (a[i] < b[i] ? -1 : 1))
                      : compare_numeric_text(a[i], b[i]);
    if (c != 0) return c;
  }
  return 0;
}

std::expected<std::string, Error> build_scan_sql(EndpointKind engine, const ScanPlan& plan,
                                                 const std::vector<std::string>& after_key,
                                                 std::size_t limit, bool inclusive) {
  if (plan.key_columns.empty()) {
    return std::unexpected(Error{ErrorClass::recon_incomparable,
                                 "a scan needs a key; nothing orders the two streams otherwise"});
  }

  // Keyless: the digest IS the key, so it is selected once and used for the
  // ordering, the page boundary and the join. No index can serve that ordering
  // and none could — there is nothing to index on — so the engine sorts, which
  // is inherent to the question rather than a shortcoming of the plan.
  if (plan.keyless) {
    std::vector<std::string> all;
    for (const auto& v : plan.value_columns) {
      auto e = canonical_expr(engine, v, plan.canonical);
      if (!e) return std::unexpected(e.error());
      all.push_back(*e);
    }
    if (all.empty()) {
      return std::unexpected(Error{ErrorClass::recon_incomparable,
                                   "a keyless comparison needs at least one comparable column"});
    }
    const std::string digest = md5_hex(engine, concat_canonical(engine, all));
    std::string sql = "SELECT " + digest + " AS lb_k0, " + digest + " AS lb_digest FROM " +
                      qualified(engine, plan.relation);
    std::vector<std::string> kc;
    if (!plan.where.empty()) kc.push_back("(" + plan.where + ")");
    if (!after_key.empty()) {
      kc.push_back(digest + (inclusive ? " >= " : " > ") + quote_literal(engine, after_key[0]));
    }
    for (std::size_t i = 0; i < kc.size(); ++i) sql += (i == 0 ? " WHERE " : " AND ") + kc[i];
    return sql + " ORDER BY " + digest + " LIMIT " + std::to_string(limit);
  }

  std::string select;
  std::vector<std::string> key_exprs;
  for (std::size_t i = 0; i < plan.key_columns.size(); ++i) {
    auto e = canonical_expr(engine, plan.key_columns[i], plan.canonical);
    if (!e) return std::unexpected(e.error());
    key_exprs.push_back(*e);
    // Aliased out of the way, and this is not cosmetic. `SELECT id::text … ORDER
    // BY id` resolves `id` against the OUTPUT columns first on all three
    // engines, and the output column here is the *canonical text* — so the scan
    // came back in lexical order (1, 10, 100, …, 109, 11) while the comparator
    // used numeric order. Every row would have been reported as missing on both
    // sides. The stream-ascending check in merge_compare is what caught it.
    select += (select.empty() ? "" : ", ") + *e + " AS lb_k" + std::to_string(i);
  }

  if (plan.need_row_digest) {
    // The row digest covers the key columns too. A key is part of the row, and
    // excluding it would make two rows with different keys and identical
    // payloads hash the same — harmless for a keyed join, wrong the moment
    // anything keyless reuses this.
    std::vector<std::string> all = key_exprs;
    for (const auto& v : plan.value_columns) {
      auto e = canonical_expr(engine, v, plan.canonical);
      if (!e) return std::unexpected(e.error());
      all.push_back(*e);
    }
    select += ", " + md5_hex(engine, concat_canonical(engine, all)) + " AS lb_digest";
  }

  std::string sql = "SELECT " + select + " FROM " + qualified(engine, plan.relation);

  std::vector<std::string> conds;
  if (!plan.where.empty()) conds.push_back("(" + plan.where + ")");
  if (!plan.until_key.empty()) {
    // Same terms as the ORDER BY, collation included — see the boundary comment
    // below; an upper bound under a different collation is the same silent
    // skip-or-repeat, at the far end.
    std::string lhs, rhs;
    for (std::size_t i = 0; i < plan.key_columns.size() && i < plan.until_key.size(); ++i) {
      lhs += (lhs.empty() ? "" : ", ") + order_term(engine, plan.key_columns[i]);
      rhs += (rhs.empty() ? "" : ", ") + quote_literal(engine, plan.until_key[i]);
    }
    conds.push_back(plan.key_columns.size() == 1 ? lhs + " <= " + rhs
                                                 : "(" + lhs + ") <= (" + rhs + ")");
  }
  if (!after_key.empty()) {
    // The page boundary must be expressed in exactly the terms the ORDER BY uses,
    // collation included. `sku > 'abc'` under the database's default collation
    // while the ORDER BY says `COLLATE "C"` is two different orders, and the page
    // then skips or repeats rows at every boundary — silently.
    //
    // The literal is the canonical text, which is why `key_column_usable()`
    // restricts keys to kinds whose canonical rendering is also a valid literal
    // of their own type. Hex is not: a bytea column compared against 'a1b2'
    // compares against the four ASCII bytes of that string.
    std::string lhs, rhs;
    for (std::size_t i = 0; i < plan.key_columns.size() && i < after_key.size(); ++i) {
      if (auto why = key_column_usable(plan.key_columns[i]); !why.empty()) {
        return std::unexpected(Error{ErrorClass::recon_incomparable, why});
      }
      lhs += (lhs.empty() ? "" : ", ") + order_term(engine, plan.key_columns[i]);
      rhs += (rhs.empty() ? "" : ", ") + quote_literal(engine, after_key[i]);
    }
    // A one-element row constructor is legal everywhere but reads badly next to
    // a COLLATE, so the common case is written plainly.
    const char* op = inclusive ? " >= " : " > ";
    conds.push_back(plan.key_columns.size() == 1 ? lhs + op + rhs
                                                 : "(" + lhs + ")" + op + "(" + rhs + ")");
  }
  for (std::size_t i = 0; i < conds.size(); ++i) {
    sql += (i == 0 ? " WHERE " : " AND ") + conds[i];
  }

  std::string order;
  for (const auto& k : plan.key_columns) {
    order += (order.empty() ? "" : ", ") + order_term(engine, k);
  }
  sql += " ORDER BY " + order + " LIMIT " + std::to_string(limit);
  return sql;
}

std::expected<std::string, Error> build_fetch_sql(
    EndpointKind engine, const ScanPlan& plan,
    const std::vector<std::vector<std::string>>& keys) {
  if (keys.empty()) {
    return std::unexpected(Error{ErrorClass::internal, "build_fetch_sql with no keys"});
  }
  std::string select;
  for (std::size_t i = 0; i < plan.key_columns.size(); ++i) {
    auto e = canonical_expr(engine, plan.key_columns[i], plan.canonical);
    if (!e) return std::unexpected(e.error());
    // Aliased for the same reason as in build_scan_sql: an unaliased `id::text`
    // is named `id`, and the ORDER BY below would then sort the rendered text
    // rather than the column.
    select += (select.empty() ? "" : ", ") + *e + " AS lb_k" + std::to_string(i);
  }
  for (std::size_t i = 0; i < plan.value_columns.size(); ++i) {
    auto e = canonical_expr(engine, plan.value_columns[i], plan.canonical);
    if (!e) return std::unexpected(e.error());
    select += ", " + *e + " AS lb_v" + std::to_string(i);
  }

  std::string lhs;
  for (const auto& k : plan.key_columns) {
    lhs += (lhs.empty() ? "" : ", ") + quote_ident(engine, k.name);
  }
  std::string in_list;
  for (const auto& key : keys) {
    std::string tuple;
    for (const auto& v : key) tuple += (tuple.empty() ? "" : ", ") + quote_literal(engine, v);
    in_list += (in_list.empty() ? "" : ", ") + ("(" + tuple + ")");
  }

  std::string sql = "SELECT " + select + " FROM " + qualified(engine, plan.relation) + " WHERE (" +
                    lhs + ") IN (" + in_list + ")";
  if (!plan.where.empty()) sql += " AND (" + plan.where + ")";
  std::string order;
  for (const auto& k : plan.key_columns) {
    order += (order.empty() ? "" : ", ") + order_term(engine, k);
  }
  return sql + " ORDER BY " + order;
}

namespace {

class KeysetCursor final : public IDigestCursor {
 public:
  KeysetCursor(EndpointKind engine, ScanPlan plan, PageFn page)
      : engine_(engine), plan_(std::move(plan)), page_(std::move(page)) {
    last_key_ = plan_.after_key;
  }

  std::expected<std::optional<DigestRow>, Error> next() override {
    if (buffer_.empty()) {
      if (exhausted_) return std::nullopt;
      if (auto r = load(); !r) return std::unexpected(r.error());
      if (buffer_.empty()) return std::nullopt;
    }
    DigestRow row = std::move(buffer_.front());
    buffer_.pop_front();
    return row;
  }

 private:
  std::expected<void, Error> load() {
    // A non-unique key needs an inclusive boundary, and then the rows already
    // emitted at that boundary have to be skipped by count — there is nothing
    // else to distinguish them by. `limit` grows when a page turns out to be
    // entirely boundary rows, so a key with more duplicates than the page size
    // makes progress instead of looping.
    const bool inclusive = plan_.keyless;
    std::size_t limit = plan_.page;
    while (true) {
      auto sql = build_scan_sql(engine_, plan_, last_key_, limit, inclusive);
      if (!sql) return std::unexpected(sql.error());
      auto rows = page_(*sql);
      if (!rows) return std::unexpected(rows.error());
      const std::size_t returned = rows->size();
      if (auto r = absorb(*rows); !r) return std::unexpected(r.error());
      if (!buffer_.empty()) return {};
      if (returned < limit) {
        exhausted_ = true;
        return {};
      }
      // Every row was a duplicate of the boundary; ask for more of them.
      limit *= 2;
    }
  }

  std::expected<void, Error> absorb(
      const std::vector<std::vector<std::optional<std::string>>>& rows) {
    const std::size_t nkeys = plan_.key_columns.size();
    std::size_t to_skip = plan_.keyless ? boundary_run_ : 0;
    for (const auto& r : rows) {
      DigestRow row;
      row.key.reserve(nkeys);
      for (std::size_t i = 0; i < nkeys && i < r.size(); ++i) {
        // A NULL key column is not a key. Rendered as the same "-1:"-shaped
        // sentinel the row digest uses so it at least sorts deterministically
        // rather than becoming an empty string that collides with a real one.
        row.key.push_back(r[i].value_or("\x01NULL"));
      }
      if (plan_.need_row_digest && r.size() > nkeys) {
        row.row_digest = r[nkeys].value_or("");
      }
      if (to_skip > 0 && !last_key_.empty() &&
          compare_keys(plan_.key_columns, row.key, last_key_) == 0) {
        --to_skip;
        continue;
      }
      buffer_.push_back(std::move(row));
    }
    if (!buffer_.empty()) {
      const auto& last = buffer_.back().key;
      // How many trailing rows share the new boundary, including any carried
      // over from the previous page.
      std::size_t run = 0;
      for (auto it = buffer_.rbegin(); it != buffer_.rend(); ++it) {
        if (compare_keys(plan_.key_columns, it->key, last) != 0) break;
        ++run;
      }
      if (!last_key_.empty() && compare_keys(plan_.key_columns, last, last_key_) == 0) {
        run += boundary_run_;
      }
      boundary_run_ = run;
      last_key_ = last;
    }
    return {};
  }

  EndpointKind engine_;
  ScanPlan plan_;
  PageFn page_;
  std::deque<DigestRow> buffer_;
  std::vector<std::string> last_key_;
  std::size_t boundary_run_ = 0;
  bool exhausted_ = false;
};

}  // namespace

std::unique_ptr<IDigestCursor> make_keyset_cursor(EndpointKind engine, ScanPlan plan,
                                                  PageFn page) {
  return std::make_unique<KeysetCursor>(engine, std::move(plan), std::move(page));
}

}  // namespace lb::recon
