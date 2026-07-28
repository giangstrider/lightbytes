#include "lb/recon/metrics.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdlib>

#include "lb/recon/scan.hpp"

namespace lb::recon {
namespace {

std::string qualified(EndpointKind engine, const QualifiedName& n) {
  if (n.ns.empty()) return quote_ident(engine, n.name);
  return quote_ident(engine, n.ns) + "." + quote_ident(engine, n.name);
}

std::string where_clause(const std::string& where) {
  return where.empty() ? "" : " WHERE (" + where + ")";
}

std::string count_sql(EndpointKind engine, const QualifiedName& rel, const std::string& where) {
  const std::string cast = engine == EndpointKind::postgres ? "count(*)::text"
                           : engine == EndpointKind::mysql  ? "CAST(COUNT(*) AS CHAR)"
                                                            : "toString(count())";
  return "SELECT " + cast + " FROM " + qualified(engine, rel) + where_clause(where);
}

std::string distinct_sql(EndpointKind engine, const QualifiedName& rel, const ColumnInfo& col,
                         const std::string& where) {
  const std::string c = quote_ident(engine, col.name);
  const std::string expr = "count(DISTINCT " + c + ")";
  const std::string cast = engine == EndpointKind::postgres ? expr + "::text"
                           : engine == EndpointKind::mysql  ? "CAST(" + expr + " AS CHAR)"
                                                            : "toString(uniqExact(" + c + "))";
  return "SELECT " + cast + " FROM " + qualified(engine, rel) + where_clause(where);
}

std::string nulls_sql(EndpointKind engine, const QualifiedName& rel, const ColumnInfo& col,
                      const std::string& where) {
  const std::string c = quote_ident(engine, col.name);
  const std::string cond = c + " IS NULL";
  const std::string full = where.empty() ? " WHERE " + cond : where_clause(where) + " AND " + cond;
  const std::string cast = engine == EndpointKind::postgres ? "count(*)::text"
                           : engine == EndpointKind::mysql  ? "CAST(COUNT(*) AS CHAR)"
                                                            : "toString(count())";
  return "SELECT " + cast + " FROM " + qualified(engine, rel) + full;
}

// `SELECT <canonical(col)> FROM (SELECT <agg>(col) AS col FROM rel WHERE …) x`
//
// Aliasing the aggregate back to the column's own name is what lets the existing
// canonical expression apply to it untouched. Without that, every aggregate would
// need its own rendering rule and the two would drift apart — which is exactly
// how the snapshot and CDC paths once disagreed about DATETIME(3).
std::expected<std::string, Error> agg_sql(EndpointKind engine, const QualifiedName& rel,
                                          const ColumnInfo& col, const char* fn,
                                          const CanonicalOptions& canon,
                                          const std::string& where) {
  auto outer = canonical_expr(engine, col, canon);
  if (!outer) return std::unexpected(outer.error());
  const std::string c = quote_ident(engine, col.name);
  return "SELECT " + *outer + " FROM (SELECT " + fn + "(" + c + ") AS " + c + " FROM " +
         qualified(engine, rel) + where_clause(where) + ") lb_agg";
}

// A numeric view of a canonical value, for the tolerance comparisons. Returns
// false when either side is not a number, in which case only exact equality can
// mean anything.
bool as_number(const std::optional<std::string>& v, double& out) {
  if (!v.has_value() || v->empty()) return false;
  char* end = nullptr;
  out = std::strtod(v->c_str(), &end);
  return end != nullptr && *end == '\0';
}

std::string row_text(const std::vector<std::optional<std::string>>& row) {
  std::string s;
  for (const auto& v : row) {
    s += (s.empty() ? "" : " | ") + (v.has_value() ? *v : std::string("NULL"));
  }
  return s;
}

}  // namespace

std::expected<Tolerance, Error> Tolerance::parse(std::string_view text) {
  Tolerance t;
  if (text.empty() || text == "exact") return t;
  const auto colon = text.find(':');
  if (colon != std::string_view::npos) {
    const auto kind = text.substr(0, colon);
    const std::string rest(text.substr(colon + 1));
    if (kind == "tolerance") {
      t.kind = Kind::absolute;
      t.value = std::strtod(rest.c_str(), nullptr);
      return t;
    }
    if (kind == "pct") {
      t.kind = Kind::percent;
      t.value = std::strtod(rest.c_str(), nullptr);
      return t;
    }
  }
  return std::unexpected(Error{ErrorClass::config,
                               "unknown metric comparison '" + std::string(text) +
                                   "'; expected exact, tolerance:<n> or pct:<n>"});
}

bool Tolerance::agree(const std::optional<std::string>& l,
                      const std::optional<std::string>& r) const {
  if (l.has_value() != r.has_value()) return false;
  if (!l.has_value()) return true;
  if (*l == *r) return true;
  if (kind == Kind::exact) return false;
  double a = 0, b = 0;
  // A tolerance on something that is not a number cannot be honoured, and
  // pretending otherwise would silently pass any two strings.
  if (!as_number(l, a) || !as_number(r, b)) return false;
  const double diff = std::fabs(a - b);
  // Both the difference and the bound are doubles, so a difference the operator
  // wrote down as exactly the tolerance is not reliably inside it: 100.01 parses
  // a shade above 100.01, and `tolerance:0.01` on a money column would then
  // reject the very case it was set for. The slack is relative, so it scales
  // with the bound and never widens a tolerance meaningfully.
  const auto within = [](double d, double bound) {
    return d <= bound * (1.0 + 1e-9) + 1e-12;
  };
  if (kind == Kind::absolute) return within(diff, value);
  const double scale = std::max(std::fabs(a), std::fabs(b));
  return scale == 0 ? diff == 0 : within((diff / scale) * 100.0, value);
}

std::expected<std::vector<MetricSpec>, Error> builtin_metrics(
    EndpointKind le, const RelationSchema& left, EndpointKind re, const RelationSchema& right,
    const std::vector<std::string>& compared_columns, const CanonicalOptions& canon,
    const std::string& where) {
  std::vector<MetricSpec> out;

  MetricSpec rows;
  rows.name = "count";
  rows.left_sql = count_sql(le, left.name, where);
  rows.right_sql = count_sql(re, right.name, where);
  out.push_back(std::move(rows));

  for (const auto& name : compared_columns) {
    const ColumnInfo* lc = left.find(name, false);
    const ColumnInfo* rc = right.find(name, false);
    if (lc == nullptr || rc == nullptr) continue;

    MetricSpec d;
    d.name = "distinct(" + name + ")";
    d.left_sql = distinct_sql(le, left.name, *lc, where);
    d.right_sql = distinct_sql(re, right.name, *rc, where);
    out.push_back(std::move(d));

    if (lc->nullable || rc->nullable) {
      MetricSpec n;
      n.name = "nulls(" + name + ")";
      n.left_sql = nulls_sql(le, left.name, *lc, where);
      n.right_sql = nulls_sql(re, right.name, *rc, where);
      out.push_back(std::move(n));
    }

    // Only where an aggregate means something. A sum over text is not a
    // comparison, it is an error waiting for the engine to phrase it.
    const auto k = lc->logical.kind;
    const bool numeric = k == LogicalKind::int16 || k == LogicalKind::int32 ||
                         k == LogicalKind::int64 || k == LogicalKind::decimal ||
                         k == LogicalKind::float32 || k == LogicalKind::float64;
    if (!numeric) continue;
    for (const char* fn : {"sum", "min", "max"}) {
      auto ls = agg_sql(le, left.name, *lc, fn, canon, where);
      auto rs = agg_sql(re, right.name, *rc, fn, canon, where);
      if (!ls || !rs) continue;  // a column with no canonical rendering simply has no aggregate
      MetricSpec m;
      m.name = std::string(fn) + "(" + name + ")";
      m.left_sql = *ls;
      m.right_sql = *rs;
      out.push_back(std::move(m));
    }
  }
  return out;
}

MetricResult compare_metric(const MetricSpec& spec,
                            const std::vector<std::vector<std::optional<std::string>>>& left,
                            const std::vector<std::vector<std::optional<std::string>>>& right,
                            std::size_t max_rows) {
  MetricResult r;
  r.name = spec.name;
  r.ran = true;
  r.left_rows = left.size();
  r.right_rows = right.size();
  if (!left.empty() && !left[0].empty()) r.left = left[0][0];
  if (!right.empty() && !right[0].empty()) r.right = right[0][0];

  // One row, one column: the overwhelmingly common shape, and the only one where
  // a tolerance is meaningful.
  if (left.size() == 1 && right.size() == 1 && left[0].size() == 1 && right[0].size() == 1) {
    r.agreed = spec.tolerance.agree(r.left, r.right);
    if (!r.agreed) r.detail = "values differ";
    return r;
  }

  // Otherwise a result set. Sorted locally rather than requiring the caller's
  // query to carry an ORDER BY: two engines are free to return a GROUP BY in
  // different orders, and that is not a difference in the data.
  std::vector<std::string> l, rr;
  l.reserve(left.size());
  rr.reserve(right.size());
  for (const auto& row : left) l.push_back(row_text(row));
  for (const auto& row : right) rr.push_back(row_text(row));
  std::sort(l.begin(), l.end());
  std::sort(rr.begin(), rr.end());

  std::size_t i = 0, j = 0;
  while (i < l.size() || j < rr.size()) {
    if (j >= rr.size() || (i < l.size() && l[i] < rr[j])) {
      if (r.differing_rows.size() < max_rows) r.differing_rows.emplace_back(l[i], "");
      ++i;
    } else if (i >= l.size() || rr[j] < l[i]) {
      if (r.differing_rows.size() < max_rows) r.differing_rows.emplace_back("", rr[j]);
      ++j;
    } else {
      ++i;
      ++j;
    }
  }
  r.agreed = r.differing_rows.empty() && l.size() == rr.size();
  if (!r.agreed) {
    r.detail = std::to_string(l.size()) + " row(s) left, " + std::to_string(rr.size()) +
               " right; the listed rows appear on one side only";
  }
  return r;
}

}  // namespace lb::recon
