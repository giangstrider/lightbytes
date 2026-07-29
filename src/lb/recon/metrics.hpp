#pragma once

#include <cstddef>
#include <expected>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/canonical.hpp"
#include "lb/recon/endpoint.hpp"

namespace lb::recon {

// Aggregate comparison (DESIGN §17.6).
//
// This needs none of the merge-join machinery and should not pay for it: one
// query per side, one result set each, compared under the same canonical
// rendering the row comparison uses. That reuse is the point — a `sum(amount)`
// of 100.00 on one engine and 100 on the other is the same number, and the rule
// that says so already exists.

// How two values are held to agree.
struct Tolerance {
  enum class Kind { exact, absolute, percent } kind = Kind::exact;
  double value = 0;

  // "exact" | "tolerance:0.01" | "pct:0.5". Anything else is a config error
  // rather than a silent fallback to exact, which would quietly weaken a check
  // the operator thought they had tightened.
  static std::expected<Tolerance, Error> parse(std::string_view text);
  bool agree(const std::optional<std::string>& l, const std::optional<std::string>& r) const;
};

struct MetricSpec {
  std::string name;
  // Empty for a built-in; otherwise the caller's own SQL, run verbatim.
  std::string left_sql;
  std::string right_sql;
  Tolerance tolerance;
  // True when the two SQL strings came from config rather than being generated.
  bool custom = false;
};

struct MetricResult {
  std::string name;
  bool ran = false;
  bool agreed = false;
  std::string detail;
  // First row, first column of each side — the shape almost every metric has,
  // kept for the summary line.
  std::optional<std::string> left;
  std::optional<std::string> right;
  // Rows that differ, bounded. Populated for multi-row result sets.
  std::vector<std::pair<std::string, std::string>> differing_rows;
  std::size_t left_rows = 0;
  std::size_t right_rows = 0;
};

// The built-ins, generated per engine so the rendered result is canonical.
//
// `sum`, `min` and `max` are computed in a subquery aliased back to the column's
// own name, so the canonical expression for that column applies to the aggregate
// unchanged rather than needing a second rendering path.
std::expected<std::vector<MetricSpec>, Error> builtin_metrics(
    EndpointKind left_engine, const RelationSchema& left, EndpointKind right_engine,
    const RelationSchema& right, const std::vector<std::string>& compared_columns,
    const CanonicalOptions& canon, const std::string& where);

// Compares two result sets. Rows are ordered locally before comparison, so a
// caller's `GROUP BY` need not carry an `ORDER BY` and two engines' arbitrary
// grouping order cannot masquerade as a difference.
MetricResult compare_metric(const MetricSpec& spec,
                            const std::vector<std::vector<std::optional<std::string>>>& left,
                            const std::vector<std::vector<std::optional<std::string>>>& right,
                            std::size_t max_rows);

}  // namespace lb::recon
