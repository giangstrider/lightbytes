#pragma once

#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "lb/recon/compare.hpp"
#include "lb/recon/metrics.hpp"
#include "lb/recon/endpoint.hpp"
#include "lb/recon/scan.hpp"
#include "lb/recon/schema_diff.hpp"

namespace lb::recon {


// One column of one differing row, with both renderings. This is what turns an
// alarming report into an actionable one: "amount: left=10.50 right=10.5" tells
// an operator whether they are looking at drift or at a canonicalisation bug.
struct ExplainedCell {
  std::string column;
  std::optional<std::string> left;
  std::optional<std::string> right;
};

struct ExplainedRow {
  std::vector<std::string> key;
  std::vector<ExplainedCell> cells;  // only the columns that differ
};

// Pairs up the two `fetch` results by key and keeps the cells that disagree.
std::vector<ExplainedRow> explain_rows(
    const ScanPlan& plan, const std::vector<std::string>& column_names,
    const std::vector<std::vector<std::string>>& keys,
    const std::vector<std::vector<std::optional<std::string>>>& left,
    const std::vector<std::vector<std::optional<std::string>>>& right);

// rechecked / still-differing, when a second look ran.
using RecheckResult = std::optional<std::pair<std::size_t, std::size_t>>;

std::string render_compare(const CompareStats& stats, const SchemaDiff& diff,
                           const std::string& left_label, const std::string& right_label,
                           bool rows_mode, const std::vector<std::string>& compared_columns,
                           const std::vector<ExplainedRow>& explained, RecheckResult recheck);

std::string render_metrics(const std::vector<MetricResult>& results, const SchemaDiff& diff,
                           const std::string& left_label, const std::string& right_label);
std::string render_metrics_json(const std::vector<MetricResult>& results, const SchemaDiff& diff,
                                const std::string& left_label, const std::string& right_label);

std::string render_compare_json(const CompareStats& stats, const SchemaDiff& diff,
                                const std::string& left_label, const std::string& right_label,
                                bool rows_mode,
                                const std::vector<std::string>& compared_columns,
                                const std::vector<ExplainedRow>& explained,
                                RecheckResult recheck);

// Rendering is separate from the comparison so the comparison can be unit-tested
// without capturing stdout, and so the JSON and the human view cannot drift into
// disagreeing about what was found.

std::string render_schema(const RelationSchema& schema, const std::string& endpoint_label);
std::string render_schema_json(const RelationSchema& schema, const std::string& endpoint_label);

std::string render_diff(const SchemaDiff& diff, const std::string& left_label,
                        const std::string& right_label);
std::string render_diff_json(const SchemaDiff& diff, const std::string& left_label,
                             const std::string& right_label);

}  // namespace lb::recon
