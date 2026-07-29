#pragma once

#include <cstddef>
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

// What a second look found, when one ran.
struct RecheckOutcome {
  std::size_t rechecked = 0;
  std::size_t still_differing = 0;
  // True only when the destination's watermark was OBSERVED to reach the source
  // position captured at scan start (`--on-lag recheck`). That is the only thing that
  // licenses calling a resolved difference "replication lag": under `--recheck`'s
  // guessed sleep, "resolved" means no more than "changed between two reads", and
  // reporting the stronger claim there would be the tool telling an operator a
  // destination is healthy on the strength of a timer.
  bool watermark_confirmed = false;
};
using RecheckResult = std::optional<RecheckOutcome>;

std::string render_compare(const CompareStats& stats, const SchemaDiff& diff,
                           const std::string& left_label, const std::string& right_label,
                           bool rows_mode, const std::vector<std::string>& compared_columns,
                           const std::vector<ExplainedRow>& explained, RecheckResult recheck);

// Statements that would make the right side match the left, for a human to read
// and run. Recon never applies them: invariant 6 is not suspended because the
// verb sounds administrative, and a tool that both decides what is wrong and
// fixes it has no independent check on its own canonicalisation — which is the
// part most likely to be wrong.
std::string render_repair_sql(const SchemaDiff& diff,
                              const std::vector<std::vector<std::string>>& only_left,
                              const std::vector<std::vector<std::string>>& only_right,
                              const std::vector<ExplainedRow>& differing,
                              const std::vector<std::string>& compared_columns,
                              std::size_t total_only_left, std::size_t total_only_right,
                              std::size_t total_differing);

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

// `show_all` prints every column. Off by default: a sixty-column table with
// three findings buries them in fifty-seven rows that all say `identical`, and a
// report nobody reads to the end is a report that does not work.
std::string render_diff(const SchemaDiff& diff, const std::string& left_label,
                        const std::string& right_label, bool show_all = false);
std::string render_diff_json(const SchemaDiff& diff, const std::string& left_label,
                             const std::string& right_label);

}  // namespace lb::recon
