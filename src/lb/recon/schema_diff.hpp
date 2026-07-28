#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lb/recon/compat.hpp"
#include "lb/recon/endpoint.hpp"

namespace lb::recon {

// Ordered by severity; a report thresholds on the worst one.
enum class Severity : std::uint8_t { ok = 0, note = 1, warning = 2, blocker = 3 };

std::string_view to_string(Severity s);

// A relation-level finding: something true of the pair rather than of one column.
struct Finding {
  Severity severity = Severity::note;
  std::string title;
  std::string detail;
  std::string remediation;
};

struct ColumnDiff {
  std::string name;  // the left's name, or the right's where the left has none
  std::optional<ColumnInfo> left;
  std::optional<ColumnInfo> right;
  Interchange interchange = Interchange::identical;
  Comparability comparability = Comparability::exact;
  std::string note;
  bool is_key = false;
  // Excluded by `[[recon.table]] exclude_columns` — reported, never counted.
  bool excluded = false;
  // Whether a data comparison would actually compare this column. False for an
  // excluded column, a not-comparable one, and a float with no tolerance set.
  bool compared = true;
};

struct SchemaDiff {
  RelationSchema left;
  RelationSchema right;
  std::vector<ColumnDiff> columns;
  std::vector<Finding> findings;
  // Key columns as the comparison would use them, after any override.
  std::vector<std::string> key_columns;

  Severity worst() const;
  // Any column that is not `identical`, or missing on either side.
  bool has_differences() const;
  // A data comparison cannot be planned from this pair.
  bool blocked() const;
  std::size_t compared_columns() const;
};

struct DiffOptions {
  // Warehouses upper-case everything, so name matching folds case by default.
  bool case_sensitive = false;
  std::vector<std::string> exclude_columns;
  // Overrides both sides' keys, for a destination that declares none.
  std::vector<std::string> key_override;
  // Set when `[[recon.table]] float_tolerance` is configured; without it, a float
  // column is reported and left out of the comparison rather than compared
  // exactly, which would report drift on every healthy pipeline.
  bool have_float_tolerance = false;
  // Compare JSON as raw text (`--json-mode text`), for a caller who knows their
  // writer is stable.
  bool json_as_text = false;
};

SchemaDiff diff_schemas(RelationSchema left, RelationSchema right, const DiffOptions& opts);

// Exit code for a completed comparison: 0 identical, 21 differences, 22 blocked.
// Named rather than inlined because scripts match on these (DESIGN §17.9).
int exit_code_for(const SchemaDiff& diff);

}  // namespace lb::recon
