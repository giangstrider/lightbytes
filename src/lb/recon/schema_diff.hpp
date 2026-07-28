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
  // "left" or "right" when one side had no types of its own and took the
  // other's. Carried on the result rather than only as a finding, because the
  // data report has to state it too: a reader who does not know the file was
  // untyped cannot judge what the comparison actually checked.
  std::string types_adopted_from;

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
  // Set by the caller when `adopt_types` ran, so the report can say the untyped
  // side's types came from somewhere rather than appearing to be its own.
  bool adopted_from_left = false;
  bool adopted_from_right = false;
};

// Copies column types and, if absent, the key from a typed schema onto an
// untyped one.
//
// A CSV has no types, and inferring them is how `00123` comes to be compared
// against `123`. Adopting the other side's is what makes CSV-against-a-table —
// the most common reconciliation there is — give the right answer without being
// configured. Returns true if anything was adopted, so the report can say so.
bool adopt_types(const RelationSchema& from, RelationSchema& into, bool case_sensitive);

// Copies the key alone, for an endpoint that has no notion of one. Separate from
// `adopt_types` because a Parquet file has perfectly good types and still no key,
// and blocking on that would make every file comparison need configuration.
bool adopt_key(const RelationSchema& from, RelationSchema& into, bool case_sensitive);

SchemaDiff diff_schemas(RelationSchema left, RelationSchema right, const DiffOptions& opts);

// Exit code for a completed comparison: 0 identical, 21 differences, 22 blocked.
// Named rather than inlined because scripts match on these (DESIGN §17.9).
int exit_code_for(const SchemaDiff& diff);

}  // namespace lb::recon
