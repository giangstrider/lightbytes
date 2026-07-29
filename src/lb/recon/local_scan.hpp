#pragma once

#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {

// The scan half for an endpoint with no SQL engine to push a digest into.
//
// Shared by the CSV reader and by DuckDB, and that sharing is the point: the CSV
// path's canonicalisation is the one held to the SQL renderers by the rig, so a
// second file format that reused *almost* the same logic would be a third
// implementation of §17.4 nobody had checked. There is one.

// Yields the next row as text, or false at the end. The row is indexed by the
// source's own column order, matching `column_names`.
using RowSource =
    std::function<std::expected<bool, Error>(std::vector<std::optional<std::string>>&)>;

// Reads every row, renders it canonically, and returns a cursor in key order —
// sorted through the external merge sort, so peak memory is the spill budget
// rather than the input.
std::expected<std::unique_ptr<IDigestCursor>, Error> local_sorted_scan(
    const ScanPlan& plan, const std::vector<std::string>& column_names, const RowSource& rows);

// The `--explain` second pass for the same endpoints: canonical values for a
// bounded key set, key columns first then value columns.
std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> local_fetch(
    const ScanPlan& plan, const std::vector<std::string>& column_names, const RowSource& rows,
    const std::vector<std::vector<std::string>>& keys);

}  // namespace lb::recon
