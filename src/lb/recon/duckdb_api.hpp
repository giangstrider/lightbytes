#pragma once

#include <expected>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"

namespace lb::recon {

// DuckDB, loaded at runtime through its C API (DESIGN §17.8).
//
// `dlopen` rather than linked, so there is ONE artifact per platform instead of
// a `lightbytes` and a `lightbytes-full` whose users would reliably download the
// wrong one. File formats light up when the library is present and a clean error
// names the fix when it is not. No build-time cost, no CI cost, and the C API is
// stable and versioned in a way the C++ one is not.
//
// The honest limit, which belongs in the error message and not a footnote: a
// fully static musl binary cannot `dlopen` anything, so the static artifact tops
// out at the core formats. That is the right trade — the static build exists for
// dropping one file on a box, and the person reconciling an Excel export is on a
// workstation — but it is a real limit.

class DuckDb {
 public:
  // Loads the library and opens an in-memory database. The error names the
  // library it looked for and how to install it, because "not found" on its own
  // sends people to the wrong place.
  static std::expected<DuckDb, Error> open();

  DuckDb(DuckDb&&) noexcept;
  DuckDb& operator=(DuckDb&&) noexcept;
  DuckDb(const DuckDb&) = delete;
  DuckDb& operator=(const DuckDb&) = delete;
  ~DuckDb();

  // Every value comes back as text, which is exactly what the canonicaliser
  // wants — DuckDB is a reader here, not a compute engine, so nothing is pushed
  // down and no fourth SQL dialect has to be written or verified.
  struct Rows {
    std::vector<std::string> columns;
    std::vector<std::string> types;  // DuckDB's own type names
    std::vector<std::vector<std::optional<std::string>>> rows;
  };

  std::expected<Rows, Error> query(const std::string& sql) const;

  // The library version, for the report.
  std::string version() const;

  // True if the shared library can be found at all. Used by `check` and by the
  // endpoint factory so an unavailable DuckDB is reported once, clearly.
  static bool available();

 private:
  DuckDb() = default;
  struct Impl;
  Impl* impl_ = nullptr;
};

// A DuckDB table function for a path, chosen by extension:
//   .parquet -> read_parquet   .csv/.tsv -> read_csv_auto
//   .json/.ndjson -> read_json_auto        .xlsx -> read_xlsx (needs the excel extension)
// Unknown extensions are refused by name rather than guessed at.
std::expected<std::string, Error> duckdb_table_function(const std::string& path);

// `iceberg_scan('<uri>')`. An Iceberg table is a directory of Parquet plus
// metadata, so it is selected by the endpoint kind rather than by a file
// extension.
std::string duckdb_iceberg_scan(const std::string& uri);

// The statements that make an object store reachable: LOAD httpfs, and a secret
// carrying the credentials. Returned rather than executed so the caller decides
// when — and so they are testable without a DuckDB present.
std::vector<std::string> duckdb_s3_setup(const std::string& region, const std::string& endpoint,
                                         const std::string& key, const std::string& secret,
                                         const std::string& token, bool path_style);

}  // namespace lb::recon
