#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/format/json.hpp"
#include "lb/net/http.hpp"
#include "lb/sink/sink.hpp"

namespace lb::sink {

// ============================================================================
//  EXPERIMENTAL — this sink has never run against a live Databricks workspace.
//
//  Tested, and by something independent:
//    * every SQL statement it generates (COPY INTO, MERGE, DDL, the progress upsert)
//    * the Parquet journal it stages — pyarrow reads it back
//    * every request payload — parsed by our own JSON parser AND cross-checked
//      against Python's `json`
//    * the deterministic staged file names
//
//  NOT tested, because there is no workspace to test against:
//    * whether the SQL Statement Execution API accepts these requests
//    * whether the Unity Catalog Files API accepts a plain PUT of a Parquet body
//    * the statement-polling path, including which states are terminal
//    * every HTTP status path
//
//  Do not read the presence of this file as a claim that Postgres → Databricks works.
// ============================================================================
//
// Shape: PUT the Parquet change journal into a Unity Catalog volume, `COPY INTO` a staging
// table, MERGE into the target, record progress. All of it through two REST APIs, so there
// is no driver, no JDBC and no JVM.
//
// **Why `COPY INTO` and not a direct MERGE from the file.** COPY INTO on Delta is natively
// idempotent by file name: a file already ingested into a table is skipped. That is the
// exactly-once guard, and it is cheap. It is *not* sufficient on its own — a replayed run can
// produce differently-named files covering overlapping positions, because batch boundaries
// depend on seal timing — so the MERGE's QUALIFY dedup is the backstop. Two mechanisms,
// because the file-name one silently stops applying exactly when boundaries shift.
//
// **The statement API is asynchronous above a threshold.** A request can come back with a
// statement id and a PENDING state instead of a result, so every statement is polled to a
// terminal state. Treating a PENDING response as success would report progress for a MERGE
// that had not run — which is the one thing a sink must never do.

class DatabricksSink final : public ISink {
 public:
  static std::expected<std::unique_ptr<DatabricksSink>, Error> open(const SinkDatabricks& cfg,
                                                                    std::string pipeline_id);

  std::expected<void, Error> ensure_metadata() override;
  std::expected<Position, Error> read_watermark() override;
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;
  std::expected<void, Error> advance_watermark(const Position& pos) override;
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;
  bool set_redirect(RelationRedirect) override { return false; }
  std::string describe() const override;

 private:
  DatabricksSink(SinkDatabricks cfg, std::string pipeline_id)
      : cfg_(std::move(cfg)), pipeline_id_(std::move(pipeline_id)) {}

  // Runs a statement to a terminal state, returning the final response document.
  std::expected<format::Value, Error> statement(const std::string& sql);
  std::expected<void, Error> put_file(const std::string& path, const std::string& body);

  SinkDatabricks cfg_;
  std::string pipeline_id_;
  net::HttpClient http_;
  Position watermark_;
  std::vector<std::string> ensured_;
};

// ---- the pure parts, exposed so they can be tested without a workspace ------------

// The staged file's path inside the volume. Zero-padded hex so lexical order is position
// order — which matters here because COPY INTO's file-name idempotence means the name is
// load-bearing, not cosmetic.
std::string databricks_stage_path(std::string_view volume_path, std::string_view pipeline_id,
                                  const RelationInfo& rel, std::uint64_t first,
                                  std::uint64_t last, std::uint64_t batch_id);

// `CREATE TABLE IF NOT EXISTS` for the target, from the logical types, and for the all-STRING
// journal staging table.
std::string databricks_target_ddl(std::string_view catalog, std::string_view schema,
                                  const RelationInfo& rel);
std::string databricks_staging_ddl(std::string_view catalog, std::string_view schema,
                                   std::string_view staging_table, const RelationInfo& rel);

// `COPY INTO <staging> FROM '<file>' FILEFORMAT = PARQUET`. Idempotent by file name on
// Delta, which is the first of the two exactly-once mechanisms.
std::string databricks_copy_into(std::string_view catalog, std::string_view schema,
                                 std::string_view staging_table, std::string_view file_path);

// The MERGE, with the same QUALIFY dedup and unchanged-mask resolution as every other
// journal sink — a masked cell means "whatever the destination already holds", and resolving
// it to NULL would overwrite a real value.
std::string databricks_merge_sql(std::string_view catalog, std::string_view schema,
                                 std::string_view staging_table, const RelationInfo& rel);
// Emptied after a successful MERGE, so the next COPY INTO starts from a known state.
std::string databricks_truncate_staging(std::string_view catalog, std::string_view schema,
                                        std::string_view staging_table);

std::string databricks_progress_ddl(std::string_view catalog, std::string_view schema);
std::string databricks_progress_upsert(std::string_view catalog, std::string_view schema,
                                       std::string_view pipeline_id, const Position& pos);
std::string databricks_progress_query(std::string_view catalog, std::string_view schema,
                                      std::string_view pipeline_id);

// The statement-execution request body.
std::string databricks_statement_json(std::string_view warehouse_id, std::string_view catalog,
                                      std::string_view schema, std::string_view sql);

// Terminal states of a statement. `SUCCEEDED` is the only good one; the rest are failures,
// and anything unrecognised is treated as non-terminal so the poller keeps waiting rather
// than reporting success for a state it does not know.
bool databricks_state_is_terminal(std::string_view state);
bool databricks_state_is_success(std::string_view state);

}  // namespace lb::sink
