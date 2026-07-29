#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <string>
#include <vector>

#include "lb/batch.hpp"
#include "lb/error.hpp"
#include "lb/lsn.hpp"
#include "lb/net/http.hpp"
#include "lb/sink/sigv4.hpp"
#include "lb/sink/sink.hpp"
#include "lb/sink/snowflake_auth.hpp"

namespace lb::sink {

// ============================================================================
// EXPERIMENTAL — the HTTP paths in this file have never been run against a
// real Snowflake account.
//
// Everything that can be checked without one is: the Parquet bytes are read
// back by pyarrow, the JWT is verified by pyjwt, SigV4 matches AWS's published
// vectors, and every SQL statement and file name below is asserted by unit
// test. What remains unverified is whether Snowflake and S3 accept these
// requests — endpoint shapes, response parsing, and error handling. Treat this
// as a well-formed first draft, not a working sink, until a live rig exists.
// ============================================================================

struct SnowflakeConfig {
  std::string account;
  std::string user;
  std::string private_key_path;
  std::string private_key_passphrase;
  std::string database;
  std::string schema;
  std::string warehouse;   // used only for the snapshot COPY path
  std::string stage_url;   // s3://bucket/prefix/
  std::string region = "us-east-1";
  SigV4Credentials aws;    // credentials for the external stage bucket
  std::string merge_interval = "5m";
};

// --- pure helpers, unit-tested ---------------------------------------------

// Append-only landing table for a source relation.
std::string journal_table_name(const RelationInfo& rel);

// Deterministic stage file name. Replaying a batch after a crash regenerates
// byte-identical names, and Snowflake refuses to load a name it has already
// loaded — the first of the two guards behind exactly-once on this path.
std::string stage_file_name(const RelationInfo& rel, Lsn first_lsn, Lsn last_lsn,
                            std::uint64_t batch_id);

// DDL for the journal: source columns as text plus LightBytes metadata.
std::string journal_ddl(const RelationInfo& rel, const SnowflakeConfig& cfg);

// COPY INTO for one staged file.
std::string copy_into_sql(const RelationInfo& rel, const SnowflakeConfig& cfg,
                          const std::string& file_name);

// Normalize: collapse the journal into the final table. QUALIFY ROW_NUMBER
// ordered by (_lb_lsn, _lb_txn_seq) makes the dedupe order-insensitive, so
// out-of-order or replayed files converge to the same result; the
// unchanged-TOAST mask keeps large untouched values intact.
std::string merge_sql(const RelationInfo& rel, const SnowflakeConfig& cfg);

// Rows are encoded as Parquet by the shared journal encoder (sink/journal.hpp):
// Snowflake bills serverless ingest on UNCOMPRESSED bytes for text formats but on
// observed size for binary ones, and CSV inflates values ~1.5-2x on the way in.
// Snowflake asks for upper-cased column names; the file is otherwise identical to
// the one every other file-staged sink writes.

// --- the sink itself --------------------------------------------------------

class SnowflakeSink final : public ISink {
 public:
  static std::expected<SnowflakeSink, Error> open(SnowflakeConfig cfg, std::string pipeline_id);

  SnowflakeSink(SnowflakeSink&&) noexcept = default;
  SnowflakeSink& operator=(SnowflakeSink&&) noexcept = default;

  std::expected<void, Error> ensure_metadata() override;
  std::expected<Position, Error> read_watermark() override;

  // Encodes, uploads, and loads each relation's batches, then advances the
  // watermark. UNVERIFIED against a live account.
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;
  std::expected<void, Error> advance_watermark(const Position& pos) override;
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;
  bool set_redirect(RelationRedirect) override { return false; }
  std::string describe() const override;

  // Runs the journal -> final table MERGE for every touched relation.
  std::expected<void, Error> normalize();

  // Executes one statement through the SQL API v2.
  std::expected<std::string, Error> execute_sql(const std::string& statement);

 private:
  SnowflakeSink(SnowflakeConfig cfg, std::string pipeline_id, SnowflakeJwt jwt)
      : cfg_(std::move(cfg)), pipeline_id_(std::move(pipeline_id)), jwt_(std::move(jwt)) {}

  std::expected<std::string, Error> bearer_token();
  std::expected<void, Error> upload_to_stage(const std::string& file_name,
                                             const std::string& body);

  SnowflakeConfig cfg_;
  std::string pipeline_id_;
  SnowflakeJwt jwt_;
  net::HttpClient http_;
  // A Position, not an Lsn: the boundary type carries its kind, so a foreign ordinal cannot
  // read back as a WAL position.
  Position watermark_;
  std::vector<std::uint32_t> touched_relations_;
};

}  // namespace lb::sink
