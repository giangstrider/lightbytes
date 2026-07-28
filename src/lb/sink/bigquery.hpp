#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/net/http.hpp"
#include "lb/sink/gcp_auth.hpp"
#include "lb/sink/s3_client.hpp"
#include "lb/sink/sink.hpp"

namespace lb::sink {

// ============================================================================
//  EXPERIMENTAL — this sink has never run against a live BigQuery project.
//
//  Tested, and by something independent:
//    * every SQL statement it generates (MERGE, DDL, the progress upsert) — unit tests
//    * the service-account JWT — pyjwt validates the signature and the claims
//    * the Parquet journal it stages — pyarrow reads it back
//    * every request payload — parsed back by our own JSON parser AND cross-checked
//      against Python's `json`
//    * the deterministic load-job id and staged object names — unit tests
//
//  NOT tested, because there is no account to test against:
//    * whether BigQuery accepts these requests at all — endpoint shapes, required
//      fields, response shapes, error bodies
//    * whether the GCS XML interoperability API accepts SigV4-signed uploads with an
//      HMAC key, which is the single largest unverified assumption here (see below)
//    * every HTTP status path, including the 409 the exactly-once guard depends on
//
//  Do not read the presence of this file as a claim that Postgres → BigQuery works.
// ============================================================================
//
// Shape: stage a Parquet change journal in GCS, load it into a staging table with a load
// job, MERGE into the target, record progress. The same shape as the Snowflake sink, for
// the same reason — it is the only one that does not need a row-at-a-time API.
//
// **Why not the Storage Write API.** It is gRPC plus protobuf, which are exactly the heavy
// static-musl dependencies this project refuses; `insertAll` has the wrong semantics (no
// transactional grouping, and quota per row). A load job is a single request that either
// happened or did not.
//
// **GCS uploads reuse `S3Client`.** GCS has an XML API that is deliberately
// S3-compatible, including SigV4 with an HMAC key, so the signing, addressing and error
// handling already written and vector-tested can be used verbatim. That is the biggest
// reuse win here and simultaneously the biggest unverified assumption, which is why it is
// named in the banner rather than buried. The JSON-API upload is the documented fallback if
// it turns out not to hold.
//
// **Exactly-once is a deterministic load-job id.** BigQuery rejects a duplicate job id with
// 409, and this sink treats that as "already submitted, poll it" rather than an error. That
// is stronger than deterministic file names: it holds even when a replayed run produces
// different batch boundaries, because the id is derived from the position range and the
// relation, not from the file.
//
// **Cost trap, handled.** On-demand BigQuery bills a ~10 MB minimum per query. The
// pipeline's idle watermark fires every ~10s, which would be ~86k jobs a day for a pipeline
// with nothing to do. `idle_watermark_interval` therefore defaults to five minutes for this
// sink, and the pipeline honours it. The sink still never reports success without
// persisting: a slower watermark is a cost decision, not a correctness one.

struct BigQueryTables {
  std::string dataset;
  std::string target_prefix;  // "" means the target table is named after the relation
};

class BigQuerySink final : public ISink {
 public:
  static std::expected<std::unique_ptr<BigQuerySink>, Error> open(const SinkBigQuery& cfg,
                                                                  std::string pipeline_id);

  std::expected<void, Error> ensure_metadata() override;
  std::expected<Position, Error> read_watermark() override;
  std::expected<ApplyStats, Error> apply(const std::vector<BatchPtr>& batches) override;
  std::expected<void, Error> advance_watermark(const Position& pos) override;
  std::expected<void, Error> ensure_target_table(const RelationInfo& rel) override;
  bool set_redirect(RelationRedirect) override { return false; }
  std::string describe() const override;
  // Five minutes rather than ten seconds, for the billing reason above.
  std::chrono::seconds idle_watermark_interval() const override {
    return std::chrono::seconds(300);
  }

 private:
  BigQuerySink(SinkBigQuery cfg, std::string pipeline_id, GcpTokenSource token,
               std::optional<S3Client> gcs)
      : cfg_(std::move(cfg)),
        pipeline_id_(std::move(pipeline_id)),
        token_(std::move(token)),
        gcs_(std::move(gcs)) {}

  std::expected<std::string, Error> bearer();
  // POST to a BigQuery REST endpoint with the bearer token attached.
  std::expected<net::HttpResponse, Error> api(const std::string& method,
                                              const std::string& url, const std::string& body);
  std::expected<void, Error> run_query(const std::string& sql);

  SinkBigQuery cfg_;
  std::string pipeline_id_;
  GcpTokenSource token_;
  std::optional<S3Client> gcs_;
  net::HttpClient http_;
  Position watermark_;
  std::vector<std::string> ensured_;
};

// ---- the pure parts, exposed so they can be tested without an account ------------
//
// Everything below is a pure function of its arguments. That is the whole reason this sink
// is testable at all, and the line between what is verified and what is not runs exactly
// here.

// The staged object's name. Zero-padded hex so lexical order is position order, and a
// schema fingerprint directory so a dataset reader never sees two shapes in one prefix.
std::string bigquery_stage_object(std::string_view prefix, const RelationInfo& rel,
                                  std::uint64_t first, std::uint64_t last,
                                  std::uint64_t batch_id);

// The load job's id. Deterministic in (pipeline, relation, position range) so a replay
// submits the same id and BigQuery answers 409 — which is the exactly-once guard. It must
// NOT include the batch id or the file name: those change when batch boundaries shift, and
// then a replay would submit a new job for data already loaded.
std::string bigquery_load_job_id(std::string_view pipeline_id, const RelationInfo& rel,
                                 std::uint64_t first, std::uint64_t last);

// The load-job request body.
std::string bigquery_load_job_json(std::string_view project, std::string_view dataset,
                                   std::string_view staging_table, std::string_view job_id,
                                   const std::vector<std::string>& source_uris);

// `CREATE TABLE IF NOT EXISTS` for the target, from the logical types.
std::string bigquery_target_ddl(std::string_view project, std::string_view dataset,
                                const RelationInfo& rel);
// ...and for the journal staging table, which is all STRING plus the CDC metadata columns.
std::string bigquery_staging_ddl(std::string_view project, std::string_view dataset,
                                 std::string_view staging_table, const RelationInfo& rel);

// The MERGE that applies one staged journal into the target. Deduplicates with QUALIFY so a
// staged file containing several versions of one key collapses to the last, and resolves the
// unchanged-TOAST mask against the target's current value — which is what keeps invariant 3
// from being violated by a whole-row upsert.
std::string bigquery_merge_sql(std::string_view project, std::string_view dataset,
                               std::string_view staging_table, const RelationInfo& rel);

// The progress upsert and its read. A one-row table per pipeline, so the watermark is a
// point lookup rather than a scan.
std::string bigquery_progress_ddl(std::string_view project, std::string_view dataset);
std::string bigquery_progress_upsert(std::string_view project, std::string_view dataset,
                                     std::string_view pipeline_id, const Position& pos);
std::string bigquery_progress_query(std::string_view project, std::string_view dataset,
                                    std::string_view pipeline_id);

// A `jobs.query` request body. `use_legacy_sql` false is not optional: legacy SQL has no
// MERGE and the failure is a parse error deep in the statement.
std::string bigquery_query_json(std::string_view sql);

}  // namespace lb::sink
