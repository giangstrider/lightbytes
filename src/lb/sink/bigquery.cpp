// The HTTP half of the BigQuery sink — the part that has never been executed.
//
// Everything in `bigquery_sql.cpp` is a pure function and is unit-tested. Everything here is
// a round trip to a service no one has pointed this at. The banner in `bigquery.hpp` says so;
// this file's job is to make the untested surface as small and as ordinary as possible, so
// that when someone does run it the failures are in one place.

#include <algorithm>
#include <chrono>

#include "lb/format/json.hpp"
#include "lb/sink/bigquery.hpp"
#include "lb/sink/journal.hpp"

namespace lb::sink {
namespace {

constexpr const char* kBigQueryScope = "https://www.googleapis.com/auth/bigquery";
// Wide enough to cover the load job plus the MERGE on a large batch. The HTTP client's
// low-speed abort is what actually catches a stalled connection; this is only a ceiling.
constexpr long kApiTimeoutSeconds = 300;

std::int64_t now_unix() {
  return std::chrono::duration_cast<std::chrono::seconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// A relation's staging table. One per relation rather than one shared: two relations loading
// concurrently into one staging table would interleave, and WRITE_TRUNCATE would then
// discard the other's rows.
std::string staging_table_for(const RelationInfo& rel) {
  std::string out = "_lb_stg_";
  for (const char c : rel.qualified_name()) {
    out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
  }
  return out;
}

}  // namespace

std::expected<std::unique_ptr<BigQuerySink>, Error> BigQuerySink::open(const SinkBigQuery& cfg,
                                                                     std::string pipeline_id) {
  if (cfg.project.empty()) {
    return std::unexpected(Error{ErrorClass::config, "sink.bigquery.project is required"});
  }
  if (cfg.credentials_file.empty()) {
    return std::unexpected(Error{
        ErrorClass::config,
        "sink.bigquery.credentials_file is required (or set GOOGLE_APPLICATION_CREDENTIALS)"});
  }
  if (cfg.staging_bucket.empty()) {
    return std::unexpected(Error{ErrorClass::config,
                                 "sink.bigquery.staging_bucket is required: a load job reads "
                                 "from GCS, so there is nowhere to put the journal without "
                                 "one"});
  }
  auto token = GcpTokenSource::from_key_file(cfg.credentials_file, kBigQueryScope);
  if (!token) return std::unexpected(token.error());

  // GCS through its S3-compatible XML API, so the SigV4 signing and addressing that already
  // have AWS's published vectors behind them are reused verbatim. This is the single largest
  // unverified assumption in the sink and it is named in the header banner.
  std::optional<S3Client> gcs;
  if (!cfg.hmac_access_key.empty() && !cfg.hmac_secret_key.empty()) {
    S3Config s3;
    s3.bucket = cfg.staging_bucket;
    s3.endpoint = "https://storage.googleapis.com";
    s3.region = "auto";
    s3.creds.access_key_id = cfg.hmac_access_key;
    s3.creds.secret_access_key = cfg.hmac_secret_key;
    auto client = S3Client::open(s3);
    if (!client) return std::unexpected(client.error());
    gcs = std::move(*client);
  } else {
    return std::unexpected(Error{
        ErrorClass::config,
        "sink.bigquery needs GCS HMAC keys (hmac_access_key/hmac_secret_key, or "
        "LB_GCS_ACCESS_KEY/LB_GCS_SECRET_KEY). The journal is uploaded through GCS's "
        "S3-compatible XML API, which authenticates with an HMAC key rather than the "
        "service account"});
  }

  return std::unique_ptr<BigQuerySink>(
      new BigQuerySink(cfg, std::move(pipeline_id), std::move(*token), std::move(gcs)));
}

std::expected<std::string, Error> BigQuerySink::bearer() {
  return token_.access_token(http_, now_unix());
}

std::expected<net::HttpResponse, Error> BigQuerySink::api(const std::string& method,
                                                          const std::string& url,
                                                          const std::string& body) {
  auto tok = bearer();
  if (!tok) return std::unexpected(tok.error());
  net::HttpRequest req;
  req.method = method;
  req.url = url;
  req.body = body;
  req.timeout_seconds = kApiTimeoutSeconds;
  req.headers.push_back("Authorization: Bearer " + *tok);
  req.headers.push_back("Content-Type: application/json");
  // `jobs.insert` with an explicit job id is idempotent by construction — a duplicate id is
  // rejected with 409, which this sink treats as "already submitted". `jobs.query` is a
  // MERGE, which is idempotent in the sense that matters: re-running it against the same
  // staging table produces the same target state.
  return net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
}

std::expected<void, Error> BigQuerySink::run_query(const std::string& sql) {
  const auto url = "https://bigquery.googleapis.com/bigquery/v2/projects/" + cfg_.project +
                   "/queries";
  auto res = api("POST", url, bigquery_query_json(sql));
  if (!res) return std::unexpected(res.error());
  if (res->status != 200) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "BigQuery returned HTTP " + std::to_string(res->status) +
                                     " for a statement: " + res->body});
  }
  auto doc = format::parse(res->body);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "BigQuery's response is not valid JSON: " +
                                     doc.error().message});
  }
  // A 200 with an `errors` array is a partial failure, and treating it as success is how a
  // sink comes to report progress for data it did not write.
  if (const auto* errors = doc->find("errors"); errors != nullptr && !errors->is_null()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "BigQuery reported errors for a statement that returned 200: " +
                                     res->body});
  }
  if (const auto* complete = doc->find("jobComplete")) {
    if (const auto b = complete->as_bool(); b && !*b) {
      return std::unexpected(Error{
          ErrorClass::sink_apply,
          "the statement did not complete within the request (jobComplete=false). This sink "
          "requests timeoutMs=0, which asks BigQuery to wait, so this needs the polling path "
          "that is not implemented"});
    }
  }
  return {};
}

std::expected<void, Error> BigQuerySink::ensure_metadata() {
  return run_query(bigquery_progress_ddl(cfg_.project, cfg_.dataset));
}

std::expected<Position, Error> BigQuerySink::read_watermark() {
  const auto url = "https://bigquery.googleapis.com/bigquery/v2/projects/" + cfg_.project +
                   "/queries";
  auto res = api("POST", url,
                 bigquery_query_json(
                     bigquery_progress_query(cfg_.project, cfg_.dataset, pipeline_id_)));
  if (!res) return std::unexpected(res.error());
  if (res->status != 200) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "BigQuery returned HTTP " + std::to_string(res->status) +
                                     " reading the watermark: " + res->body});
  }
  auto doc = format::parse(res->body);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "BigQuery's watermark response is not valid JSON: " +
                                     doc.error().message});
  }
  // No rows means nothing applied. That is different from a row we could not read, which is
  // an error — reading a corrupt progress record as "fresh" would replay all history.
  const auto* rows = doc->at("rows");
  if (rows == nullptr || rows->is_null()) {
    watermark_ = Position();
    return watermark_;
  }
  const auto* kind_v = doc->at("rows.0.f.0.v");
  const auto* text_v = doc->at("rows.0.f.1.v");
  if (kind_v == nullptr || text_v == nullptr) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the watermark row did not have the expected shape: " +
                                     res->body});
  }
  const auto kind_text = kind_v->as_string();
  const auto text = text_v->as_string();
  if (!kind_text || !text) {
    watermark_ = Position();
    return watermark_;
  }
  auto parsed = Position::parse(static_cast<PositionKind>(std::stoi(std::string(*kind_text))),
                                std::string(*text));
  if (!parsed) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the recorded position '" + std::string(*text) +
                                     "' did not parse. Reading it as unset would replay the "
                                     "entire history as duplicates, so it is refused"});
  }
  watermark_ = *parsed;
  return watermark_;
}

std::expected<void, Error> BigQuerySink::ensure_target_table(const RelationInfo& rel) {
  const auto name = rel.qualified_name();
  if (std::find(ensured_.begin(), ensured_.end(), name) != ensured_.end()) return {};
  if (auto r = run_query(bigquery_target_ddl(cfg_.project, cfg_.dataset, rel)); !r) {
    return std::unexpected(r.error());
  }
  if (auto r = run_query(bigquery_staging_ddl(cfg_.project, cfg_.dataset,
                                              staging_table_for(rel), rel));
      !r) {
    return std::unexpected(r.error());
  }
  ensured_.push_back(name);
  return {};
}

std::expected<ApplyStats, Error> BigQuerySink::apply(const std::vector<BatchPtr>& batches) {
  ApplyStats stats;
  stats.watermark = watermark_;
  if (batches.empty()) return stats;

  // Grouped per relation, because a load job targets one table and a MERGE names one
  // relation's key columns.
  std::vector<const RelationInfo*> relations;
  std::vector<std::vector<const ColumnBatch*>> groups;
  Position furthest = watermark_;
  for (const auto& b : batches) {
    if (b->empty()) continue;
    // The replay guard, same as every other sink: at or below the watermark is already
    // durable. Compared on the ordinal, never on text.
    if (!watermark_.unset() && b->last_lsn().value <= watermark_.ordinal()) continue;
    const auto* rel = &b->relation();
    auto it = std::find(relations.begin(), relations.end(), rel);
    if (it == relations.end()) {
      relations.push_back(rel);
      groups.emplace_back();
      it = relations.end() - 1;
    }
    groups[static_cast<std::size_t>(it - relations.begin())].push_back(b.get());
    stats.rows_in += b->rows();
    const auto pos = b->commit_position().unset() ? Position::pg(b->last_lsn())
                                                  : b->commit_position();
    if (furthest.unset() || pos.ordinal() > furthest.ordinal()) furthest = pos;
  }
  if (relations.empty()) return stats;

  for (std::size_t g = 0; g < relations.size(); ++g) {
    const auto& rel = *relations[g];
    const auto& group = groups[g];
    if (auto r = ensure_target_table(rel); !r) return std::unexpected(r.error());

    std::uint64_t first = UINT64_MAX;
    std::uint64_t last = 0;
    std::uint64_t rows = 0;
    for (const auto* b : group) {
      first = std::min(first, b->first_lsn().value);
      last = std::max(last, b->last_lsn().value);
      rows += b->rows();
    }

    // 1. stage the journal. Data first, progress last — the same substitute for atomicity
    //    the object-store sink makes, and safe for the same reason: a staged file above the
    //    watermark is "possibly duplicated, possibly incomplete" until progress moves.
    const auto object = bigquery_stage_object(cfg_.staging_prefix, rel, first, last,
                                              group.front()->batch_id());
    const auto body = journal_parquet(rel, group, NameCase::as_is);
    if (auto r = gcs_->put_object(object, body); !r) return std::unexpected(r.error());

    // 2. load it into the relation's staging table under a deterministic job id. A 409 means
    //    a previous run already submitted this exact range — which is the exactly-once
    //    guard, and is why it is not an error.
    const auto job_id = bigquery_load_job_id(pipeline_id_, rel, first, last);
    const auto uri = "gs://" + cfg_.staging_bucket + "/" + object;
    const auto insert_url = "https://bigquery.googleapis.com/bigquery/v2/projects/" +
                            cfg_.project + "/jobs";
    auto load = api("POST", insert_url,
                    bigquery_load_job_json(cfg_.project, cfg_.dataset,
                                           staging_table_for(rel), job_id, {uri}));
    if (!load) return std::unexpected(load.error());
    if (load->status == 409) {
      // Already submitted. The MERGE below is still run: it is idempotent against the same
      // staging contents, so re-running it cannot double-apply.
    } else if (load->status != 200) {
      return std::unexpected(Error{ErrorClass::sink_apply,
                                   "the load job returned HTTP " +
                                       std::to_string(load->status) + ": " + load->body});
    }

    // 3. MERGE into the target.
    if (auto r = run_query(bigquery_merge_sql(cfg_.project, cfg_.dataset,
                                              staging_table_for(rel), rel));
        !r) {
      return std::unexpected(r.error());
    }
    stats.rows_applied += rows;
    ++stats.batches;
  }

  // 4. progress last.
  if (auto r = run_query(
          bigquery_progress_upsert(cfg_.project, cfg_.dataset, pipeline_id_, furthest));
      !r) {
    return std::unexpected(r.error());
  }
  watermark_ = furthest;
  stats.watermark = watermark_;
  return stats;
}

std::expected<void, Error> BigQuerySink::advance_watermark(const Position& pos) {
  if (pos.unset()) return {};
  if (!watermark_.unset() && pos.ordinal() <= watermark_.ordinal()) return {};
  if (auto r =
          run_query(bigquery_progress_upsert(cfg_.project, cfg_.dataset, pipeline_id_, pos));
      !r) {
    return std::unexpected(r.error());
  }
  watermark_ = pos;
  return {};
}

std::string BigQuerySink::describe() const {
  return "BigQuery " + cfg_.project + "." + cfg_.dataset + " staging gs://" +
         cfg_.staging_bucket + "/" + cfg_.staging_prefix + " (EXPERIMENTAL: never run "
         "against a live project)";
}

}  // namespace lb::sink
