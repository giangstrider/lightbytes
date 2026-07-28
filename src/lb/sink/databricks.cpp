// The HTTP half of the Databricks sink — the part that has never been executed.

#include <algorithm>
#include <chrono>
#include <thread>

#include "lb/sink/databricks.hpp"
#include "lb/sink/journal.hpp"

namespace lb::sink {
namespace {

constexpr long kApiTimeoutSeconds = 120;
// The statement API holds a request open for at most ~50s, then answers with a statement id
// and PENDING. These bound the polling that follows.
constexpr int kMaxPolls = 240;
constexpr auto kPollInterval = std::chrono::milliseconds(500);

std::string staging_table_for(const RelationInfo& rel) {
  std::string out = "_lb_stg_";
  for (const char c : rel.qualified_name()) {
    out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
  }
  return out;
}

// Pulls the human-readable message out of a failed statement's response. Databricks nests it
// under `status.error.message`; falling back to the whole body is deliberate, because an
// error we cannot parse must still be reported in full rather than summarised away.
std::string error_message(const format::Value& doc, const std::string& body) {
  if (const auto* m = doc.at("status.error.message")) {
    if (const auto s = m->as_string()) return std::string(*s);
  }
  return body;
}

}  // namespace

std::expected<std::unique_ptr<DatabricksSink>, Error> DatabricksSink::open(
    const SinkDatabricks& cfg, std::string pipeline_id) {
  if (cfg.workspace_url.empty()) {
    return std::unexpected(
        Error{ErrorClass::config, "sink.databricks.workspace_url is required"});
  }
  if (cfg.warehouse_id.empty()) {
    return std::unexpected(Error{
        ErrorClass::config,
        "sink.databricks.warehouse_id is required: the SQL Statement Execution API runs "
        "statements on a named warehouse and has no default"});
  }
  if (cfg.token.empty()) {
    return std::unexpected(Error{ErrorClass::config,
                                 "sink.databricks.token is required (or set "
                                 "LB_DATABRICKS_TOKEN)"});
  }
  if (cfg.volume_path.empty()) {
    return std::unexpected(Error{
        ErrorClass::config,
        "sink.databricks.volume_path is required: COPY INTO reads a staged file, so there "
        "is nowhere to put the journal without a Unity Catalog volume"});
  }
  return std::unique_ptr<DatabricksSink>(
      new DatabricksSink(cfg, std::move(pipeline_id)));
}

std::expected<void, Error> DatabricksSink::put_file(const std::string& path,
                                                    const std::string& body) {
  net::HttpRequest req;
  req.method = "PUT";
  // The Files API takes the volume path in the URL. `overwrite=true` is what makes a retried
  // upload safe: without it a retry after a partial failure would 409 and the batch could
  // never make progress.
  req.url = cfg_.workspace_url + "/api/2.0/fs/files" + path + "?overwrite=true";
  req.body = body;
  // A big journal needs a deadline that scales with it, rather than being killed for being
  // big — the same reason the S3 uploader does this.
  req.timeout_seconds = net::upload_timeout_seconds(body.size());
  req.headers.push_back("Authorization: Bearer " + cfg_.token);
  req.headers.push_back("Content-Type: application/octet-stream");
  // Idempotent by construction: the same path with overwrite=true always ends in the same
  // state, so a blind retry cannot double-apply.
  auto res = net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
  if (!res) return std::unexpected(res.error());
  if (res->status != 200 && res->status != 204) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "staging the journal to " + path + " returned HTTP " +
                                     std::to_string(res->status) + ": " + res->body});
  }
  return {};
}

std::expected<format::Value, Error> DatabricksSink::statement(const std::string& sql) {
  net::HttpRequest req;
  req.method = "POST";
  req.url = cfg_.workspace_url + "/api/2.0/sql/statements";
  req.body = databricks_statement_json(cfg_.warehouse_id, cfg_.catalog, cfg_.schema_name, sql);
  req.timeout_seconds = kApiTimeoutSeconds;
  req.headers.push_back("Authorization: Bearer " + cfg_.token);
  req.headers.push_back("Content-Type: application/json");
  // NOT retried blindly. Submitting a statement is not idempotent — a retry after a response
  // was lost would run the MERGE twice. The MERGE happens to be idempotent against unchanged
  // staging contents, but `COPY INTO` relies on file-name dedup and TRUNCATE certainly is
  // not, so the policy here is one attempt and a clear error.
  auto res = http_.send(req);
  if (!res) return std::unexpected(res.error());
  if (res->status != 200) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the statement API returned HTTP " +
                                     std::to_string(res->status) + ": " + res->body});
  }
  auto doc = format::parse(res->body);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the statement response is not valid JSON: " +
                                     doc.error().message});
  }

  const auto state_of = [](const format::Value& d) -> std::string {
    if (const auto* s = d.at("status.state")) {
      if (const auto t = s->as_string()) return std::string(*t);
    }
    return "";
  };
  std::string state = state_of(*doc);
  if (state.empty()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the statement response carried no status.state, so whether "
                                 "it ran cannot be determined: " + res->body});
  }

  // Poll to a terminal state. Returning here on PENDING would report progress for a statement
  // that had not run, which is the one thing a sink must never do.
  std::string statement_id;
  if (const auto* id = doc->find("statement_id")) {
    if (const auto s = id->as_string()) statement_id = std::string(*s);
  }
  int polls = 0;
  format::Value latest = *doc;
  std::string latest_body = res->body;
  while (!databricks_state_is_terminal(state)) {
    if (statement_id.empty()) {
      return std::unexpected(Error{
          ErrorClass::sink_apply,
          "the statement is in state " + state +
              " but the response carried no statement_id, so it cannot be polled"});
    }
    if (++polls > kMaxPolls) {
      return std::unexpected(Error{ErrorClass::sink_apply,
                                   "the statement was still in state " + state + " after " +
                                       std::to_string(kMaxPolls) +
                                       " polls; refusing to assume it succeeded"});
    }
    std::this_thread::sleep_for(kPollInterval);
    net::HttpRequest poll;
    poll.method = "GET";
    poll.url = cfg_.workspace_url + "/api/2.0/sql/statements/" + statement_id;
    poll.timeout_seconds = kApiTimeoutSeconds;
    poll.headers.push_back("Authorization: Bearer " + cfg_.token);
    // A GET is idempotent, so this one may be retried.
    auto p = net::send_with_retry(http_, poll, {}, ErrorClass::sink_connectivity);
    if (!p) return std::unexpected(p.error());
    if (p->status != 200) {
      return std::unexpected(Error{ErrorClass::sink_apply,
                                   "polling the statement returned HTTP " +
                                       std::to_string(p->status) + ": " + p->body});
    }
    auto pd = format::parse(p->body);
    if (!pd) {
      return std::unexpected(Error{ErrorClass::sink_apply,
                                   "a statement poll returned invalid JSON: " +
                                       pd.error().message});
    }
    latest = *pd;
    latest_body = p->body;
    state = state_of(latest);
    if (state.empty()) {
      return std::unexpected(
          Error{ErrorClass::sink_apply, "a statement poll carried no status.state: " + p->body});
    }
  }
  if (!databricks_state_is_success(state)) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the statement ended in state " + state + ": " +
                                     error_message(latest, latest_body)});
  }
  return latest;
}

std::expected<void, Error> DatabricksSink::ensure_metadata() {
  auto r = statement(databricks_progress_ddl(cfg_.catalog, cfg_.schema_name));
  if (!r) return std::unexpected(r.error());
  return {};
}

std::expected<Position, Error> DatabricksSink::read_watermark() {
  auto doc = statement(databricks_progress_query(cfg_.catalog, cfg_.schema_name, pipeline_id_));
  if (!doc) return std::unexpected(doc.error());
  // JSON_ARRAY + INLINE puts the rows at result.data_array as arrays of strings.
  const auto* first = doc->at("result.data_array.0.0");
  const auto* second = doc->at("result.data_array.0.1");
  if (first == nullptr || second == nullptr) {
    // No row: nothing applied yet. Distinct from a row we could not read, which is an error —
    // reading a corrupt progress record as "fresh" would replay all history as duplicates.
    watermark_ = Position();
    return watermark_;
  }
  const auto kind_text = first->as_string();
  const auto text = second->as_string();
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

std::expected<void, Error> DatabricksSink::ensure_target_table(const RelationInfo& rel) {
  const auto name = rel.qualified_name();
  if (std::find(ensured_.begin(), ensured_.end(), name) != ensured_.end()) return {};
  if (auto r = statement(databricks_target_ddl(cfg_.catalog, cfg_.schema_name, rel)); !r) {
    return std::unexpected(r.error());
  }
  if (auto r = statement(databricks_staging_ddl(cfg_.catalog, cfg_.schema_name,
                                                staging_table_for(rel), rel));
      !r) {
    return std::unexpected(r.error());
  }
  ensured_.push_back(name);
  return {};
}

std::expected<ApplyStats, Error> DatabricksSink::apply(const std::vector<BatchPtr>& batches) {
  ApplyStats stats;
  stats.watermark = watermark_;
  if (batches.empty()) return stats;

  std::vector<const RelationInfo*> relations;
  std::vector<std::vector<const ColumnBatch*>> groups;
  Position furthest = watermark_;
  for (const auto& b : batches) {
    if (b->empty()) continue;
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
    const auto pos =
        b->commit_position().unset() ? Position::pg(b->last_lsn()) : b->commit_position();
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
    const auto staging = staging_table_for(rel);
    const auto path = databricks_stage_path(cfg_.volume_path, pipeline_id_, rel, first, last,
                                            group.front()->batch_id());

    // Data first, progress last — the same substitute for atomicity every journal sink makes.
    if (auto r = put_file(path, journal_parquet(rel, group, NameCase::as_is)); !r) {
      return std::unexpected(r.error());
    }
    // COPY INTO is idempotent by file name on Delta: a file already ingested is skipped. That
    // is the first exactly-once mechanism; the MERGE's QUALIFY dedup is the second, and it is
    // the one that still holds when a replay produces differently-named files.
    if (auto r = statement(databricks_copy_into(cfg_.catalog, cfg_.schema_name, staging, path));
        !r) {
      return std::unexpected(r.error());
    }
    if (auto r = statement(databricks_merge_sql(cfg_.catalog, cfg_.schema_name, staging, rel));
        !r) {
      return std::unexpected(r.error());
    }
    // Emptied only after the MERGE succeeded, so a failure leaves the staged rows in place to
    // be merged again rather than silently dropped.
    if (auto r =
            statement(databricks_truncate_staging(cfg_.catalog, cfg_.schema_name, staging));
        !r) {
      return std::unexpected(r.error());
    }
    stats.rows_applied += rows;
    ++stats.batches;
  }

  if (auto r = statement(databricks_progress_upsert(cfg_.catalog, cfg_.schema_name,
                                                    pipeline_id_, furthest));
      !r) {
    return std::unexpected(r.error());
  }
  watermark_ = furthest;
  stats.watermark = watermark_;
  return stats;
}

std::expected<void, Error> DatabricksSink::advance_watermark(const Position& pos) {
  if (pos.unset()) return {};
  if (!watermark_.unset() && pos.ordinal() <= watermark_.ordinal()) return {};
  if (auto r = statement(
          databricks_progress_upsert(cfg_.catalog, cfg_.schema_name, pipeline_id_, pos));
      !r) {
    return std::unexpected(r.error());
  }
  watermark_ = pos;
  return {};
}

std::string DatabricksSink::describe() const {
  return "Databricks " + cfg_.catalog + "." + cfg_.schema_name + " warehouse " +
         cfg_.warehouse_id + " staging " + cfg_.volume_path +
         " (EXPERIMENTAL: never run against a live workspace)";
}

}  // namespace lb::sink
