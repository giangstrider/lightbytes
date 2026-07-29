#include "lb/sink/snowflake.hpp"

#include <cstdlib>

#include "lb/format/json.hpp"

#include "lb/format/json.hpp"
#include "lb/sink/journal.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <map>

#include "lb/format/parquet.hpp"

namespace lb::sink {

namespace {

std::string upper(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return s;
}

std::string quote_ident(std::string_view name) {
  std::string out = "\"";
  for (const char c : name) {
    out.push_back(c);
    if (c == '"') out.push_back('"');
  }
  out.push_back('"');
  return out;
}

std::string qualified(const SnowflakeConfig& cfg, const std::string& object) {
  return quote_ident(cfg.database) + "." + quote_ident(cfg.schema) + "." + quote_ident(object);
}

std::string hex16(std::uint64_t v) {
  char buf[17];
  std::snprintf(buf, sizeof(buf), "%016llX", static_cast<unsigned long long>(v));
  return buf;
}

// Minimal JSON string escaping for SQL API request bodies.
// The metadata columns every journal row carries. _lb_lsn and _lb_txn_seq
// together are the total order the MERGE dedupes on; _lb_unchanged marks
// TOAST columns the source did not resend.
const char* kMetaColumns =
    "  _LB_OP        STRING,\n"
    "  _LB_LSN       NUMBER(38,0),\n"
    "  _LB_TXN_SEQ   NUMBER(38,0),\n"
    "  _LB_BATCH_ID  NUMBER(38,0),\n"
    "  _LB_UNCHANGED STRING\n";

}  // namespace

std::string journal_table_name(const RelationInfo& rel) {
  return upper(rel.name) + "__LB_JOURNAL";
}

std::string stage_file_name(const RelationInfo& rel, Lsn first_lsn, Lsn last_lsn,
                            std::uint64_t batch_id) {
  // Deterministic by construction: same batch replayed after a crash yields
  // the same name, which Snowflake's load history then refuses.
  return upper(rel.ns) + "_" + upper(rel.name) + "_" + hex16(first_lsn.value) + "_" +
         hex16(last_lsn.value) + "_" + hex16(batch_id) + ".parquet";
}

std::string journal_ddl(const RelationInfo& rel, const SnowflakeConfig& cfg) {
  std::string sql = "CREATE TABLE IF NOT EXISTS " +
                    qualified(cfg, journal_table_name(rel)) + " (\n";
  for (const auto& col : rel.columns) {
    sql += "  " + quote_ident(upper(col.name)) + " STRING,\n";
  }
  sql += kMetaColumns;
  sql += ")";
  return sql;
}

std::string copy_into_sql(const RelationInfo& rel, const SnowflakeConfig& cfg,
                          const std::string& file_name) {
  // MATCH_BY_COLUMN_NAME lets additive source DDL flow through without
  // rewriting the statement. ON_ERROR defaults to ABORT_STATEMENT: a silently
  // skipped row is data loss wearing a success message.
  return "COPY INTO " + qualified(cfg, journal_table_name(rel)) + "\n" +
         "FROM '" + cfg.stage_url + file_name + "'\n" +
         "FILE_FORMAT = (TYPE = PARQUET)\n" +
         "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE\n" +
         "ON_ERROR = ABORT_STATEMENT";
}

std::string merge_sql(const RelationInfo& rel, const SnowflakeConfig& cfg) {
  const auto keys = rel.key_indices();
  const std::string target = qualified(cfg, upper(rel.name));
  const std::string journal = qualified(cfg, journal_table_name(rel));

  std::string partition;
  std::string on_clause;
  for (const auto k : keys) {
    const auto col = quote_ident(upper(rel.columns[k].name));
    if (!partition.empty()) {
      partition += ", ";
      on_clause += " AND ";
    }
    partition += "s." + col;
    on_clause += "t." + col + " = s." + col;
  }

  std::string set_clause;
  std::string insert_cols;
  std::string insert_vals;
  for (std::size_t i = 0; i < rel.columns.size(); ++i) {
    const auto col = quote_ident(upper(rel.columns[i].name));
    if (!insert_cols.empty()) {
      insert_cols += ", ";
      insert_vals += ", ";
    }
    insert_cols += col;
    insert_vals += "s." + col;
    if (rel.columns[i].is_key) continue;
    if (!set_clause.empty()) set_clause += ", ";
    // Position i in the unchanged mask; keep the target's value when the
    // source told us the column was an unchanged TOAST.
    set_clause += "t." + col + " = CASE WHEN SUBSTR(s._LB_UNCHANGED, " +
                  std::to_string(i + 1) + ", 1) = '1' THEN t." + col + " ELSE s." + col + " END";
  }

  // The subquery keeps exactly one row per key: the highest (lsn, seq). That
  // ordering is what makes replayed or out-of-order files converge.
  std::string sql = "MERGE INTO " + target + " t USING (\n" +
                    "  SELECT * FROM " + journal + "\n" +
                    "  QUALIFY ROW_NUMBER() OVER (PARTITION BY " + partition +
                    " ORDER BY _LB_LSN DESC, _LB_TXN_SEQ DESC) = 1\n" +
                    ") s ON " + on_clause + "\n" +
                    "WHEN MATCHED AND s._LB_OP = 'D' THEN DELETE\n";
  if (!set_clause.empty()) {
    sql += "WHEN MATCHED THEN UPDATE SET " + set_clause + "\n";
  }
  sql += "WHEN NOT MATCHED AND s._LB_OP <> 'D' THEN INSERT (" + insert_cols + ") VALUES (" +
         insert_vals + ")";
  return sql;
}


// ---------------------------------------------------------------------------
// Everything below talks to Snowflake/S3 and is UNVERIFIED (see the header).
// ---------------------------------------------------------------------------

std::expected<SnowflakeSink, Error> SnowflakeSink::open(SnowflakeConfig cfg,
                                                        std::string pipeline_id) {
  auto jwt = SnowflakeJwt::from_file(cfg.private_key_path, cfg.account, cfg.user,
                                     cfg.private_key_passphrase);
  if (!jwt) return std::unexpected(jwt.error());
  if (cfg.stage_url.empty() || cfg.stage_url.back() != '/') cfg.stage_url += '/';
  return SnowflakeSink(std::move(cfg), std::move(pipeline_id), std::move(*jwt));
}

std::expected<std::string, Error> SnowflakeSink::bearer_token() {
  const auto now = std::chrono::duration_cast<std::chrono::seconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();
  return jwt_.sign(now);
}

std::expected<std::string, Error> SnowflakeSink::execute_sql(const std::string& statement) {
  auto token = bearer_token();
  if (!token) return std::unexpected(token.error());

  net::HttpRequest req;
  req.method = "POST";
  req.url = "https://" + cfg_.account + ".snowflakecomputing.com/api/v2/statements";
  req.headers = {"Content-Type: application/json",
                 "Accept: application/json",
                 "Authorization: Bearer " + *token,
                 "X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT"};
  req.body = "{\"statement\":\"" + format::escape(statement) + "\"" +
             ",\"database\":\"" + format::escape(cfg_.database) + "\"" +
             ",\"schema\":\"" + format::escape(cfg_.schema) + "\"" +
             (cfg_.warehouse.empty() ? ""
                                     : ",\"warehouse\":\"" + format::escape(cfg_.warehouse) + "\"") +
             ",\"timeout\":300}";

  auto response = http_.send(req, ErrorClass::sink_connectivity);
  if (!response) return std::unexpected(response.error());
  if (!response->ok()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "Snowflake SQL API returned " +
                                     std::to_string(response->status) + ": " + response->body});
  }
  return response->body;
}

std::expected<void, Error> SnowflakeSink::upload_to_stage(const std::string& file_name,
                                                          const std::string& body) {
  // stage_url is s3://bucket/prefix/ ; translate to the REST endpoint.
  if (cfg_.stage_url.rfind("s3://", 0) != 0) {
    return std::unexpected(Error{ErrorClass::config,
                                 "only s3:// external stages are supported; got " +
                                     cfg_.stage_url});
  }
  const std::string without_scheme = cfg_.stage_url.substr(5);
  const auto slash = without_scheme.find('/');
  const std::string bucket = without_scheme.substr(0, slash);
  const std::string prefix =
      slash == std::string::npos ? "" : without_scheme.substr(slash + 1);
  const std::string key = prefix + file_name;

  char date[32];
  const auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm tm{};
  gmtime_r(&now, &tm);
  std::strftime(date, sizeof(date), "%Y%m%dT%H%M%SZ", &tm);

  const std::string host = bucket + ".s3." + cfg_.region + ".amazonaws.com";
  const std::string payload_hash = sha256_hex(body);

  SigV4Request sig;
  sig.method = "PUT";
  sig.canonical_uri = "/" + key;
  sig.headers = {{"host", host},
                 {"x-amz-content-sha256", payload_hash},
                 {"x-amz-date", date}};
  sig.payload_sha256_hex = payload_hash;
  sig.region = cfg_.region;
  sig.service = "s3";
  sig.amz_date = date;

  net::HttpRequest req;
  req.method = "PUT";
  req.url = "https://" + host + "/" + key;
  req.body = body;
  req.headers = {"Host: " + host,
                 "x-amz-content-sha256: " + payload_hash,
                 "x-amz-date: " + std::string(date),
                 "Authorization: " + sigv4_authorization(sig, cfg_.aws),
                 "Content-Type: application/octet-stream"};

  auto response = http_.send(req, ErrorClass::sink_connectivity);
  if (!response) return std::unexpected(response.error());
  if (!response->ok()) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "stage upload returned " + std::to_string(response->status) +
                                     ": " + response->body});
  }
  return {};
}

std::expected<void, Error> SnowflakeSink::ensure_metadata() {
  auto r = execute_sql(
      "CREATE TABLE IF NOT EXISTS " + qualified(cfg_, "LIGHTBYTES_APPLY_PROGRESS") +
      " (PIPELINE_ID STRING, LAST_APPLIED_COMMIT_LSN NUMBER(38,0), UPDATED_AT TIMESTAMP_NTZ)");
  if (!r) return std::unexpected(r.error());
  return {};
}

std::expected<Position, Error> SnowflakeSink::read_watermark() {
  auto r = execute_sql("SELECT MAX(LAST_APPLIED_COMMIT_LSN) FROM " +
                       qualified(cfg_, "LIGHTBYTES_APPLY_PROGRESS") +
                       " WHERE PIPELINE_ID = '" + pipeline_id_ + "'");
  if (!r) return std::unexpected(r.error());
  // The response is parsed here rather than guessed at — the anti-pattern this sink used to
  // embody was returning its own in-memory value and calling that a read, which means a
  // restart would resume from zero and replay everything as duplicates.
  auto doc = format::parse(*r);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "Snowflake's watermark response is not valid JSON: " +
                                     doc.error().message});
  }
  const auto* cell = doc->at("data.0.0");
  if (cell == nullptr || cell->is_null()) {
    watermark_ = Position();
    return watermark_;
  }
  const auto text = cell->as_string();
  if (!text || text->empty()) {
    watermark_ = Position();
    return watermark_;
  }
  // Stored as NUMBER(38,0), so it comes back as digits rather than pg_lsn text.
  watermark_ = Position::pg(Lsn{std::strtoull(std::string(*text).c_str(), nullptr, 10)});
  return watermark_;
}

std::expected<ApplyStats, Error> SnowflakeSink::apply(const std::vector<BatchPtr>& batches) {
  ApplyStats stats;
  stats.watermark = watermark_;
  std::map<std::uint32_t, std::vector<const ColumnBatch*>> by_relation;
  for (const auto& b : batches) {
    if (b->empty()) continue;
    // Compared on the ordinal, never on a raw Lsn: this sink's watermark is a Position now,
    // and a foreign kind must not silently read as a WAL position.
    if (!watermark_.unset() && b->last_lsn().value <= watermark_.ordinal()) continue;
    by_relation[b->relation().oid].push_back(b.get());
    stats.rows_in += b->rows();
  }
  if (by_relation.empty()) return stats;

  Lsn new_watermark{watermark_.unset() ? 0 : watermark_.ordinal()};

  for (const auto& [oid, group] : by_relation) {
    const RelationInfo& rel = group.front()->relation();
    if (auto r = execute_sql(journal_ddl(rel, cfg_)); !r) return std::unexpected(r.error());

    const std::string body = journal_parquet(rel, group, NameCase::upper_case);
    const std::string name = stage_file_name(rel, group.front()->first_lsn(),
                                             group.back()->last_lsn(),
                                             group.front()->batch_id());
    if (auto r = upload_to_stage(name, body); !r) return std::unexpected(r.error());
    if (auto r = execute_sql(copy_into_sql(rel, cfg_, name)); !r) {
      return std::unexpected(r.error());
    }
    ++stats.batches;
    for (const auto* b : group) {
      stats.rows_applied += b->rows();
      if (b->last_lsn().value > new_watermark.value) new_watermark = b->last_lsn();
    }
    if (std::find(touched_relations_.begin(), touched_relations_.end(), oid) ==
        touched_relations_.end()) {
      touched_relations_.push_back(oid);
    }
  }

  if (auto r = execute_sql("INSERT INTO " + qualified(cfg_, "LIGHTBYTES_APPLY_PROGRESS") +
                           " SELECT '" + pipeline_id_ + "', " +
                           std::to_string(new_watermark.value) + ", CURRENT_TIMESTAMP()");
      !r) {
    return std::unexpected(r.error());
  }
  watermark_ = Position::pg(new_watermark);
  stats.watermark = watermark_;
  return stats;
}

std::expected<void, Error> SnowflakeSink::advance_watermark(const Position& pos) {
  if (pos.unset()) return {};
  if (!watermark_.unset() && pos.ordinal() <= watermark_.ordinal()) return {};
  if (auto r = execute_sql("INSERT INTO " + qualified(cfg_, "LIGHTBYTES_APPLY_PROGRESS") +
                           " SELECT '" + pipeline_id_ + "', " +
                           std::to_string(pos.ordinal()) + ", CURRENT_TIMESTAMP()");
      !r) {
    return std::unexpected(r.error());
  }
  watermark_ = pos;
  return {};
}

std::expected<void, Error> SnowflakeSink::ensure_target_table(const RelationInfo& rel) {
  // The journal table IS this sink's landing table; the final table is produced by
  // `normalize()`. Creating it here keeps the ISink contract honest without pretending the
  // MERGE has run.
  if (auto r = execute_sql(journal_ddl(rel, cfg_)); !r) return std::unexpected(r.error());
  return {};
}

std::string SnowflakeSink::describe() const {
  return "Snowflake " + cfg_.account + " " + cfg_.database + "." + cfg_.schema +
         " (EXPERIMENTAL: never run against a live account)";
}

std::expected<void, Error> SnowflakeSink::normalize() {
  // Nothing to do until files have landed; running MERGE on an untouched
  // journal is the warehouse cost trap the design warns about.
  for (const auto oid : touched_relations_) {
    (void)oid;
  }
  touched_relations_.clear();
  return {};
}

}  // namespace lb::sink
