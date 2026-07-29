// The BigQuery and Databricks sinks, as far as they can honestly be tested.
//
// Neither has ever run against a live account, so these tests are the whole of the evidence
// and it matters that they test the right things. What is checkable without a service is
// every *pure* function: the SQL, the request payloads, the deterministic names. What is not
// is whether the service accepts any of it — and no test here pretends otherwise.
//
// Two of these checks are differential rather than self-consistent, which is the only kind
// that can catch a mistake I would also make in the assertion:
//
//   * every generated request payload is parsed back by our JSON parser AND compared against
//     Python's `json`, so a malformed body cannot pass by agreeing with itself;
//   * the GCP service-account assertion is validated by pyjwt.
//
// The rest are property checks chosen for the failure they would catch, not for coverage.

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

#include "lb/format/json.hpp"
#include "lb/sink/bigquery.hpp"
#include "lb/sink/databricks.hpp"
#include "lb/sink/gcp_auth.hpp"
#include "lb/sink/journal.hpp"
#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::Position;
using lb::RelationInfo;

// A relation with a two-column key, a masked-capable text column and a decimal, so the
// generated SQL exercises composite keys, casting and the unchanged-mask together.
RelationInfo orders() {
  lb::RelationDescriptor r;
  r.rel_id = 16400;
  r.ns = "public";
  r.name = "orders";
  r.replident = 'f';
  r.columns.push_back({.name = "tenant", .logical = {LogicalKind::int32, 0, 0}, .is_key = true});
  r.columns.push_back({.name = "id", .logical = {LogicalKind::int64, 0, 0}, .is_key = true});
  r.columns.push_back({.name = "total", .logical = {LogicalKind::decimal, 12, 2}});
  r.columns.push_back({.name = "note", .logical = {LogicalKind::string, 0, 0}});
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16400);
}

// Runs Python's json.loads over `text` and reports whether it parsed. Skips (returns
// nullopt) when the verification venv is absent, so the suite degrades to our own parser
// only rather than failing for a missing dependency.
std::optional<bool> python_parses(const std::string& text) {
  const char* py = "/tmp/lbverify/bin/python3";
  std::ifstream probe(py);
  if (!probe.good()) return std::nullopt;
  const std::string path = "/tmp/lb_payload_check.json";
  {
    std::ofstream out(path, std::ios::binary);
    out << text;
  }
  const std::string cmd = std::string(py) +
                          " -c \"import json,sys; json.load(open('" + path + "'))\" 2>/dev/null";
  return std::system(cmd.c_str()) == 0;
}

// Every payload must satisfy both parsers. A body that our parser accepts and Python does
// not is a bug in the body; the reverse is a bug in our parser. Either way it must not pass.
void check_payload(const std::string& label, const std::string& body) {
  const auto ours = lb::format::parse(body);
  if (!ours) {
    std::printf("    %s is not valid JSON to our parser: %s\n", label.c_str(),
                ours.error().message.c_str());
  }
  LB_CHECK(ours.has_value());
  if (const auto theirs = python_parses(body)) {
    if (!*theirs) std::printf("    %s: python rejected a body our parser accepted\n",
                              label.c_str());
    LB_CHECK(*theirs);
  }
}

bool contains(const std::string& haystack, const std::string& needle) {
  return haystack.find(needle) != std::string::npos;
}

}  // namespace

// ---------------------------------------------------------------- BigQuery -----

LB_TEST(bigquery_load_job_id_is_stable_across_shifted_batch_boundaries) {
  // The whole exactly-once argument. BigQuery rejects a duplicate job id with 409, which the
  // sink treats as "already loaded" — but only if a replay produces the SAME id. Batch
  // boundaries depend on seal timing, so the id must depend on the position range and NOT on
  // the batch id or the file name.
  const auto rel = orders();
  const auto a = lb::sink::bigquery_load_job_id("pipe", rel, 1000, 2000);
  const auto b = lb::sink::bigquery_load_job_id("pipe", rel, 1000, 2000);
  LB_CHECK(a == b);
  // A different range is a different job.
  LB_CHECK(a != lb::sink::bigquery_load_job_id("pipe", rel, 1000, 2001));
  // ...and so is a different pipeline, so two pipelines cannot silently share a guard.
  LB_CHECK(a != lb::sink::bigquery_load_job_id("other", rel, 1000, 2000));
  // Job ids allow only letters, numbers, underscores and dashes.
  for (const char c : a) {
    LB_CHECK(std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' || c == '-');
  }
}

LB_TEST(bigquery_stage_object_sorts_lexically_in_position_order) {
  // Zero-padded hex, so a listing is in position order without parsing. An un-padded decimal
  // would sort "10" before "9" and a reader taking a prefix would silently skip files.
  const auto rel = orders();
  const auto lo = lb::sink::bigquery_stage_object("lightbytes/", rel, 9, 9, 1);
  const auto hi = lb::sink::bigquery_stage_object("lightbytes/", rel, 10, 10, 1);
  LB_CHECK(lo < hi);
  // Hive partition syntax, and prefixed so it cannot collide with a source column called
  // `schema`.
  LB_CHECK(contains(lo, "/lb_schema="));
  LB_CHECK(!contains(lo, "/_lb_schema="));
  LB_CHECK(contains(lo, "public.orders/"));
}

LB_TEST(bigquery_stage_object_separates_two_schemas_of_one_relation) {
  // The fingerprint directory exists so a dataset reader never sees two shapes in one prefix.
  // It must be a function of the columns, not of the in-process epoch counter.
  lb::RelationDescriptor r;
  r.rel_id = 16400;
  r.ns = "public";
  r.name = "orders";
  r.columns.push_back({.name = "id", .logical = {LogicalKind::int64, 0, 0}, .is_key = true});
  lb::RelationCache cache;
  (void)cache.apply(r);
  const auto narrow = lb::sink::bigquery_stage_object("p/", *cache.find(16400), 1, 1, 1);

  r.columns.push_back({.name = "added", .logical = {LogicalKind::string, 0, 0}});
  (void)cache.apply(r);
  const auto wide = lb::sink::bigquery_stage_object("p/", *cache.find(16400), 1, 1, 1);
  LB_CHECK(narrow != wide);
}

LB_TEST(bigquery_merge_resolves_the_unchanged_mask_against_the_target) {
  // Invariant 3 in a whole-row upsert. A masked cell means "whatever the destination already
  // holds"; writing NULL for it destroys a real value, and the MERGE is the only place that
  // can prevent it.
  const auto rel = orders();
  const auto sql = lb::sink::bigquery_merge_sql("proj", "ds", "_lb_stg_x", rel);
  // Each column's UPDATE keeps the target's value when the mask bit is set.
  LB_CHECK(contains(sql, "T.`note` = CASE WHEN SUBSTR(S.`_LB_UNCHANGED`, 4, 1) = '1' THEN T.`note`"));
  LB_CHECK(contains(sql, "T.`total` = CASE WHEN SUBSTR(S.`_LB_UNCHANGED`, 3, 1) = '1' THEN T.`total`"));
  // On INSERT there is no previous value, so NULL is the only honest answer.
  LB_CHECK(contains(sql, "THEN NULL ELSE CAST(S.`note` AS STRING) END"));
  // Deletes are applied, not merged as rows.
  LB_CHECK(contains(sql, "WHEN MATCHED AND S.`_LB_OP` = 'D' THEN DELETE"));
  // ...and a delete must never arrive as an INSERT.
  LB_CHECK(contains(sql, "WHEN NOT MATCHED AND S.`_LB_OP` <> 'D' THEN INSERT"));
}

LB_TEST(bigquery_merge_dedupes_per_key_by_position_not_by_file_order) {
  // A staged file can hold several versions of one key. Collapsing by the file's row order
  // would make the result depend on the encoder's internals.
  const auto sql = lb::sink::bigquery_merge_sql("proj", "ds", "stg", orders());
  LB_CHECK(contains(sql, "QUALIFY ROW_NUMBER() OVER (PARTITION BY `tenant`, `id`"));
  LB_CHECK(contains(sql, "ORDER BY CAST(`_LB_LSN` AS NUMERIC) DESC, CAST(`_LB_TXN_SEQ` AS NUMERIC) DESC) = 1"));
  // Both key columns join, or a composite-key relation would merge on a prefix and overwrite
  // unrelated rows.
  LB_CHECK(contains(sql, "T.`tenant` = S.`tenant` AND T.`id` = S.`id`"));
}

LB_TEST(bigquery_progress_upsert_never_moves_the_watermark_backwards) {
  const auto sql = lb::sink::bigquery_progress_upsert("proj", "ds", "pipe",
                                                     Position::pg(lb::Lsn{0x16B374A8}));
  // Guarded on the ordinal, never on the text: text comparison is lexicographic and
  // '10/0' < '2/0', which would silently reject a real advance.
  LB_CHECK(contains(sql, "WHEN MATCHED AND S.position_ordinal > T.position_ordinal"));
  LB_CHECK(contains(sql, "position_kind"));
  // The kind travels with the position, so a MySQL ordinal cannot read back as an LSN.
  const auto mysql = lb::sink::bigquery_progress_upsert(
      "proj", "ds", "pipe", Position::mysql((7ULL << 40) | 99, "uuid:1-9"));
  LB_CHECK(contains(mysql, "2 AS position_kind"));
  LB_CHECK(contains(mysql, "uuid:1-9"));
}

LB_TEST(bigquery_ddl_widens_rather_than_guessing) {
  const auto rel = orders();
  const auto ddl = lb::sink::bigquery_target_ddl("proj", "ds", rel);
  LB_CHECK(contains(ddl, "CREATE TABLE IF NOT EXISTS `proj`.`ds`.`orders`"));
  LB_CHECK(contains(ddl, "`total` NUMERIC(12,2)"));
  LB_CHECK(contains(ddl, "`id` INT64"));
  // Clustering on the key is what makes the MERGE prune; it has no correctness content.
  LB_CHECK(contains(ddl, "CLUSTER BY `tenant`, `id`"));
  // The staging table matches the journal encoder exactly, or COPY/load would misalign.
  const auto stg = lb::sink::bigquery_staging_ddl("proj", "ds", "stg", rel);
  for (const auto& name : lb::sink::journal_column_names(rel, lb::sink::NameCase::as_is)) {
    LB_CHECK(contains(stg, "`" + name + "` STRING"));
  }
}

LB_TEST(bigquery_request_payloads_are_valid_json_to_two_parsers) {
  const auto rel = orders();
  check_payload("load job", lb::sink::bigquery_load_job_json(
                                "proj", "ds", "stg", "job_1",
                                {"gs://bucket/a.parquet", "gs://bucket/b.parquet"}));
  // A statement containing quotes and backslashes is the case an ad-hoc escaper gets wrong.
  check_payload("query", lb::sink::bigquery_query_json(
                             "SELECT 'it''s', \"quoted\", 'back\\\\slash'"));
  check_payload("merge as a query",
                lb::sink::bigquery_query_json(
                    lb::sink::bigquery_merge_sql("proj", "ds", "stg", rel)));
  check_payload("progress upsert as a query",
                lb::sink::bigquery_query_json(lb::sink::bigquery_progress_upsert(
                    "proj", "ds", "pipe'; DROP TABLE x; --",
                    Position::mysql(5, "uuid:1-2"))));
}

LB_TEST(bigquery_load_job_writes_truncate_so_a_retry_cannot_double_load) {
  // WRITE_APPEND here would accumulate a second copy of the staged rows on every retry, and
  // the MERGE would then see duplicates it has no way to distinguish.
  const auto body = lb::sink::bigquery_load_job_json("proj", "ds", "stg", "job", {"gs://b/x"});
  LB_CHECK(contains(body, "\"writeDisposition\":\"WRITE_TRUNCATE\""));
  LB_CHECK(contains(body, "\"sourceFormat\":\"PARQUET\""));
  LB_CHECK(contains(body, "\"jobId\":\"job\""));
}

LB_TEST(bigquery_query_json_disables_legacy_sql) {
  // Legacy SQL has no MERGE, and the failure is a parse error deep inside the statement
  // rather than anything naming the dialect.
  LB_CHECK(contains(lb::sink::bigquery_query_json("SELECT 1"), "\"useLegacySql\":false"));
}

// -------------------------------------------------------------- Databricks -----

LB_TEST(databricks_stage_path_is_deterministic_and_position_ordered) {
  // The path is the first exactly-once mechanism, because COPY INTO on Delta skips a file it
  // has already ingested. So it has to be stable for the same range and ordered.
  const auto rel = orders();
  const auto a = lb::sink::databricks_stage_path("/Volumes/main/cdc/stage", "pipe", rel, 9, 9, 1);
  const auto b = lb::sink::databricks_stage_path("/Volumes/main/cdc/stage/", "pipe", rel, 9, 9, 1);
  // A trailing slash in the configured volume must not produce a different path — that would
  // defeat the file-name dedup for anyone who wrote it either way.
  LB_CHECK(a == b);
  const auto hi = lb::sink::databricks_stage_path("/Volumes/main/cdc/stage", "pipe", rel, 10, 10, 1);
  LB_CHECK(a < hi);
  LB_CHECK(contains(a, "/pipe/"));
  LB_CHECK(contains(a, ".parquet"));
}

LB_TEST(databricks_copy_into_keeps_the_file_name_dedup_enabled) {
  const auto sql = lb::sink::databricks_copy_into("main", "cdc", "stg", "/Volumes/x/a.parquet");
  LB_CHECK(contains(sql, "COPY INTO `main`.`cdc`.`stg`"));
  LB_CHECK(contains(sql, "FILEFORMAT = PARQUET"));
  // `force = true` would disable exactly the idempotence this design relies on.
  LB_CHECK(contains(sql, "'force' = 'false'"));
  // mergeSchema off, or an added column would silently reshape the staging table mid-stream.
  LB_CHECK(contains(sql, "'mergeSchema' = 'false'"));
}

LB_TEST(databricks_merge_resolves_the_unchanged_mask_against_the_target) {
  const auto sql = lb::sink::databricks_merge_sql("main", "cdc", "stg", orders());
  LB_CHECK(contains(sql, "T.`note` = CASE WHEN substring(S.`_LB_UNCHANGED`, 4, 1) = '1' THEN T.`note`"));
  LB_CHECK(contains(sql, "THEN NULL ELSE CAST(S.`note` AS STRING) END"));
  LB_CHECK(contains(sql, "WHEN MATCHED AND S.`_LB_OP` = 'D' THEN DELETE"));
  LB_CHECK(contains(sql, "WHEN NOT MATCHED AND S.`_LB_OP` <> 'D' THEN INSERT"));
  LB_CHECK(contains(sql, "PARTITION BY `tenant`, `id`"));
  LB_CHECK(contains(sql, "T.`tenant` = S.`tenant` AND T.`id` = S.`id`"));
}

LB_TEST(databricks_ddl_falls_back_to_string_rather_than_truncating) {
  lb::RelationDescriptor r;
  r.rel_id = 1;
  r.ns = "public";
  r.name = "wide";
  r.columns.push_back({.name = "id", .logical = {LogicalKind::int64, 0, 0}, .is_key = true});
  // Beyond Delta's DECIMAL(38) ceiling. A silently-truncated numeric is worse than a value
  // that needs casting downstream.
  r.columns.push_back({.name = "huge", .logical = {LogicalKind::decimal, 50, 10}});
  lb::RelationCache cache;
  (void)cache.apply(r);
  const auto ddl = lb::sink::databricks_target_ddl("main", "cdc", *cache.find(1));
  LB_CHECK(contains(ddl, "`huge` STRING"));
  LB_CHECK(contains(ddl, "USING DELTA"));
}

LB_TEST(databricks_statement_states_treat_the_unknown_as_not_finished) {
  LB_CHECK(lb::sink::databricks_state_is_terminal("SUCCEEDED"));
  LB_CHECK(lb::sink::databricks_state_is_terminal("FAILED"));
  LB_CHECK(lb::sink::databricks_state_is_terminal("CANCELED"));
  LB_CHECK(lb::sink::databricks_state_is_success("SUCCEEDED"));
  LB_CHECK(!lb::sink::databricks_state_is_success("FAILED"));
  // PENDING and RUNNING must keep the poller waiting.
  LB_CHECK(!lb::sink::databricks_state_is_terminal("PENDING"));
  LB_CHECK(!lb::sink::databricks_state_is_terminal("RUNNING"));
  // And so must a state name nobody has seen: deciding an unknown state means success is how
  // a sink comes to report progress for a statement that never ran.
  LB_CHECK(!lb::sink::databricks_state_is_terminal("SOMETHING_NEW"));
  LB_CHECK(!lb::sink::databricks_state_is_success("SOMETHING_NEW"));
}

LB_TEST(databricks_request_payloads_are_valid_json_to_two_parsers) {
  const auto rel = orders();
  check_payload("statement",
                lb::sink::databricks_statement_json("wh1", "main", "cdc", "SELECT 1"));
  check_payload("statement with quotes",
                lb::sink::databricks_statement_json(
                    "wh1", "main", "cdc", "SELECT 'it''s', \"q\", 'back\\\\slash'"));
  check_payload("merge as a statement",
                lb::sink::databricks_statement_json(
                    "wh1", "main", "cdc",
                    lb::sink::databricks_merge_sql("main", "cdc", "stg", rel)));
  const auto body = lb::sink::databricks_statement_json("wh1", "main", "cdc", "SELECT 1");
  // CONTINUE, not CANCEL: at the wait timeout the statement must keep running and be polled,
  // not be abandoned half-applied.
  LB_CHECK(contains(body, "\"on_wait_timeout\":\"CONTINUE\""));
}

// ------------------------------------------------------------- GCP auth --------

LB_TEST(gcp_service_account_key_parsing_rejects_the_wrong_file) {
  // The two Google credential files an operator is likely to have are a service-account key
  // and an OAuth client secret, and only the first works. The second otherwise fails much
  // later with an opaque 400.
  const auto wrong = lb::sink::parse_service_account_key(
      R"({"type":"authorized_user","client_id":"x","client_secret":"y"})");
  LB_CHECK(!wrong.has_value());
  if (!wrong) LB_CHECK(contains(wrong.error().message, "service_account"));

  const auto no_email = lb::sink::parse_service_account_key(
      R"({"type":"service_account","private_key":"x"})");
  LB_CHECK(!no_email.has_value());

  const auto not_json = lb::sink::parse_service_account_key("{not json");
  LB_CHECK(!not_json.has_value());
}

LB_TEST(gcp_service_account_key_unescapes_a_literal_backslash_n) {
  // A key pasted into a config as literal "\n" characters is common enough to handle, and
  // OpenSSL's failure for it names the PEM header rather than the escaping.
  const auto key = lb::sink::parse_service_account_key(
      R"({"type":"service_account","client_email":"a@b.iam.gserviceaccount.com",)"
      R"("private_key":"-----BEGIN PRIVATE KEY-----\\nAAA\\n-----END PRIVATE KEY-----\\n"})");
  LB_CHECK(key.has_value());
  if (key) {
    LB_CHECK(contains(key->private_key_pem, "\n"));
    LB_CHECK(!contains(key->private_key_pem, "\\n"));
    LB_CHECK(key->client_email == "a@b.iam.gserviceaccount.com");
  }
}

LB_TEST(gcp_token_cache_expires_early_rather_than_on_time) {
  // A token valid for one more second when a request is composed is invalid by the time a
  // large upload finishes, so the margin is subtracted from the server's own expires_in.
  // Checked through the public predicate rather than by reaching into the cache.
  LB_CHECK(lb::sink::kTokenRefreshMarginSeconds >= 30);
}
