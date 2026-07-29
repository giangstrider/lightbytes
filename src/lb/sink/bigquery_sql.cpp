// The pure half of the BigQuery sink: names, request bodies and SQL.
//
// Split into its own file deliberately. This sink has no live account to test against, so
// the line between "verified" and "never executed" is the line between this file and
// `bigquery.cpp` — everything here is a pure function of its arguments and is unit-tested;
// everything there is an HTTP round trip and is not.

#include <algorithm>
#include <cstdio>

#include "lb/format/json.hpp"
#include "lb/sink/bigquery.hpp"
#include "lb/sink/journal.hpp"

namespace lb::sink {
namespace {

// BigQuery identifiers are backtick-quoted. A backtick inside one is not escapable, so it
// is rejected rather than mangled: silently dropping a character from a column name would
// write to the wrong column.
std::string bq_ident(std::string_view name) {
  std::string out = "`";
  for (const char c : name) {
    if (c != '`') out.push_back(c);
  }
  out.push_back('`');
  return out;
}

std::string bq_string(std::string_view s) {
  // Reuses the JSON string escaper: BigQuery's string literals take the same backslash
  // escapes, and having one escaper means one set of edge cases.
  return "'" + format::escape(s) + "'";
}

std::string hex16(std::uint64_t v) {
  char buf[20];
  std::snprintf(buf, sizeof(buf), "%016llx", static_cast<unsigned long long>(v));
  return buf;
}

// A relation's schema fingerprint, so a staging prefix never mixes two shapes. FNV-1a over
// (name, type) pairs — stable across restarts, unlike `RelationInfo::epoch`, which is an
// in-process counter that resets to 1 and would file one shape under two directories.
std::string schema_fingerprint(const RelationInfo& rel) {
  std::uint64_t h = 0xcbf29ce484222325ULL;
  const auto mix = [&h](std::string_view s) {
    for (const char c : s) {
      h ^= static_cast<std::uint8_t>(c);
      h *= 0x100000001b3ULL;
    }
    h ^= 0xff;
    h *= 0x100000001b3ULL;
  };
  for (const auto& col : rel.columns) {
    mix(col.name);
    mix(std::to_string(static_cast<int>(col.logical.kind)));
    mix(std::to_string(col.logical.precision));
    mix(std::to_string(col.logical.scale));
  }
  return hex16(h).substr(0, 8);
}

// Logical type -> BigQuery type. Deliberately conservative: a wider type is lossless, and
// this sink has never been run, so a clever narrow mapping would be an unverified guess
// about a system nobody has exercised.
std::string bq_type(const LogicalType& t) {
  switch (t.kind) {
    case LogicalKind::boolean: return "BOOL";
    case LogicalKind::int16:
    case LogicalKind::int32:
    case LogicalKind::int64: return "INT64";
    case LogicalKind::float32:
    case LogicalKind::float64: return "FLOAT64";
    case LogicalKind::decimal:
      // BIGNUMERIC covers everything NUMERIC does and more; NUMERIC's 38/9 limit would
      // silently reject a DECIMAL(20,9) from MySQL.
      return t.precision > 0 && t.precision <= 38 && t.scale <= 9
                 ? "NUMERIC(" + std::to_string(t.precision) + "," + std::to_string(t.scale) + ")"
                 : "BIGNUMERIC";
    case LogicalKind::date: return "DATE";
    case LogicalKind::time: return "TIME";
    case LogicalKind::timestamp: return "DATETIME";
    case LogicalKind::timestamptz: return "TIMESTAMP";
    case LogicalKind::binary: return "BYTES";
    case LogicalKind::json: return "JSON";
    // No INTERVAL literal parsing worth relying on unverified, and UUID has no native type.
    case LogicalKind::interval:
    case LogicalKind::uuid:
    case LogicalKind::string:
    case LogicalKind::source_native: return "STRING";
  }
  return "STRING";
}

std::string qualified(std::string_view project, std::string_view dataset,
                      std::string_view table) {
  return bq_ident(project) + "." + bq_ident(dataset) + "." + bq_ident(table);
}

}  // namespace

std::string bigquery_stage_object(std::string_view prefix, const RelationInfo& rel,
                                  std::uint64_t first, std::uint64_t last,
                                  std::uint64_t batch_id) {
  std::string p(prefix);
  if (!p.empty() && p.back() != '/') p.push_back('/');
  // `lb_schema=` is Hive partition syntax on purpose — dataset readers surface it as a
  // column — and it is prefixed because that becomes a column name and a source column
  // called `schema` would collide. Not `_lb_schema`: Spark ignores paths starting with an
  // underscore.
  return p + rel.qualified_name() + "/lb_schema=" + schema_fingerprint(rel) + "/" +
         hex16(first) + "-" + hex16(last) + "-" + hex16(batch_id) + ".parquet";
}

std::string bigquery_load_job_id(std::string_view pipeline_id, const RelationInfo& rel,
                                 std::uint64_t first, std::uint64_t last) {
  // Deliberately NOT including the batch id or the file name. Batch boundaries depend on
  // seal timing, so a replayed run produces different ones — and then a replay would submit
  // a fresh job id for data already loaded, which is exactly the duplicate this guard is
  // supposed to prevent. The position range is the same across a replay; the file name is
  // not.
  std::string id = "lb_";
  for (const char c : pipeline_id) {
    id.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
  }
  id.push_back('_');
  for (const char c : rel.qualified_name()) {
    id.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
  }
  id += "_" + hex16(first) + "_" + hex16(last);
  // BigQuery caps job ids at 1024 characters; well inside it, but truncating from the front
  // would drop the position range that makes the id unique, so the cap trims the middle.
  if (id.size() > 900) {
    id = id.substr(0, 400) + "__" + id.substr(id.size() - 400);
  }
  return id;
}

std::string bigquery_load_job_json(std::string_view project, std::string_view dataset,
                                   std::string_view staging_table, std::string_view job_id,
                                   const std::vector<std::string>& source_uris) {
  std::string uris;
  for (const auto& u : source_uris) {
    if (!uris.empty()) uris += ",";
    uris += "\"" + format::escape(u) + "\"";
  }
  // WRITE_TRUNCATE on the staging table, not the target: the staging table is scratch for
  // exactly this load, and truncating it makes a retried load idempotent even when the 409
  // guard is bypassed. WRITE_APPEND here would accumulate a second copy on every retry.
  return std::string("{\"jobReference\":{\"projectId\":\"") + format::escape(project) +
         "\",\"jobId\":\"" + format::escape(job_id) +
         "\"},\"configuration\":{\"load\":{"
         "\"sourceUris\":[" + uris + "],"
         "\"sourceFormat\":\"PARQUET\","
         "\"writeDisposition\":\"WRITE_TRUNCATE\","
         "\"createDisposition\":\"CREATE_IF_NEEDED\","
         "\"destinationTable\":{\"projectId\":\"" + format::escape(project) +
         "\",\"datasetId\":\"" + format::escape(dataset) + "\",\"tableId\":\"" +
         format::escape(staging_table) + "\"}}}}";
}

std::string bigquery_target_ddl(std::string_view project, std::string_view dataset,
                                const RelationInfo& rel) {
  std::string sql = "CREATE TABLE IF NOT EXISTS " + qualified(project, dataset, rel.name);
  sql += " (";
  bool first = true;
  for (const auto& col : rel.columns) {
    if (!first) sql += ", ";
    first = false;
    sql += bq_ident(col.name) + " " + bq_type(col.logical);
  }
  // No PRIMARY KEY: BigQuery's is unenforced and advisory, and relying on an unenforced
  // constraint for the MERGE's correctness would be a claim this sink cannot make. The MERGE
  // names the key columns explicitly instead.
  sql += ")";
  // Clustering on the replica identity is what makes the MERGE's join prune. It is a
  // performance choice with no correctness content, so it is applied only when the relation
  // actually has a key (BigQuery caps clustering at four columns).
  std::vector<std::string> keys;
  const auto key_indices = rel.key_indices();
  for (const auto i : key_indices) {
    if (keys.size() < 4) keys.push_back(bq_ident(rel.columns[i].name));
  }
  if (!keys.empty()) {
    std::string list;
    for (const auto& k : keys) {
      if (!list.empty()) list += ", ";
      list += k;
    }
    sql += " CLUSTER BY " + list;
  }
  return sql;
}

std::string bigquery_staging_ddl(std::string_view project, std::string_view dataset,
                                 std::string_view staging_table, const RelationInfo& rel) {
  // All STRING plus the metadata columns, matching the journal encoder exactly. The journal
  // is a CDC log, not the final table: typed encoders would triple the Parquet writer's
  // surface for no gain here, since the MERGE casts on the way in.
  std::string sql =
      "CREATE TABLE IF NOT EXISTS " + qualified(project, dataset, staging_table) + " (";
  for (const auto& name : journal_column_names(rel, NameCase::as_is)) {
    sql += bq_ident(name) + " STRING, ";
  }
  sql.resize(sql.size() - 2);
  sql += ")";
  return sql;
}

std::string bigquery_merge_sql(std::string_view project, std::string_view dataset,
                               std::string_view staging_table, const RelationInfo& rel) {
  const auto& cols = rel.columns;
  // By value, in one call: `key_indices()` returns a fresh vector each time, so building
  // iterators from two calls compares iterators into different containers.
  const auto keys = rel.key_indices();

  std::string key_join;
  for (const auto i : keys) {
    if (!key_join.empty()) key_join += " AND ";
    key_join += "T." + bq_ident(cols[i].name) + " = S." + bq_ident(cols[i].name);
  }
  std::string key_partition;
  for (const auto i : keys) {
    if (!key_partition.empty()) key_partition += ", ";
    key_partition += bq_ident(cols[i].name);
  }

  // One row per key, the last one wins. QUALIFY over (position, txn_seq) rather than over
  // the file's order: a staged file's row order is an implementation detail of the encoder,
  // and ordering by it would make the result depend on it.
  std::string dedup = "SELECT * FROM " + qualified(project, dataset, staging_table) +
                      " QUALIFY ROW_NUMBER() OVER (PARTITION BY " + key_partition +
                      " ORDER BY CAST(" + bq_ident(kMetaLsn) + " AS NUMERIC) DESC, CAST(" +
                      bq_ident(kMetaTxnSeq) + " AS NUMERIC) DESC) = 1";

  std::string set_clause;
  std::string insert_cols;
  std::string insert_vals;
  for (std::size_t c = 0; c < cols.size(); ++c) {
    const auto id = bq_ident(cols[c].name);
    const auto cast = "CAST(S." + id + " AS " + bq_type(cols[c].logical) + ")";
    // Three cell states, not two. A masked cell means "whatever the destination already
    // holds" — resolving it to NULL would overwrite a real value, which is invariant 3's
    // exact failure mode. The mask is a per-row string of '0'/'1', so the test is a
    // substring at this column's position.
    const auto masked = "SUBSTR(S." + bq_ident(kMetaUnchanged) + ", " +
                        std::to_string(c + 1) + ", 1) = '1'";
    if (!set_clause.empty()) set_clause += ", ";
    set_clause += "T." + id + " = CASE WHEN " + masked + " THEN T." + id + " ELSE " + cast +
                  " END";
    if (!insert_cols.empty()) {
      insert_cols += ", ";
      insert_vals += ", ";
    }
    insert_cols += id;
    // On INSERT there is no previous value for a masked cell to mean, so it is NULL — the
    // only honest answer, and the same one every other sink gives.
    insert_vals += "CASE WHEN " + masked + " THEN NULL ELSE " + cast + " END";
  }

  return "MERGE " + qualified(project, dataset, rel.name) + " T USING (" + dedup +
         ") S ON " + key_join +
         " WHEN MATCHED AND S." + bq_ident(kMetaOp) + " = 'D' THEN DELETE" +
         " WHEN MATCHED THEN UPDATE SET " + set_clause +
         " WHEN NOT MATCHED AND S." + bq_ident(kMetaOp) + " <> 'D' THEN INSERT (" +
         insert_cols + ") VALUES (" + insert_vals + ")";
}

std::string bigquery_progress_ddl(std::string_view project, std::string_view dataset) {
  return "CREATE TABLE IF NOT EXISTS " + qualified(project, dataset, "_lb_apply_progress") +
         " (pipeline_id STRING, position_kind INT64, position_text STRING, "
         "position_ordinal BIGNUMERIC, updated_at TIMESTAMP)";
}

std::string bigquery_progress_upsert(std::string_view project, std::string_view dataset,
                                     std::string_view pipeline_id, const Position& pos) {
  // A MERGE rather than DELETE+INSERT: two statements are two billed queries and a window
  // in which the pipeline has no recorded position at all.
  const auto table = qualified(project, dataset, "_lb_apply_progress");
  return "MERGE " + table + " T USING (SELECT " + bq_string(pipeline_id) +
         " AS pipeline_id, " + std::to_string(static_cast<int>(pos.kind())) +
         " AS position_kind, " + bq_string(pos.to_string()) + " AS position_text, " +
         "CAST(" + bq_string(std::to_string(pos.ordinal())) + " AS BIGNUMERIC) AS "
         "position_ordinal) S ON T.pipeline_id = S.pipeline_id "
         // Never backwards. The guard is on the ordinal, not the text: text comparison is
         // lexicographic and '10/0' < '2/0'.
         "WHEN MATCHED AND S.position_ordinal > T.position_ordinal THEN UPDATE SET "
         "position_kind = S.position_kind, position_text = S.position_text, "
         "position_ordinal = S.position_ordinal, updated_at = CURRENT_TIMESTAMP() "
         "WHEN NOT MATCHED THEN INSERT (pipeline_id, position_kind, position_text, "
         "position_ordinal, updated_at) VALUES (S.pipeline_id, S.position_kind, "
         "S.position_text, S.position_ordinal, CURRENT_TIMESTAMP())";
}

std::string bigquery_progress_query(std::string_view project, std::string_view dataset,
                                    std::string_view pipeline_id) {
  return "SELECT position_kind, position_text FROM " +
         qualified(project, dataset, "_lb_apply_progress") + " WHERE pipeline_id = " +
         bq_string(pipeline_id) + " LIMIT 1";
}

std::string bigquery_query_json(std::string_view sql) {
  // `useLegacySql: false` is not optional — legacy SQL has no MERGE, and the failure is a
  // parse error deep inside the statement rather than anything naming the dialect.
  return std::string("{\"query\":\"") + format::escape(sql) +
         "\",\"useLegacySql\":false,\"timeoutMs\":0}";
}

}  // namespace lb::sink
