// The pure half of the Databricks sink: names, request bodies and SQL.
//
// Same split as BigQuery's, for the same reason: with no workspace to run against, the line
// between "verified" and "never executed" needs to be a file boundary rather than a promise.

#include <algorithm>
#include <cstdio>

#include "lb/format/json.hpp"
#include "lb/sink/databricks.hpp"
#include "lb/sink/journal.hpp"

namespace lb::sink {
namespace {

// Unity Catalog identifiers are backtick-quoted, same as BigQuery's.
std::string db_ident(std::string_view name) {
  std::string out = "`";
  for (const char c : name) {
    if (c != '`') out.push_back(c);
  }
  out.push_back('`');
  return out;
}

std::string db_string(std::string_view s) {
  return "'" + format::escape(s) + "'";
}

std::string hex16(std::uint64_t v) {
  char buf[20];
  std::snprintf(buf, sizeof(buf), "%016llx", static_cast<unsigned long long>(v));
  return buf;
}

std::string sanitised(std::string_view s) {
  std::string out;
  for (const char c : s) {
    out.push_back(std::isalnum(static_cast<unsigned char>(c)) ? c : '_');
  }
  return out;
}

// Logical type -> a Delta type. Conservative for the same reason BigQuery's is: an
// unexercised narrow mapping is a guess.
std::string db_type(const LogicalType& t) {
  switch (t.kind) {
    case LogicalKind::boolean: return "BOOLEAN";
    case LogicalKind::int16: return "SMALLINT";
    case LogicalKind::int32: return "INT";
    case LogicalKind::int64: return "BIGINT";
    case LogicalKind::float32: return "FLOAT";
    case LogicalKind::float64: return "DOUBLE";
    case LogicalKind::decimal:
      // Delta's DECIMAL caps at precision 38. Beyond that the honest answer is STRING: a
      // silently-truncated numeric is worse than a value that needs casting downstream.
      return t.precision > 0 && t.precision <= 38
                 ? "DECIMAL(" + std::to_string(t.precision) + "," + std::to_string(t.scale) + ")"
                 : "STRING";
    case LogicalKind::date: return "DATE";
    case LogicalKind::timestamp: return "TIMESTAMP_NTZ";
    case LogicalKind::timestamptz: return "TIMESTAMP";
    case LogicalKind::binary: return "BINARY";
    // Delta has no TIME, no INTERVAL literal worth relying on unverified, no UUID and no
    // JSON type.
    case LogicalKind::time:
    case LogicalKind::interval:
    case LogicalKind::uuid:
    case LogicalKind::json:
    case LogicalKind::string:
    case LogicalKind::source_native: return "STRING";
  }
  return "STRING";
}

std::string qualified(std::string_view catalog, std::string_view schema,
                      std::string_view table) {
  return db_ident(catalog) + "." + db_ident(schema) + "." + db_ident(table);
}

}  // namespace

std::string databricks_stage_path(std::string_view volume_path, std::string_view pipeline_id,
                                  const RelationInfo& rel, std::uint64_t first,
                                  std::uint64_t last, std::uint64_t batch_id) {
  std::string p(volume_path);
  if (!p.empty() && p.back() == '/') p.pop_back();
  // The name is load-bearing rather than cosmetic: COPY INTO on Delta skips a file it has
  // already ingested, so this string IS the first exactly-once mechanism. Zero-padded hex so
  // lexical order is position order.
  return p + "/" + sanitised(pipeline_id) + "/" + sanitised(rel.qualified_name()) + "/" +
         hex16(first) + "-" + hex16(last) + "-" + hex16(batch_id) + ".parquet";
}

std::string databricks_target_ddl(std::string_view catalog, std::string_view schema,
                                  const RelationInfo& rel) {
  std::string sql =
      "CREATE TABLE IF NOT EXISTS " + qualified(catalog, schema, rel.name) + " (";
  bool first = true;
  for (const auto& col : rel.columns) {
    if (!first) sql += ", ";
    first = false;
    sql += db_ident(col.name) + " " + db_type(col.logical);
  }
  sql += ") USING DELTA";
  return sql;
}

std::string databricks_staging_ddl(std::string_view catalog, std::string_view schema,
                                   std::string_view staging_table, const RelationInfo& rel) {
  std::string sql =
      "CREATE TABLE IF NOT EXISTS " + qualified(catalog, schema, staging_table) + " (";
  for (const auto& name : journal_column_names(rel, NameCase::as_is)) {
    sql += db_ident(name) + " STRING, ";
  }
  sql.resize(sql.size() - 2);
  sql += ") USING DELTA";
  return sql;
}

std::string databricks_copy_into(std::string_view catalog, std::string_view schema,
                                 std::string_view staging_table, std::string_view file_path) {
  // COPY_OPTIONS force=false is the default and is stated anyway, because `force=true` is
  // exactly what would disable the file-name idempotence this relies on. Someone reading this
  // later should see that the default is deliberate.
  return "COPY INTO " + qualified(catalog, schema, staging_table) + " FROM " +
         db_string(file_path) +
         " FILEFORMAT = PARQUET FORMAT_OPTIONS ('mergeSchema' = 'false')"
         " COPY_OPTIONS ('force' = 'false', 'mergeSchema' = 'false')";
}

std::string databricks_merge_sql(std::string_view catalog, std::string_view schema,
                                 std::string_view staging_table, const RelationInfo& rel) {
  const auto& cols = rel.columns;
  const auto keys = rel.key_indices();

  std::string key_join;
  std::string key_partition;
  for (const auto i : keys) {
    if (!key_join.empty()) key_join += " AND ";
    key_join += "T." + db_ident(cols[i].name) + " = S." + db_ident(cols[i].name);
    if (!key_partition.empty()) key_partition += ", ";
    key_partition += db_ident(cols[i].name);
  }

  // One row per key, last wins. Ordered by (position, txn_seq), not by the file's row order:
  // that order is an implementation detail of the journal encoder and the result must not
  // depend on it.
  const std::string dedup =
      "SELECT * FROM " + qualified(catalog, schema, staging_table) +
      " QUALIFY ROW_NUMBER() OVER (PARTITION BY " + key_partition + " ORDER BY CAST(" +
      db_ident(kMetaLsn) + " AS DECIMAL(38,0)) DESC, CAST(" + db_ident(kMetaTxnSeq) +
      " AS DECIMAL(38,0)) DESC) = 1";

  std::string set_clause, insert_cols, insert_vals;
  for (std::size_t c = 0; c < cols.size(); ++c) {
    const auto id = db_ident(cols[c].name);
    const auto cast = "CAST(S." + id + " AS " + db_type(cols[c].logical) + ")";
    // Three cell states, not two. `substring` is 1-based here as it is everywhere else.
    const auto masked =
        "substring(S." + db_ident(kMetaUnchanged) + ", " + std::to_string(c + 1) + ", 1) = '1'";
    if (!set_clause.empty()) set_clause += ", ";
    set_clause += "T." + id + " = CASE WHEN " + masked + " THEN T." + id + " ELSE " + cast + " END";
    if (!insert_cols.empty()) {
      insert_cols += ", ";
      insert_vals += ", ";
    }
    insert_cols += id;
    // On INSERT a masked cell has no previous value to mean, so NULL is the only honest
    // answer — the same one every other journal sink gives.
    insert_vals += "CASE WHEN " + masked + " THEN NULL ELSE " + cast + " END";
  }

  return "MERGE INTO " + qualified(catalog, schema, rel.name) + " T USING (" + dedup +
         ") S ON " + key_join + " WHEN MATCHED AND S." + db_ident(kMetaOp) +
         " = 'D' THEN DELETE WHEN MATCHED THEN UPDATE SET " + set_clause +
         " WHEN NOT MATCHED AND S." + db_ident(kMetaOp) + " <> 'D' THEN INSERT (" +
         insert_cols + ") VALUES (" + insert_vals + ")";
}

std::string databricks_truncate_staging(std::string_view catalog, std::string_view schema,
                                        std::string_view staging_table) {
  return "TRUNCATE TABLE " + qualified(catalog, schema, staging_table);
}

std::string databricks_progress_ddl(std::string_view catalog, std::string_view schema) {
  return "CREATE TABLE IF NOT EXISTS " + qualified(catalog, schema, "_lb_apply_progress") +
         " (pipeline_id STRING, position_kind INT, position_text STRING, "
         "position_ordinal DECIMAL(38,0), updated_at TIMESTAMP) USING DELTA";
}

std::string databricks_progress_upsert(std::string_view catalog, std::string_view schema,
                                       std::string_view pipeline_id, const Position& pos) {
  const auto table = qualified(catalog, schema, "_lb_apply_progress");
  return "MERGE INTO " + table + " T USING (SELECT " + db_string(pipeline_id) +
         " AS pipeline_id, " + std::to_string(static_cast<int>(pos.kind())) +
         " AS position_kind, " + db_string(pos.to_string()) + " AS position_text, CAST(" +
         db_string(std::to_string(pos.ordinal())) +
         " AS DECIMAL(38,0)) AS position_ordinal) S ON T.pipeline_id = S.pipeline_id "
         // Never backwards, and guarded on the ordinal rather than the text: text comparison
         // is lexicographic and '10/0' < '2/0'.
         "WHEN MATCHED AND S.position_ordinal > T.position_ordinal THEN UPDATE SET "
         "position_kind = S.position_kind, position_text = S.position_text, "
         "position_ordinal = S.position_ordinal, updated_at = current_timestamp() "
         "WHEN NOT MATCHED THEN INSERT (pipeline_id, position_kind, position_text, "
         "position_ordinal, updated_at) VALUES (S.pipeline_id, S.position_kind, "
         "S.position_text, S.position_ordinal, current_timestamp())";
}

std::string databricks_progress_query(std::string_view catalog, std::string_view schema,
                                      std::string_view pipeline_id) {
  return "SELECT position_kind, position_text FROM " +
         qualified(catalog, schema, "_lb_apply_progress") + " WHERE pipeline_id = " +
         db_string(pipeline_id) + " LIMIT 1";
}

std::string databricks_statement_json(std::string_view warehouse_id, std::string_view catalog,
                                      std::string_view schema, std::string_view sql) {
  // `wait_timeout` is the maximum the API will hold the request open; past it the response
  // carries a statement id and a PENDING state instead of a result. 50s is the documented
  // maximum, so this asks for as much synchronous behaviour as the API allows and polls for
  // the rest. `on_wait_timeout: CONTINUE` is what makes the statement keep running rather
  // than being cancelled at the timeout.
  return std::string("{\"warehouse_id\":\"") + format::escape(warehouse_id) +
         "\",\"catalog\":\"" + format::escape(catalog) + "\",\"schema\":\"" +
         format::escape(schema) + "\",\"wait_timeout\":\"50s\"," +
         "\"on_wait_timeout\":\"CONTINUE\",\"format\":\"JSON_ARRAY\"," +
         "\"disposition\":\"INLINE\",\"statement\":\"" + format::escape(sql) + "\"}";
}

bool databricks_state_is_terminal(std::string_view state) {
  // Anything unrecognised is deliberately NOT terminal: the poller keeps waiting rather than
  // deciding an unknown state means success. A new state name appearing in the API should
  // make the pipeline slow, not wrong.
  return state == "SUCCEEDED" || state == "FAILED" || state == "CANCELED" ||
         state == "CLOSED";
}

bool databricks_state_is_success(std::string_view state) { return state == "SUCCEEDED"; }

}  // namespace lb::sink
