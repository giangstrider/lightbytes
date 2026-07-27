#include "lb/sink/postgres.hpp"

#include <libpq-fe.h>

namespace lb::sink {

namespace {

std::string quote_ident(std::string_view name) {
  std::string out = "\"";
  for (const char c : name) {
    out.push_back(c);
    if (c == '"') out.push_back('"');
  }
  out.push_back('"');
  return out;
}

// Joins a row's replica-identity values into a dedup key. The separator is a
// byte that cannot appear in a Postgres text-format value.
std::string pk_key(const ColumnBatch& batch, std::size_t row,
                   const std::vector<std::size_t>& key_cols) {
  std::string key;
  for (const auto col : key_cols) {
    key.push_back('\x01');
    switch (batch.state_at(row, col)) {
      case CellState::value: key.append(batch.value_at(row, col)); break;
      case CellState::null: key.push_back('\x02'); break;
      // A key column can never be unchanged-TOAST (replica identity columns
      // are always sent), but be explicit rather than silently colliding.
      case CellState::unchanged_toast: key.push_back('\x03'); break;
    }
  }
  return key;
}

}  // namespace

std::string copy_escape(std::string_view value) {
  std::string out;
  out.reserve(value.size());
  for (const char c : value) {
    switch (c) {
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default: out.push_back(c);
    }
  }
  return out;
}

std::expected<PostgresSink, Error> PostgresSink::open(const std::string& dsn,
                                                      std::string pipeline_id) {
  auto conn = pg::Conn::connect(dsn, ErrorClass::sink_connectivity);
  if (!conn) return std::unexpected(conn.error());
  const int version = conn->server_version_num();
  if (version < 130000) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "target PostgreSQL " + std::to_string(version / 10000) +
                                     " is below the supported minimum (13)"});
  }
  return PostgresSink(std::move(*conn), std::move(pipeline_id), version);
}

bool PostgresSink::applies(const RelationInfo& rel) const {
  return !redirect_ || rel.qualified_name() == redirect_->source_qualified;
}

std::string PostgresSink::target_ns(const RelationInfo& rel) const {
  return redirect_ && applies(rel) ? redirect_->dst_ns : rel.ns;
}

std::string PostgresSink::target_name(const RelationInfo& rel) const {
  return redirect_ && applies(rel) ? redirect_->dst_name : rel.name;
}

std::string PostgresSink::target_relation(const RelationInfo& rel) const {
  return quote_ident(target_ns(rel)) + "." + quote_ident(target_name(rel));
}

std::string PostgresSink::staging_name(const RelationInfo& rel) const {
  // A resync runs alongside the live pipeline against the same destination, so
  // its staging table cannot be the one the live applier is truncating.
  const std::string prefix = redirect_ ? "rs_stg_" : "stg_";
  return "lightbytes." + quote_ident(prefix + std::to_string(rel.oid));
}

std::expected<void, Error> PostgresSink::exec(const std::string& sql) {
  auto res = conn_.query(sql);
  if (!res) return std::unexpected(res.error());
  return {};
}

std::expected<void, Error> PostgresSink::ensure_metadata() {
  if (auto r = exec("CREATE SCHEMA IF NOT EXISTS lightbytes"); !r) return r;
  return exec(
      "CREATE TABLE IF NOT EXISTS lightbytes.apply_progress ("
      "  pipeline_id text PRIMARY KEY,"
      "  last_applied_commit_lsn pg_lsn NOT NULL,"
      "  last_batch_id bigint NOT NULL DEFAULT 0,"
      "  updated_at timestamptz NOT NULL DEFAULT now())");
}

std::expected<Lsn, Error> PostgresSink::read_watermark() {
  auto res = conn_.query(
      "SELECT last_applied_commit_lsn::text FROM lightbytes.apply_progress "
      "WHERE pipeline_id = $1",
      {pipeline_id_});
  if (!res) return std::unexpected(res.error());
  if (res->rows() == 0) {
    watermark_ = Lsn{0};
    return watermark_;
  }
  const auto parsed = Lsn::parse(std::string(res->get(0, 0)));
  watermark_ = parsed.value_or(Lsn{0});
  return watermark_;
}

std::expected<void, Error> PostgresSink::advance_watermark(Lsn lsn) {
  if (lsn.value <= watermark_.value) return {};
  // One statement, so it is its own transaction — there is no data to keep it
  // company. GREATEST makes the row monotonic even if two processes race here
  // during a handover: a watermark that moved backwards would re-apply data.
  auto res = conn_.query(
      "INSERT INTO lightbytes.apply_progress "
      "  (pipeline_id, last_applied_commit_lsn, last_batch_id, updated_at) "
      "VALUES ($1, $2::pg_lsn, 0, now()) "
      "ON CONFLICT (pipeline_id) DO UPDATE SET "
      "  last_applied_commit_lsn = GREATEST(lightbytes.apply_progress.last_applied_commit_lsn, "
      "                                     EXCLUDED.last_applied_commit_lsn), "
      "  updated_at = now()",
      {pipeline_id_, lsn.to_string()});
  if (!res) return std::unexpected(res.error());
  watermark_ = lsn;
  return {};
}

std::expected<void, Error> PostgresSink::ensure_target_table(const RelationInfo& rel) {
  // In resync mode this sink manages exactly one shadow table. Every other
  // relation belongs to the live pipeline, down to its DDL.
  if (!applies(rel)) return {};
  // Built-in type OIDs are stable across Postgres versions, so the target can
  // resolve the source's type OIDs against its own catalog. Custom types would
  // not match — a documented v0.1 limitation surfaced as a clear error.
  std::string cols;
  for (const auto& col : rel.columns) {
    auto type_name = conn_.query_value("SELECT format_type($1::oid, $2::int4)",
                                       {std::to_string(col.type_oid),
                                        std::to_string(col.typmod)});
    if (!type_name) return std::unexpected(type_name.error());
    if (!cols.empty()) cols += ", ";
    cols += quote_ident(col.name) + " " + *type_name;
  }
  const auto keys = rel.key_indices();
  if (!keys.empty()) {
    std::string key_list;
    for (const auto k : keys) {
      if (!key_list.empty()) key_list += ", ";
      key_list += quote_ident(rel.columns[k].name);
    }
    cols += ", PRIMARY KEY (" + key_list + ")";
  }
  if (auto r = exec("CREATE SCHEMA IF NOT EXISTS " + quote_ident(target_ns(rel))); !r) {
    return r;
  }
  if (auto r = exec("CREATE TABLE IF NOT EXISTS " + target_relation(rel) + " (" + cols + ")");
      !r) {
    return r;
  }
  return reconcile_columns(rel);
}

std::expected<void, Error> PostgresSink::reconcile_columns(const RelationInfo& rel) {
  // DDL is never replicated; a changed Relation message is the only signal we
  // get. Additive changes propagate automatically, destructive ones pause the
  // table with remediation rather than guessing what the user meant.
  auto existing = conn_.query(
      "SELECT a.attname, format_type(a.atttypid, a.atttypmod) "
      "FROM pg_attribute a "
      "JOIN pg_class c ON c.oid = a.attrelid "
      "JOIN pg_namespace n ON n.oid = c.relnamespace "
      "WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped",
      {target_ns(rel), target_name(rel)});
  if (!existing) return std::unexpected(existing.error());

  std::map<std::string, std::string> target_columns;
  for (int i = 0; i < existing->rows(); ++i) {
    target_columns.emplace(existing->get(i, 0), existing->get(i, 1));
  }

  for (const auto& col : rel.columns) {
    const auto it = target_columns.find(col.name);
    if (it != target_columns.end()) {
      target_columns.erase(it);
      continue;
    }
    // ADD COLUMN: auto. New columns are nullable on the target — the source's
    // DEFAULT is not backfilled into existing rows, matching what logical
    // replication itself can offer.
    auto type_name = conn_.query_value(
        "SELECT format_type($1::oid, $2::int4)",
        {std::to_string(col.type_oid), std::to_string(col.typmod)});
    if (!type_name) return std::unexpected(type_name.error());
    if (auto r = exec("ALTER TABLE " + target_relation(rel) + " ADD COLUMN IF NOT EXISTS " +
                      quote_ident(col.name) + " " + *type_name);
        !r) {
      return std::unexpected(Error{
          ErrorClass::schema_drift,
          "cannot add column " + rel.qualified_name() + "." + col.name + ": " + r.error().message});
    }
  }

  // Columns left over exist on the target but not the source: the source
  // dropped them. Keep the data and stop writing to them — deleting a
  // customer's column on our own initiative is not our call.
  for (const auto& [name, type] : target_columns) {
    if (name.rfind("_lb_", 0) == 0) continue;  // our own metadata columns
    dropped_columns_[rel.oid].insert(name);
  }
  return {};
}

std::expected<void, Error> PostgresSink::ensure_staging_table(const RelationInfo& rel) {
  const auto it = staged_epoch_.find(rel.oid);
  if (it != staged_epoch_.end() && it->second == rel.epoch) return {};

  // Persistent UNLOGGED staging, TRUNCATEd per batch: no WAL for staged rows,
  // and no catalog churn from temp-table creation at batch frequency. Safe
  // because staged data is always replayable from the slot.
  std::string cols;
  for (const auto& col : rel.columns) {
    auto type_name = conn_.query_value("SELECT format_type($1::oid, $2::int4)",
                                       {std::to_string(col.type_oid),
                                        std::to_string(col.typmod)});
    if (!type_name) return std::unexpected(type_name.error());
    cols += quote_ident(col.name) + " " + *type_name + ", ";
  }
  cols += "_lb_op \"char\", _lb_lsn numeric, _lb_seq bigint, _lb_unchanged boolean[]";

  const std::string name = staging_name(rel);
  if (auto r = exec("DROP TABLE IF EXISTS " + name); !r) return r;
  if (auto r = exec("CREATE UNLOGGED TABLE " + name + " (" + cols + ")"); !r) return r;
  // Staging is write-then-truncate; autovacuum would only add work.
  if (auto r = exec("ALTER TABLE " + name + " SET (autovacuum_enabled = false)"); !r) return r;
  staged_epoch_[rel.oid] = rel.epoch;
  return {};
}

std::expected<void, Error> PostgresSink::copy_into_staging(
    const RelationInfo& rel, const std::vector<const ColumnBatch*>& batches,
    const std::vector<std::pair<std::size_t, std::size_t>>& rows) {
  const std::string sql = "COPY " + staging_name(rel) + " FROM STDIN";
  auto* raw = conn_.raw();
  PGresult* res = PQexec(raw, sql.c_str());
  if (PQresultStatus(res) != PGRES_COPY_IN) {
    Error err{ErrorClass::sink_apply, PQresultErrorMessage(res)};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  PQclear(res);

  std::string line;
  for (const auto& [batch_idx, row] : rows) {
    const ColumnBatch& batch = *batches[batch_idx];
    line.clear();
    std::string mask = "{";
    for (std::size_t c = 0; c < rel.columns.size(); ++c) {
      const auto state = batch.state_at(row, c);
      if (c > 0) mask += ",";
      mask += (state == CellState::unchanged_toast) ? "t" : "f";
      // NULL and unchanged-TOAST both write \N; the mask is what tells the
      // MERGE which of the two it is.
      if (state == CellState::value) {
        line += copy_escape(batch.value_at(row, c));
      } else {
        line += "\\N";
      }
      line += "\t";
    }
    mask += "}";
    line += std::string(1, static_cast<char>(batch.op_at(row)));
    line += "\t" + std::to_string(batch.lsn_at(row).value);
    line += "\t" + std::to_string(batch.txn_seq_at(row));
    line += "\t" + mask;
    line += "\n";
    if (PQputCopyData(raw, line.data(), static_cast<int>(line.size())) <= 0) {
      return std::unexpected(Error{ErrorClass::sink_apply, PQerrorMessage(raw)});
    }
  }

  if (PQputCopyEnd(raw, nullptr) <= 0) {
    return std::unexpected(Error{ErrorClass::sink_apply, PQerrorMessage(raw)});
  }
  PGresult* final_res = PQgetResult(raw);
  const auto status = PQresultStatus(final_res);
  if (status != PGRES_COMMAND_OK) {
    Error err{ErrorClass::sink_apply, PQresultErrorMessage(final_res)};
    PQclear(final_res);
    while ((final_res = PQgetResult(raw)) != nullptr) PQclear(final_res);
    return std::unexpected(std::move(err));
  }
  PQclear(final_res);
  while ((final_res = PQgetResult(raw)) != nullptr) PQclear(final_res);
  return {};
}

std::expected<void, Error> PostgresSink::merge_relation(const RelationInfo& rel) {
  const std::string target = target_relation(rel);
  const std::string stg = staging_name(rel);
  const auto keys = rel.key_indices();
  if (keys.empty()) {
    return std::unexpected(Error{
        ErrorClass::sink_apply,
        rel.qualified_name() + " has no replica identity columns; append-only and "
                               "REPLICA IDENTITY FULL modes land in v1.0"});
  }

  std::string on_clause;
  for (const auto k : keys) {
    if (!on_clause.empty()) on_clause += " AND ";
    const auto col = quote_ident(rel.columns[k].name);
    on_clause += "t." + col + " = s." + col;
  }

  // Unchanged-TOAST protection: a column flagged in the mask keeps the target's
  // existing value instead of being overwritten with the NULL placeholder.
  std::string set_clause;
  std::string insert_cols;
  std::string insert_vals;
  for (std::size_t i = 0; i < rel.columns.size(); ++i) {
    const auto col = quote_ident(rel.columns[i].name);
    const std::string idx = std::to_string(i + 1);  // SQL arrays are 1-based
    if (!insert_cols.empty()) {
      insert_cols += ", ";
      insert_vals += ", ";
    }
    insert_cols += col;
    insert_vals += "s." + col;
    const bool is_key = rel.columns[i].is_key;
    if (is_key) continue;  // never rewrite identity columns
    if (!set_clause.empty()) set_clause += ", ";
    set_clause += col + " = CASE WHEN s._lb_unchanged[" + idx + "] THEN t." + col +
                  " ELSE s." + col + " END";
  }

  if (uses_merge()) {
    std::string sql = "MERGE INTO " + target + " t USING " + stg + " s ON " + on_clause +
                      " WHEN MATCHED AND s._lb_op = 'D' THEN DELETE";
    if (!set_clause.empty()) {
      sql += " WHEN MATCHED THEN UPDATE SET " + set_clause;
    }
    sql += " WHEN NOT MATCHED AND s._lb_op <> 'D' THEN INSERT (" + insert_cols + ") VALUES (" +
           insert_vals + ")";
    return exec(sql);
  }

  // PG13/14 fallback: delete, then update existing, then insert the rest.
  if (auto r = exec("DELETE FROM " + target + " t USING " + stg + " s WHERE " + on_clause +
                    " AND s._lb_op = 'D'");
      !r) {
    return r;
  }
  if (!set_clause.empty()) {
    if (auto r = exec("UPDATE " + target + " t SET " + set_clause + " FROM " + stg +
                      " s WHERE " + on_clause + " AND s._lb_op <> 'D'");
        !r) {
      return r;
    }
  }
  std::string key_list;
  for (const auto k : keys) {
    if (!key_list.empty()) key_list += ", ";
    key_list += quote_ident(rel.columns[k].name);
  }
  return exec("INSERT INTO " + target + " (" + insert_cols + ") SELECT " + insert_vals +
              " FROM " + stg + " s WHERE s._lb_op <> 'D' ON CONFLICT (" + key_list +
              ") DO NOTHING");
}

std::expected<ApplyStats, Error> PostgresSink::apply(const std::vector<BatchPtr>& batches) {
  ApplyStats stats;
  stats.watermark = watermark_;
  if (batches.empty()) return stats;

  // Replay guard: anything at or below the durable watermark has already been
  // applied (the slot may re-deliver it after a crash on either side).
  //
  // `stream_watermark` tracks the position of everything in this group, applied
  // or not. In resync mode the stream still carries every published relation and
  // we drop all but one — but the position has to move past them anyway, or a
  // catch-up on a busy database never converges.
  Lsn stream_watermark = watermark_;
  std::vector<const ColumnBatch*> live;
  for (const auto& b : batches) {
    if (b->empty()) continue;
    if (b->last_lsn().value > stream_watermark.value) stream_watermark = b->last_lsn();
    if (b->last_lsn().value <= watermark_.value) continue;
    if (!applies(b->relation())) continue;
    live.push_back(b.get());
  }
  if (live.empty()) {
    // Nothing here is ours. Safe to record the position on its own: there is no
    // data of ours to keep it company, exactly as on the idle path.
    if (stream_watermark.value > watermark_.value) {
      if (auto r = advance_watermark(stream_watermark); !r) return std::unexpected(r.error());
      stats.watermark = watermark_;
    }
    return stats;
  }

  // Group by relation, preserving arrival (commit) order within each.
  std::vector<std::uint32_t> relation_order;
  std::map<std::uint32_t, std::vector<std::size_t>> by_relation;
  for (std::size_t i = 0; i < live.size(); ++i) {
    const auto oid = live[i]->relation().oid;
    if (by_relation.find(oid) == by_relation.end()) relation_order.push_back(oid);
    by_relation[oid].push_back(i);
    stats.rows_in += live[i]->rows();
  }

  if (auto r = exec("BEGIN"); !r) return std::unexpected(r.error());
  // Match native logical replication: do not fire user triggers or enforce FKs
  // during apply. Best-effort — it needs elevated privileges on some servers.
  (void)exec("SET LOCAL session_replication_role = 'replica'");

  Lsn new_watermark = stream_watermark;
  std::uint64_t last_batch_id = 0;

  for (const auto oid : relation_order) {
    const auto& batch_indices = by_relation[oid];
    const RelationInfo& rel = live[batch_indices.front()]->relation();

    // Re-run on every batch: the relation may have evolved since the last
    // one, and the target has to grow before rows referencing new columns
    // arrive.
    if (auto r = ensure_target_table(rel); !r) {
      (void)exec("ROLLBACK");
      return std::unexpected(r.error());
    }
    if (auto r = ensure_staging_table(rel); !r) {
      (void)exec("ROLLBACK");
      return std::unexpected(r.error());
    }

    // Per-PK dedup, keep-last in (lsn, txn_seq) order. Mandatory: MERGE errors
    // with "cannot affect row a second time" on duplicate keys.
    const auto keys = rel.key_indices();
    std::map<std::string, std::pair<std::size_t, std::size_t>> latest;
    for (const auto bi : batch_indices) {
      const ColumnBatch& batch = *live[bi];
      for (std::size_t row = 0; row < batch.rows(); ++row) {
        if (keys.empty()) {
          (void)exec("ROLLBACK");
          return std::unexpected(Error{
              ErrorClass::sink_apply,
              rel.qualified_name() + " has no replica identity; cannot apply changes"});
        }
        latest[pk_key(batch, row, keys)] = {bi, row};
        if (batch.lsn_at(row).value > new_watermark.value) new_watermark = batch.lsn_at(row);
      }
      last_batch_id = batch.batch_id();
    }

    // std::map already yields keys in sorted order, so staged rows land
    // PK-ordered: the MERGE probes the target btree ascending instead of
    // randomly (DESIGN §9 step 2).
    std::vector<std::pair<std::size_t, std::size_t>> rows;
    rows.reserve(latest.size());
    for (const auto& [key, loc] : latest) rows.push_back(loc);
    stats.rows_applied += rows.size();

    if (auto r = exec("TRUNCATE " + staging_name(rel)); !r) {
      (void)exec("ROLLBACK");
      return std::unexpected(r.error());
    }
    if (auto r = copy_into_staging(rel, live, rows); !r) {
      (void)exec("ROLLBACK");
      return std::unexpected(r.error());
    }
    if (auto r = merge_relation(rel); !r) {
      (void)exec("ROLLBACK");
      return std::unexpected(r.error());
    }
  }

  // The watermark is written in the SAME transaction as the data: they cannot
  // disagree, which is what makes replay idempotent (DESIGN §8).
  {
    auto res = conn_.query(
        "INSERT INTO lightbytes.apply_progress "
        "  (pipeline_id, last_applied_commit_lsn, last_batch_id, updated_at) "
        "VALUES ($1, $2::pg_lsn, $3, now()) "
        "ON CONFLICT (pipeline_id) DO UPDATE SET "
        "  last_applied_commit_lsn = EXCLUDED.last_applied_commit_lsn, "
        "  last_batch_id = EXCLUDED.last_batch_id, updated_at = now()",
        {pipeline_id_, new_watermark.to_string(), std::to_string(last_batch_id)});
    if (!res) {
      (void)exec("ROLLBACK");
      return std::unexpected(res.error());
    }
  }

  if (auto r = exec("COMMIT"); !r) {
    (void)exec("ROLLBACK");
    return std::unexpected(r.error());
  }

  watermark_ = new_watermark;
  stats.batches = live.size();
  stats.watermark = new_watermark;
  return stats;
}

}  // namespace lb::sink
