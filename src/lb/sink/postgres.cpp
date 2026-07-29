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

std::vector<StagedRow> dedup_staged_rows(const RelationInfo& rel,
                                         const std::vector<const ColumnBatch*>& batches,
                                         const std::vector<std::size_t>& batch_indices) {
  const auto keys = rel.key_indices();
  const std::size_t ncols = rel.columns.size();
  std::map<std::string, StagedRow> latest;

  for (const auto bi : batch_indices) {
    const ColumnBatch& batch = *batches[bi];
    for (std::size_t row = 0; row < batch.rows(); ++row) {
      StagedRow staged{bi, row, {}};
      const auto key = pk_key(batch, row, keys);
      const auto it = latest.find(key);
      if (it == latest.end()) {
        latest.emplace(std::move(key), std::move(staged));
        continue;
      }
      // Keeping the last row is not enough on its own. An unchanged-TOAST cell
      // means "the value the destination already has", which is only true if no
      // row being dropped here changed it. When one did — a rewrite followed by
      // an update that left the column alone, or an insert followed by any
      // update — the value lives solely in the discarded row, and resolving the
      // cell against the destination yields a stale value, or NULL when the row
      // is new to the destination. So the survivor inherits a source for every
      // cell it cannot speak for.
      const StagedRow& prev = it->second;
      for (std::size_t c = 0; c < ncols; ++c) {
        if (batch.state_at(row, c) != CellState::unchanged_toast) continue;
        // Whatever the previous row could speak for, this one inherits. If it
        // was unchanged-TOAST there too, nothing better is known and the mask
        // still resolves the cell against the destination.
        const auto [pb, pr] = prev.source_of(c);
        if (batches[pb]->state_at(pr, c) != CellState::unchanged_toast) {
          staged.cells.push_back({c, pb, pr});
        }
      }
      it->second = std::move(staged);
    }
  }

  // std::map already yields keys in sorted order, so staged rows land
  // PK-ordered: the MERGE probes the target btree ascending instead of randomly
  // (DESIGN §9 step 2).
  std::vector<StagedRow> rows;
  rows.reserve(latest.size());
  for (auto& [key, staged] : latest) rows.push_back(std::move(staged));
  return rows;
}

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

std::string_view apply_progress_ddl() {
  return "CREATE TABLE IF NOT EXISTS lightbytes.apply_progress ("
         "  pipeline_id text PRIMARY KEY,"
         "  last_applied_commit_lsn pg_lsn,"
         "  position_kind smallint NOT NULL DEFAULT 1,"
         "  last_applied_position text,"
         // The comparison key, in whatever space the source uses. Separate from the
         // typed pg_lsn column because that column only means anything for a Postgres
         // source — comparing a MySQL ordinal as a pg_lsn is what silently dropped rows.
         "  last_applied_ordinal numeric,"
         "  last_batch_id bigint NOT NULL DEFAULT 0,"
         "  updated_at timestamptz NOT NULL DEFAULT now())";
}

std::expected<void, Error> PostgresSink::ensure_metadata() {
  if (auto r = exec("CREATE SCHEMA IF NOT EXISTS lightbytes"); !r) return r;
  // `last_applied_commit_lsn` stays typed and stays the column this sink reads:
  // a Postgres source has a pg_lsn watermark and there is nothing to gain by
  // rendering it as text. The kind-tagged text columns are what a source with a
  // position pg_lsn cannot hold will use.
  if (auto r = exec(std::string(apply_progress_ddl())); !r) return r;
  return migrate_metadata();
}

// Brings a pre-existing progress table up to the current shape.
//
// Guarded by a catalog probe rather than run unconditionally, because ALTER TABLE
// takes ACCESS EXCLUSIVE: a resync starts a second process that calls this while
// the live pipeline is mid-apply, and an unconditional ALTER would queue behind
// it and block every reader in the meantime. Migrating from the startup path at
// all is deliberate — recovery is the startup path (invariant 5), and so is
// upgrade; there is no separate migrate command to forget to run.
std::expected<void, Error> PostgresSink::migrate_metadata() {
  auto probe = conn_.query(
      "SELECT 1 FROM information_schema.columns "
      "WHERE table_schema = 'lightbytes' AND table_name = 'apply_progress' "
      "  AND column_name = 'last_applied_ordinal'");
  if (!probe) return std::unexpected(probe.error());
  if (probe->rows() > 0) return {};

  if (auto r = exec("ALTER TABLE lightbytes.apply_progress "
                    "  ADD COLUMN IF NOT EXISTS position_kind smallint NOT NULL DEFAULT 1, "
                    "  ADD COLUMN IF NOT EXISTS last_applied_position text, "
                    "  ADD COLUMN IF NOT EXISTS last_applied_ordinal numeric");
      !r) {
    return r;
  }
  // A source whose position is not a pg_lsn cannot fill the typed column, so it
  // stops being mandatory. Existing Postgres pipelines keep writing it.
  if (auto r = exec("ALTER TABLE lightbytes.apply_progress "
                    "  ALTER COLUMN last_applied_commit_lsn DROP NOT NULL");
      !r) {
    return r;
  }
  // Backfill, so the text column is authoritative from the first restart rather
  // than from the first apply.
  // Backfill both the text form and the ordinal. A Postgres LSN's ordinal is the
  // 64-bit value itself, which `pg_lsn - '0/0'` yields as a numeric.
  return exec("UPDATE lightbytes.apply_progress "
              "   SET last_applied_position = "
              "         coalesce(last_applied_position, last_applied_commit_lsn::text), "
              "       last_applied_ordinal = "
              "         coalesce(last_applied_ordinal, "
              "                  (last_applied_commit_lsn - '0/0'::pg_lsn)::numeric) "
              " WHERE last_applied_commit_lsn IS NOT NULL");
}

// The destination type for a column.
//
// Same-family pairs ask the destination to render the source's own type OID, which is
// exact and needs no mapping. A source from another family has no Postgres OID at all
// — `format_type(3, ...)` on a MySQL type code yields `???` — so its column comes from
// the portable logical type instead. That is the branch the logical-type layer exists
// for, written now that there is a caller rather than speculatively.
std::expected<std::string, Error> PostgresSink::column_type(const RelationInfo& rel,
                                                           const ColumnDescriptor& col) {
  if (rel.source == SourceKind::postgres) {
    auto rendered = conn_.query_value("SELECT format_type($1::oid, $2::int4)",
                                      {std::to_string(col.source_type_id),
                                       std::to_string(col.source_type_mod)});
    if (!rendered) return std::unexpected(rendered.error());
    return *rendered;
  }
  switch (col.logical.kind) {
    case LogicalKind::boolean: return std::string("boolean");
    case LogicalKind::int16: return std::string("smallint");
    case LogicalKind::int32: return std::string("integer");
    case LogicalKind::int64: return std::string("bigint");
    case LogicalKind::float32: return std::string("real");
    case LogicalKind::float64: return std::string("double precision");
    case LogicalKind::decimal:
      // An unconstrained numeric rather than numeric(0,0), which would be a
      // zero-width column.
      if (col.logical.precision <= 0) return std::string("numeric");
      return "numeric(" + std::to_string(col.logical.precision) + "," +
             std::to_string(col.logical.scale) + ")";
    case LogicalKind::string:
      // Deliberately `text` even when a length is known: a source-side length limit is
      // not a destination constraint worth enforcing, and a value that grew after a
      // schema change would otherwise fail to apply.
      return std::string("text");
    case LogicalKind::binary: return std::string("bytea");
    case LogicalKind::date: return std::string("date");
    case LogicalKind::time: return std::string("time");
    case LogicalKind::timestamp: return std::string("timestamp");
    case LogicalKind::timestamptz: return std::string("timestamptz");
    case LogicalKind::interval: return std::string("interval");
    case LogicalKind::uuid: return std::string("uuid");
    case LogicalKind::json: return std::string("jsonb");
    case LogicalKind::source_native:
      // No portable mapping. Text holds the value losslessly because that is how it
      // arrived, and narrowing it would be a guess.
      return std::string("text");
  }
  return std::string("text");
}

PositionKind PostgresSink::space_for(SourceKind source) {
  switch (source) {
    case SourceKind::postgres: return PositionKind::pg_lsn;
    case SourceKind::mysql: return PositionKind::mysql_binlog;
  }
  return PositionKind::none;
}

std::string PostgresSink::describe() const {
  return "PostgreSQL " + std::to_string(server_version_ / 10000) + " (" +
         (uses_merge() ? "MERGE" : "DELETE/UPDATE/INSERT") + ")";
}

std::expected<Position, Error> PostgresSink::read_watermark() {
  // The kind is read with the position, not assumed: a position is only meaningful
  // within its own space, and interpreting one space's number as another's is what
  // made rows vanish rather than fail.
  auto res = conn_.query(
      "SELECT position_kind, last_applied_position, last_applied_commit_lsn::text "
      "FROM lightbytes.apply_progress WHERE pipeline_id = $1",
      {pipeline_id_});
  if (!res) return std::unexpected(res.error());
  if (res->rows() == 0) {
    watermark_ = Position();
    return watermark_;
  }
  const auto kind_text = std::string(res->get(0, 0));
  const auto text = std::string(res->get(0, 1));
  const auto legacy = std::string(res->get(0, 2));

  // A row written before the position columns existed carries only the typed pg_lsn.
  const auto source_text = text.empty() ? legacy : text;
  if (source_text.empty()) {
    watermark_ = Position();
    return watermark_;
  }
  int kind_value = 1;  // pre-migration rows are Postgres positions by construction
  if (!kind_text.empty()) {
    const auto* first = kind_text.data();
    (void)std::from_chars(first, first + kind_text.size(), kind_value);
  }
  const auto parsed = Position::parse(static_cast<PositionKind>(kind_value), source_text);
  if (!parsed) {
    return std::unexpected(Error{
        ErrorClass::sink_apply,
        "apply_progress holds an unreadable position '" + source_text + "' of kind " +
            std::to_string(kind_value) + " for pipeline '" + pipeline_id_ +
            "'; refusing to guess, because a wrong position either replays history or "
            "discards rows"});
  }
  watermark_ = *parsed;
  space_ = watermark_.kind();
  if (watermark_.ordinal() == 0 && watermark_.detail().empty()) return Position();
  return watermark_;
}

std::expected<void, Error> PostgresSink::advance_watermark(const Position& pos) {
  if (pos.unset()) return {};
  if (space_ != PositionKind::none && pos.kind() != space_) {
    return std::unexpected(Error{
        ErrorClass::internal,
        "refusing to record a position of kind " +
            std::to_string(static_cast<int>(pos.kind())) + " over one of kind " +
            std::to_string(static_cast<int>(space_)) +
            ": positions from different sources are not comparable"});
  }
  space_ = pos.kind();
  if (!watermark_.unset() && pos.ordinal() <= watermark_.ordinal()) return {};
  const Lsn lsn{pos.ordinal()};
  // One statement, so it is its own transaction — there is no data to keep it
  // company. GREATEST makes the row monotonic even if two processes race here
  // during a handover: a watermark that moved backwards would re-apply data.
  auto res = conn_.query(
      "INSERT INTO lightbytes.apply_progress "
      "  (pipeline_id, last_applied_commit_lsn, position_kind, last_applied_position, "
      "   last_applied_ordinal, last_batch_id, updated_at) "
      // The typed pg_lsn column is written only for a Postgres source: for any other
      // space it would be a number in the wrong units, and reading it back as an LSN
      // is precisely what discarded rows. The ordinal is the comparison key in every
      // space, so monotonicity is enforced on that.
      "VALUES ($1, nullif($4,'')::pg_lsn, $5, $3, $2::numeric, 0, now()) "
      "ON CONFLICT (pipeline_id) DO UPDATE SET "
      "  last_applied_commit_lsn = CASE WHEN $2::numeric >= "
      "      coalesce(lightbytes.apply_progress.last_applied_ordinal, 0) "
      "    THEN EXCLUDED.last_applied_commit_lsn "
      "    ELSE lightbytes.apply_progress.last_applied_commit_lsn END, "
      "  last_applied_position = CASE WHEN $2::numeric >= "
      "      coalesce(lightbytes.apply_progress.last_applied_ordinal, 0) "
      "    THEN EXCLUDED.last_applied_position "
      "    ELSE lightbytes.apply_progress.last_applied_position END, "
      "  last_applied_ordinal = GREATEST("
      "      coalesce(lightbytes.apply_progress.last_applied_ordinal, 0), $2::numeric), "
      "  position_kind = EXCLUDED.position_kind, "
      "  updated_at = now()",
      {pipeline_id_, std::to_string(pos.ordinal()), pos.to_string(),
       pos.kind() == PositionKind::pg_lsn ? lsn.to_string() : std::string{},
       std::to_string(static_cast<int>(pos.kind()))});
  if (!res) return std::unexpected(res.error());
  watermark_ = pos;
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
    auto type_name = column_type(rel, col);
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
    auto type_name = column_type(rel, col);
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
    auto type_name = column_type(rel, col);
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
    const std::vector<StagedRow>& rows) {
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
  for (const auto& staged : rows) {
    const ColumnBatch& batch = *batches[staged.batch];
    line.clear();
    std::string mask = "{";
    for (std::size_t c = 0; c < rel.columns.size(); ++c) {
      // Cells the surviving row cannot speak for come from the superseded row
      // that last carried a value (see StagedRow).
      const auto [cb, cr] = staged.cells.empty() ? std::pair{staged.batch, staged.row}
                                                 : staged.source_of(c);
      const ColumnBatch& src = *batches[cb];
      const auto state = src.state_at(cr, c);
      if (c > 0) mask += ",";
      mask += (state == CellState::unchanged_toast) ? "t" : "f";
      // NULL and unchanged-TOAST both write \N; the mask is what tells the
      // MERGE which of the two it is.
      if (state == CellState::value) {
        line += copy_escape(src.value_at(cr, c));
      } else {
        line += "\\N";
      }
      line += "\t";
    }
    mask += "}";
    line += std::string(1, static_cast<char>(batch.op_at(staged.row)));
    line += "\t" + std::to_string(batch.lsn_at(staged.row).value);
    line += "\t" + std::to_string(batch.txn_seq_at(staged.row));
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
  Lsn stream_watermark{watermark_.unset() ? 0 : watermark_.ordinal()};
  // The furthest position in this group, in the SOURCE's own space. A batch from a
  // non-Postgres source carries one; a Postgres batch leaves it unset because its
  // ordinal is its position.
  Position stream_position;
  std::vector<const ColumnBatch*> live;
  for (const auto& b : batches) {
    if (b->empty()) continue;
    if (b->last_lsn().value > stream_watermark.value) stream_watermark = b->last_lsn();
    if (const auto& carried = b->commit_position();
        !carried.unset() &&
        (stream_position.unset() || carried.ordinal() >= stream_position.ordinal())) {
      stream_position = carried;
    }
    // Compared as ordinals within one space. The kind check above is what makes this
    // safe: a number from another source's space is not a smaller position, it is a
    // different unit.
    if (!watermark_.unset() && b->last_lsn().value <= watermark_.ordinal()) continue;
    if (!applies(b->relation())) continue;
    live.push_back(b.get());
  }
  if (live.empty()) {
    // Nothing here is ours. Safe to record the position on its own: there is no
    // data of ours to keep it company, exactly as on the idle path.
    //
    // In the SOURCE's space, not as a bare LSN. This path is reached almost only
    // during a resync, where the stream carries every published relation and all
    // but one are dropped — so for a MySQL source it fired with a Postgres LSN
    // over a MySQL watermark and `advance_watermark` refused it, killing the
    // catch-up. It reproduced only under load, because it needs the live pipeline
    // to write to another table inside the catch-up window; locally the group was
    // usually empty or entirely ours. Same root cause as the two entries already
    // in the bug table: a position is a number *plus the space it lives in*.
    if (watermark_.unset() || stream_watermark.value > watermark_.ordinal()) {
      const Position pos =
          stream_position.unset() ? Position::pg(stream_watermark) : stream_position;
      if (auto r = advance_watermark(pos); !r) return std::unexpected(r.error());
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

    if (rel.key_indices().empty()) {
      (void)exec("ROLLBACK");
      return std::unexpected(
          Error{ErrorClass::sink_apply,
                rel.qualified_name() + " has no replica identity; cannot apply changes"});
    }
    const auto rows = dedup_staged_rows(rel, live, batch_indices);
    stats.rows_applied += rows.size();

    for (const auto bi : batch_indices) {
      const ColumnBatch& batch = *live[bi];
      for (std::size_t row = 0; row < batch.rows(); ++row) {
        if (batch.lsn_at(row).value > new_watermark.value) new_watermark = batch.lsn_at(row);
      }
      last_batch_id = batch.batch_id();
    }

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
  // The position recorded here lives in the source's own space, which the batches
  // name via their relation. Recording it as a bare LSN is what let a MySQL ordinal be
  // read back as a Postgres position.
  const auto space = space_ != PositionKind::none
                         ? space_
                         : space_for(live.front()->relation().source);
  space_ = space;
  // The batch that reached furthest carries the authoritative position for its space;
  // a Postgres source leaves it unset because its ordinal IS its position.
  Position recorded = Position::pg(new_watermark);
  for (const auto* b : live) {
    const auto& carried = b->commit_position();
    if (carried.unset()) continue;
    if (carried.ordinal() >= recorded.ordinal() || recorded.kind() != carried.kind()) {
      recorded = carried;
    }
  }
  if (space == PositionKind::mysql_binlog && recorded.kind() != space) {
    return std::unexpected(Error{
        ErrorClass::internal,
        "a batch from a MySQL source carried no commit position, so the position to "
        "record cannot be reconstructed from row ordinals alone"});
  }
  {
    auto res = conn_.query(
        "INSERT INTO lightbytes.apply_progress "
        "  (pipeline_id, last_applied_commit_lsn, position_kind, last_applied_position, "
        "   last_applied_ordinal, last_batch_id, updated_at) "
        "VALUES ($1, nullif($4,'')::pg_lsn, $5, $2, $6::numeric, $3, now()) "
        "ON CONFLICT (pipeline_id) DO UPDATE SET "
        "  last_applied_commit_lsn = EXCLUDED.last_applied_commit_lsn, "
        "  last_applied_position = EXCLUDED.last_applied_position, "
        "  last_applied_ordinal = EXCLUDED.last_applied_ordinal, "
        "  position_kind = EXCLUDED.position_kind, "
        "  last_batch_id = EXCLUDED.last_batch_id, updated_at = now()",
        {pipeline_id_, recorded.to_string(), std::to_string(last_batch_id),
         space == PositionKind::pg_lsn ? new_watermark.to_string() : std::string{},
         std::to_string(static_cast<int>(space)), std::to_string(new_watermark.value)});
    if (!res) {
      (void)exec("ROLLBACK");
      return std::unexpected(res.error());
    }
  }

  if (auto r = exec("COMMIT"); !r) {
    (void)exec("ROLLBACK");
    return std::unexpected(r.error());
  }

  watermark_ = recorded;
  stats.batches = live.size();
  stats.watermark = recorded;
  return stats;
}

}  // namespace lb::sink
