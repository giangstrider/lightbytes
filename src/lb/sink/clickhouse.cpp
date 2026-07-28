#include "lb/sink/clickhouse.hpp"

#include <algorithm>
#include <charconv>
#include <map>
#include <utility>

namespace lb::sink {
namespace {

std::string quote_ident(std::string_view name) {
  std::string out = "`";
  for (const char c : name) {
    if (c == '`') out.push_back('`');
    out.push_back(c);
  }
  out.push_back('`');
  return out;
}

std::string qualified(const std::string& database, const RelationInfo& rel) {
  // The relation's namespace goes into the table name, because ClickHouse has one
  // level of database and Postgres has schema-plus-table.
  const std::string name = rel.ns.empty() ? rel.name : rel.ns + "_" + rel.name;
  return quote_ident(database) + "." + quote_ident(name);
}

void put_varint(std::string& out, std::uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<char>(static_cast<std::uint8_t>(v) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(static_cast<std::uint8_t>(v)));
}

void put_string(std::string& out, std::string_view s) {
  put_varint(out, s.size());
  out.append(s);
}

void put_u64_le(std::string& out, std::uint64_t v) {
  for (int i = 0; i < 8; ++i) {
    out.push_back(static_cast<char>(static_cast<std::uint8_t>(v & 0xFF)));
    v >>= 8;
  }
}

std::string row_key(const ColumnBatch& batch, std::size_t row,
                    const std::vector<std::size_t>& keys) {
  std::string key;
  for (const auto col : keys) {
    key.push_back('\x01');
    if (batch.state_at(row, col) == CellState::value) key.append(batch.value_at(row, col));
  }
  return key;
}

}  // namespace

std::string ch_quote(std::string_view value) {
  std::string out = "'";
  for (const char c : value) {
    if (c == '\'' || c == '\\') out.push_back('\\');
    out.push_back(c);
  }
  out.push_back('\'');
  return out;
}

std::string target_ddl(const std::string& database, const RelationInfo& rel) {
  const auto keys = rel.key_indices();
  std::string sql = "CREATE TABLE IF NOT EXISTS " + qualified(database, rel) + " (";
  for (std::size_t c = 0; c < rel.columns.size(); ++c) {
    const bool is_key = std::find(keys.begin(), keys.end(), c) != keys.end();
    if (c > 0) sql += ", ";
    // The sorting key cannot be Nullable; everything else can be, because NULL is
    // a value the source can legitimately send.
    sql += quote_ident(rel.columns[c].name) + (is_key ? " String" : " Nullable(String)");
  }
  sql += ", `_lb_version` UInt64, `_lb_is_deleted` UInt8) ";
  // `_lb_is_deleted` makes a delete a row rather than an absence, so it can win a
  // version comparison; FINAL then drops it. Needs ClickHouse 23.2+.
  sql += "ENGINE = ReplacingMergeTree(`_lb_version`, `_lb_is_deleted`) ORDER BY (";
  for (std::size_t i = 0; i < keys.size(); ++i) {
    if (i > 0) sql += ", ";
    sql += quote_ident(rel.columns[keys[i]].name);
  }
  sql += ")";
  return sql;
}

std::string progress_ddl(const std::string& database) {
  // Latest version wins, so reading `max(...)` is always the truth even before a
  // merge has collapsed the older rows.
  return "CREATE TABLE IF NOT EXISTS " + quote_ident(database) +
         ".`lb_apply_progress` (`pipeline_id` String, `last_applied_commit_lsn` UInt64, "
         "`updated_at` DateTime64(3)) "
         "ENGINE = ReplacingMergeTree(`last_applied_commit_lsn`) ORDER BY `pipeline_id`";
}

std::string insert_sql(const std::string& database, const RelationInfo& rel,
                       const std::string& dedup_token) {
  std::string sql = "INSERT INTO " + qualified(database, rel) + " (";
  for (std::size_t c = 0; c < rel.columns.size(); ++c) {
    if (c > 0) sql += ", ";
    sql += quote_ident(rel.columns[c].name);
  }
  sql += ", `_lb_version`, `_lb_is_deleted`) ";
  if (!dedup_token.empty()) {
    sql += "SETTINGS insert_deduplication_token = " + ch_quote(dedup_token) + " ";
  }
  sql += "FORMAT RowBinary";
  return sql;
}

std::string rowbinary_encode(const RelationInfo& rel, const std::vector<CollapsedRow>& rows) {
  const auto keys = rel.key_indices();
  std::string out;
  for (const auto& row : rows) {
    for (std::size_t c = 0; c < rel.columns.size(); ++c) {
      const bool is_key = std::find(keys.begin(), keys.end(), c) != keys.end();
      const auto& cell = row.cells[c];
      if (!is_key) {
        // Nullable: one prefix byte, 1 meaning NULL.
        out.push_back(cell.has_value() ? '\0' : '\1');
        if (!cell.has_value()) continue;
      }
      put_string(out, cell.value_or(std::string{}));
    }
    put_u64_le(out, row.version);
    out.push_back(row.deleted ? '\1' : '\0');
  }
  return out;
}

std::vector<CollapsedRow> collapse_per_pk(const RelationInfo& rel,
                                          const std::vector<const ColumnBatch*>& batches) {
  const auto keys = rel.key_indices();
  const std::size_t ncols = rel.columns.size();

  struct Entry {
    CollapsedRow row;
    std::uint64_t lsn = 0;
    std::uint32_t seq = 0;
  };
  std::map<std::string, Entry> latest;

  for (const auto* batch : batches) {
    for (std::size_t r = 0; r < batch->rows(); ++r) {
      const auto key = row_key(*batch, r, keys);
      const auto lsn = batch->lsn_at(r).value;
      const auto seq = batch->txn_seq_at(r);

      auto it = latest.find(key);
      const bool newer =
          it == latest.end() || lsn > it->second.lsn || (lsn == it->second.lsn && seq >= it->second.seq);

      // Even a superseded row is worth reading first: it may carry the value a
      // later masked cell refers to.
      std::vector<std::optional<std::string>> previous;
      if (it != latest.end()) previous = it->second.row.cells;

      if (!newer) continue;

      Entry e;
      e.lsn = lsn;
      e.seq = seq;
      e.row.key = key;
      e.row.version = lsn;
      e.row.deleted = batch->op_at(r) == Op::del;
      e.row.cells.resize(ncols);
      for (std::size_t c = 0; c < ncols; ++c) {
        switch (batch->state_at(r, c)) {
          case CellState::value:
            e.row.cells[c] = std::string(batch->value_at(r, c));
            break;
          case CellState::null:
            e.row.cells[c] = std::nullopt;
            break;
          case CellState::unchanged_toast:
            // Step 1 of the trap: take it from what this key already showed us.
            // `previous` is only non-empty when that row itself had it resolved,
            // so this composes through a chain of masked updates.
            if (!previous.empty() && previous[c].has_value()) {
              e.row.cells[c] = previous[c];
            } else if (!previous.empty() && !e.row.deleted &&
                       std::find(keys.begin(), keys.end(), c) == keys.end()) {
              // Known to be NULL in the previous version — a placeholder cannot
              // refer to a NULL (nothing is stored out of line), so treat it as
              // still unresolved rather than inventing NULL.
              e.row.unresolved.push_back(c);
            } else {
              e.row.unresolved.push_back(c);
            }
            break;
        }
      }
      latest.insert_or_assign(key, std::move(e));
    }
  }

  std::vector<CollapsedRow> out;
  out.reserve(latest.size());
  for (auto& [key, entry] : latest) out.push_back(std::move(entry.row));
  return out;
}

std::string mask_lookup_sql(const std::string& database, const RelationInfo& rel,
                            const std::vector<CollapsedRow>& rows,
                            const std::vector<std::size_t>& columns) {
  const auto keys = rel.key_indices();
  std::string sql = "SELECT ";
  for (const auto k : keys) sql += quote_ident(rel.columns[k].name) + ", ";
  for (std::size_t i = 0; i < columns.size(); ++i) {
    if (i > 0) sql += ", ";
    sql += quote_ident(rel.columns[columns[i]].name);
  }
  // FINAL so the merge-time view is what we read: an unmerged older part must not
  // answer for a key whose newer version is already in.
  sql += " FROM " + qualified(database, rel) + " FINAL WHERE ";
  const bool composite = keys.size() > 1;
  if (composite) {
    sql += "(";
    for (std::size_t i = 0; i < keys.size(); ++i) {
      if (i > 0) sql += ", ";
      sql += quote_ident(rel.columns[keys[i]].name);
    }
    sql += ") IN (";
  } else {
    sql += quote_ident(rel.columns[keys.front()].name) + " IN (";
  }
  bool first = true;
  for (const auto& row : rows) {
    if (row.unresolved.empty()) continue;
    if (!first) sql += ", ";
    first = false;
    if (composite) sql += "(";
    for (std::size_t i = 0; i < keys.size(); ++i) {
      if (i > 0) sql += ", ";
      sql += ch_quote(row.cells[keys[i]].value_or(std::string{}));
    }
    if (composite) sql += ")";
  }
  sql += ") FORMAT TabSeparated";
  return sql;
}

// --- the sink ---------------------------------------------------------------

std::expected<ClickHouseSink, Error> ClickHouseSink::open(ClickHouseConfig cfg,
                                                          std::string pipeline_id) {
  if (cfg.url.empty()) return std::unexpected(Error{ErrorClass::config, "clickhouse url is required"});
  if (cfg.database.empty()) {
    return std::unexpected(Error{ErrorClass::config, "clickhouse database is required"});
  }
  return ClickHouseSink(std::move(cfg), std::move(pipeline_id));
}

std::expected<std::string, Error> ClickHouseSink::query(const std::string& sql) {
  net::HttpRequest req;
  req.method = "POST";
  req.url = cfg_.url + "/";
  req.body = sql;
  // Credentials as headers, never in the URL: a query string ends up in server
  // logs and in ClickHouse's own query_log.
  req.headers = {"X-ClickHouse-User: " + cfg_.user, "X-ClickHouse-Key: " + cfg_.password,
                 "Content-Type: text/plain; charset=utf-8"};
  auto res = net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
  if (!res) return std::unexpected(res.error());
  if (!res->ok()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "clickhouse rejected a statement (" + std::to_string(res->status) +
                                     "): " + res->body.substr(0, 400)});
  }
  return res->body;
}

std::expected<void, Error> ClickHouseSink::exec(const std::string& sql) {
  auto r = query(sql);
  if (!r) return std::unexpected(r.error());
  return {};
}

std::expected<void, Error> ClickHouseSink::insert_rows(const std::string& sql,
                                                       const std::string& body) {
  net::HttpRequest req;
  req.method = "POST";
  req.url = cfg_.url + "/?query=" + [&] {
    // Percent-encode the statement for the query parameter; the body is the data.
    std::string out;
    for (const char ch : sql) {
      const auto c = static_cast<unsigned char>(ch);
      const bool plain = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                         (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~';
      if (plain) {
        out.push_back(ch);
      } else {
        static const char* kHex = "0123456789ABCDEF";
        out.push_back('%');
        out.push_back(kHex[c >> 4]);
        out.push_back(kHex[c & 0x0F]);
      }
    }
    return out;
  }();
  req.body = body;
  req.headers = {"X-ClickHouse-User: " + cfg_.user, "X-ClickHouse-Key: " + cfg_.password,
                 "Content-Type: application/octet-stream"};
  req.timeout_seconds = net::upload_timeout_seconds(body.size());
  auto res = net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
  if (!res) return std::unexpected(res.error());
  if (!res->ok()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "clickhouse rejected an insert (" + std::to_string(res->status) +
                                     "): " + res->body.substr(0, 400)});
  }
  return {};
}

std::expected<void, Error> ClickHouseSink::ensure_metadata() {
  if (auto r = exec("CREATE DATABASE IF NOT EXISTS " + quote_ident(cfg_.database)); !r) return r;
  return exec(progress_ddl(cfg_.database));
}

std::expected<Position, Error> ClickHouseSink::read_watermark() {
  auto body = query("SELECT max(`last_applied_commit_lsn`) FROM " + quote_ident(cfg_.database) +
                    ".`lb_apply_progress` WHERE `pipeline_id` = " + ch_quote(pipeline_id_) +
                    " FORMAT TabSeparated");
  if (!body) return std::unexpected(body.error());
  std::string text = *body;
  while (!text.empty() && (text.back() == '\n' || text.back() == '\r')) text.pop_back();
  if (text.empty()) return Position();
  std::uint64_t value = 0;
  const auto* first = text.data();
  if (std::from_chars(first, first + text.size(), value).ec != std::errc{}) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "clickhouse returned an unreadable watermark '" + text + "'"});
  }
  watermark_ = Lsn{value};
  if (value == 0) return Position();
  return Position::pg(watermark_);
}

std::expected<void, Error> ClickHouseSink::ensure_target_table(const RelationInfo& rel) {
  const auto it = created_epoch_.find(rel.oid);
  if (it != created_epoch_.end() && it->second == rel.epoch) return {};
  if (rel.key_indices().empty()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 rel.qualified_name() +
                                     " has no replica identity; the ClickHouse sink needs one for "
                                     "the sorting key that deduplication depends on"});
  }
  if (auto r = exec(target_ddl(cfg_.database, rel)); !r) return r;
  // Additive evolution: a column the target does not have yet.
  for (const auto& col : rel.columns) {
    const auto keys = rel.key_indices();
    const bool is_key = std::any_of(keys.begin(), keys.end(), [&](std::size_t k) {
      return rel.columns[k].name == col.name;
    });
    (void)exec("ALTER TABLE " + qualified(cfg_.database, rel) + " ADD COLUMN IF NOT EXISTS " +
               quote_ident(col.name) + (is_key ? " String" : " Nullable(String)"));
  }
  created_epoch_[rel.oid] = rel.epoch;
  return {};
}

std::expected<void, Error> ClickHouseSink::resolve_from_target(const RelationInfo& rel,
                                                               std::vector<CollapsedRow>& rows) {
  // Which columns are still masked anywhere in this group.
  std::vector<std::size_t> columns;
  for (const auto& row : rows) {
    for (const auto c : row.unresolved) {
      if (std::find(columns.begin(), columns.end(), c) == columns.end()) columns.push_back(c);
    }
  }
  if (columns.empty()) return {};
  std::sort(columns.begin(), columns.end());

  auto body = query(mask_lookup_sql(cfg_.database, rel, rows, columns));
  if (!body) return std::unexpected(body.error());

  // TabSeparated: key columns, then the requested columns, in the order asked for.
  const auto keys = rel.key_indices();
  std::map<std::string, std::vector<std::string>> found;
  std::size_t pos = 0;
  while (pos < body->size()) {
    const auto eol = body->find('\n', pos);
    const auto line = body->substr(pos, eol == std::string::npos ? std::string::npos : eol - pos);
    pos = eol == std::string::npos ? body->size() : eol + 1;
    if (line.empty()) continue;
    std::vector<std::string> fields;
    std::size_t fp = 0;
    while (true) {
      const auto tab = line.find('\t', fp);
      fields.push_back(line.substr(fp, tab == std::string::npos ? std::string::npos : tab - fp));
      if (tab == std::string::npos) break;
      fp = tab + 1;
    }
    if (fields.size() < keys.size() + columns.size()) continue;
    std::string key;
    for (std::size_t i = 0; i < keys.size(); ++i) {
      key.push_back('\x01');
      key.append(fields[i]);
    }
    found[key] = std::vector<std::string>(fields.begin() + static_cast<long>(keys.size()),
                                         fields.end());
  }

  for (auto& row : rows) {
    if (row.unresolved.empty()) continue;
    const auto it = found.find(row.key);
    std::vector<std::size_t> still;
    for (const auto c : row.unresolved) {
      const auto slot = std::find(columns.begin(), columns.end(), c) - columns.begin();
      if (it != found.end() && static_cast<std::size_t>(slot) < it->second.size()) {
        // TabSeparated renders NULL as \N; a placeholder cannot refer to a NULL,
        // so that answer is not usable and the cell stays unresolved.
        const auto& value = it->second[static_cast<std::size_t>(slot)];
        if (value != "\\N") {
          row.cells[c] = value;
          continue;
        }
      }
      still.push_back(c);
    }
    row.unresolved = std::move(still);
    if (!row.unresolved.empty()) {
      return std::unexpected(Error{
          ErrorClass::sink_apply,
          rel.qualified_name() + " sent an unchanged-TOAST column for a row the destination does "
          "not have, so its value exists nowhere this sink can reach. Inserting NULL would "
          "overwrite real data, so this stops instead. Rebuild the table with `resync --table " +
              rel.qualified_name() + "`, or set REPLICA IDENTITY FULL on the source so full rows "
              "are sent."});
    }
  }
  return {};
}

std::expected<void, Error> ClickHouseSink::write_progress(Lsn lsn) {
  const auto sql = "INSERT INTO " + quote_ident(cfg_.database) +
                   ".`lb_apply_progress` (`pipeline_id`, `last_applied_commit_lsn`, `updated_at`) "
                   "VALUES (" + ch_quote(pipeline_id_) + ", " + std::to_string(lsn.value) + ", now64(3))";
  if (auto r = exec(sql); !r) return r;
  watermark_ = lsn;
  return {};
}

std::expected<ApplyStats, Error> ClickHouseSink::apply(const std::vector<BatchPtr>& batches) {

  // Both file-staged and ClickHouse progress are Postgres-LSN-shaped throughout: the
  // object keys, the version column and the progress record all hold a bare 64-bit
  // ordinal. A MySQL position is an ordinal *plus* a GTID set, and the ordinal alone is
  // not resumable — writing it here would look like progress and lose the resume
  // information. Refuse by name rather than accept a position we cannot honour.
  for (const auto& b : batches) {
    if (b->relation().source != SourceKind::postgres) {
      return std::unexpected(
          Error{ErrorClass::config,
                "the ClickHouse sink supports a Postgres source only: _lb_version is a "
                "Postgres LSN and no other position kind has been verified through it"});
    }
  }
  ApplyStats stats;
  stats.watermark = watermark_.value == 0 ? Position() : Position::pg(watermark_);
  if (batches.empty()) return stats;

  Lsn stream_watermark = watermark_;
  std::vector<const ColumnBatch*> live;
  for (const auto& b : batches) {
    if (b->empty()) continue;
    if (b->last_lsn().value > stream_watermark.value) stream_watermark = b->last_lsn();
    if (b->last_lsn().value <= watermark_.value) continue;
    live.push_back(b.get());
  }
  if (live.empty()) {
    if (stream_watermark.value > watermark_.value) {
      if (auto r = write_progress(stream_watermark); !r) return std::unexpected(r.error());
      stats.watermark = Position::pg(watermark_);
    }
    return stats;
  }

  std::vector<std::uint32_t> order;
  std::map<std::uint32_t, std::vector<const ColumnBatch*>> by_relation;
  for (const auto* b : live) {
    const auto oid = b->relation().oid;
    if (by_relation.find(oid) == by_relation.end()) order.push_back(oid);
    by_relation[oid].push_back(b);
    stats.rows_in += b->rows();
  }

  Lsn new_watermark = stream_watermark;
  for (const auto oid : order) {
    const auto& group = by_relation[oid];
    const RelationInfo& rel = group.front()->relation();
    if (auto r = ensure_target_table(rel); !r) return std::unexpected(r.error());

    auto rows = collapse_per_pk(rel, group);
    // Before anything is inserted: no placeholder may reach a ReplacingMergeTree.
    if (auto r = resolve_from_target(rel, rows); !r) return std::unexpected(r.error());

    const auto token = rel.qualified_name() + ":" + std::to_string(group.front()->first_lsn().value) +
                       ":" + std::to_string(group.back()->last_lsn().value) + ":" +
                       std::to_string(group.front()->batch_id());
    if (auto r = insert_rows(insert_sql(cfg_.database, rel, token),
                             rowbinary_encode(rel, rows));
        !r) {
      return std::unexpected(r.error());
    }
    stats.rows_applied += rows.size();
    ++stats.batches;
    for (const auto* b : group) {
      if (b->last_lsn().value > new_watermark.value) new_watermark = b->last_lsn();
    }
  }

  // Data first, progress last — the same substitute for atomicity the object-store
  // sink makes, and safe for the same reason: a replay re-inserts rows with the
  // same key and version, which the engine converges to one.
  if (auto r = write_progress(new_watermark); !r) return std::unexpected(r.error());
  stats.watermark = Position::pg(new_watermark);
  return stats;
}

std::expected<void, Error> ClickHouseSink::advance_watermark(const Position& pos) {
  if (pos.kind() != PositionKind::pg_lsn) {
    return std::unexpected(
        Error{ErrorClass::config,
              "the ClickHouse sink can only record a Postgres LSN as its watermark"});
  }
  const Lsn lsn = pos.as_lsn();
  if (lsn.value <= watermark_.value) return {};
  return write_progress(lsn);
}

std::string ClickHouseSink::describe() const {
  return "ClickHouse " + cfg_.url + " database " + cfg_.database + " (ReplacingMergeTree)";
}

}  // namespace lb::sink
