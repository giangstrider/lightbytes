#include "lb/mysql/source.hpp"

#include <cstdio>
#include <utility>

#include "lb/check.hpp"
#include "lb/mysql_binlog/types.hpp"

namespace lb::mysql {
namespace {

// A stable relation id from the qualified name. The table map id cannot be used:
// MySQL reassigns it freely — after a FLUSH TABLES the same table gets a different
// one — so keying the cache on it would bump the epoch for no reason and lose the
// association across a rotation.
std::uint32_t relation_id_for(const std::string& database, const std::string& table) {
  std::uint64_t h = 1469598103934665603ULL;  // FNV-1a
  for (const char c : database + "." + table) {
    h ^= static_cast<unsigned char>(c);
    h *= 1099511628211ULL;
  }
  // Folded to 32 bits because that is what RelationInfo carries. A collision would
  // merge two tables, so it is XOR-folded rather than truncated.
  return static_cast<std::uint32_t>((h >> 32) ^ (h & 0xFFFFFFFFULL));
}

// MySQL type code -> the portable logical type. Only what the decoders support; the
// rest travel as text under `source_native`, exactly as unmapped Postgres types do.
LogicalType logical_for(std::uint8_t type, std::uint16_t metadata, bool is_unsigned) {
  switch (type) {
    // TINYINT is int16 either way: signed spans -128..127 and unsigned 0..255, and
    // neither fits a narrower portable kind.
    case 1: return {LogicalKind::int16, 0, 0};  // TINYINT
    // Unsigned widens by one kind at every width: 65535 does not fit int16, and
    // BIGINT UNSIGNED tops out at 18446744073709551615, which needs decimal.
    case 2: return {is_unsigned ? LogicalKind::int32 : LogicalKind::int16, 0, 0};  // SMALLINT
    case 9: return {LogicalKind::int32, 0, 0};                                     // MEDIUMINT
    case 3: return {is_unsigned ? LogicalKind::int64 : LogicalKind::int32, 0, 0};  // INT
    case 8: return {is_unsigned ? LogicalKind::decimal : LogicalKind::int64, 0, 0};  // BIGINT
    case 4: return {LogicalKind::float32, 0, 0};
    case 5: return {LogicalKind::float64, 0, 0};
    case 246: return {LogicalKind::decimal, (metadata >> 8) & 0xFF, metadata & 0xFF};
    case 10: return {LogicalKind::date, 0, 0};
    case 18: return {LogicalKind::timestamp, 0, 0};    // DATETIME2
    case 17: return {LogicalKind::timestamptz, 0, 0};  // TIMESTAMP2 — an instant
    // TIME2. NOT LogicalKind::time: MySQL's TIME is a signed duration spanning
    // -838:59:59 to 838:59:59, not a time of day, and a destination time-of-day type
    // rejects both the sign and anything past 24 hours. `interval` is the honest
    // mapping, and it accepts MySQL's own rendering verbatim.
    case 19: return {LogicalKind::interval, 0, 0};
    case 15: case 253: return {LogicalKind::string, metadata, 0};
    case 254: return {LogicalKind::string, 0, 0};
    case 249: case 250: case 251: case 252: return {LogicalKind::string, 0, 0};
    default: return {LogicalKind::source_native, 0, 0};
  }
}

}  // namespace

std::expected<std::unique_ptr<MySqlSource>, Error> MySqlSource::open(const SourceMysql& cfg,
                                                                    const TablesConfig& tables,
                                                                    bool verbose,
                                                                    bool for_resync) {
  return std::unique_ptr<MySqlSource>(new MySqlSource(cfg, tables, verbose, for_resync));
}

bool MySqlSource::selected(const std::string& database, const std::string& table) const {
  // The binlog is server-wide, so selection is entirely client-side — unlike a
  // Postgres publication, there is nothing to ask the server to filter.
  //
  // The server's own schemas are never selectable, whatever the config says. They are
  // written to the binlog like any other table (a container's timezone-table load is
  // ~14000 events of it), they use types this decoder deliberately refuses, and
  // replicating them into a destination is never what an include pattern like `%` meant.
  for (const char* system_db : {"mysql", "sys", "performance_schema", "information_schema"}) {
    if (database == system_db) return false;
  }
  return table_selected(tables_, database + "." + table);
}

const RelationInfo* MySqlSource::resolve_relation(const mysql_binlog::TableMapEvent& map) {
  RelationDescriptor desc;
  desc.source = SourceKind::mysql;
  desc.rel_id = relation_id_for(map.database, map.table);
  desc.ns = map.database;
  desc.name = map.table;
  desc.replident = 'i';  // MySQL requires a key; which columns is decided below

  desc.columns.reserve(map.column_types.size());
  for (std::size_t c = 0; c < map.column_types.size(); ++c) {
    ColumnDescriptor col;
    col.name = c < map.column_names.size() ? map.column_names[c] : "col" + std::to_string(c);
    col.source_type_id = map.column_types[c];
    col.source_type_mod = static_cast<std::int32_t>(map.column_metadata[c]);
    const bool is_unsigned = c < map.unsigned_flag.size() && map.unsigned_flag[c];
    col.logical = logical_for(map.column_types[c], map.column_metadata[c], is_unsigned);
    // The primary key comes from the optional metadata when present. Without it
    // nothing here can identify a row, which the caller reports rather than guessing
    // that the first column is the key.
    col.is_key = false;
    desc.columns.push_back(std::move(col));
  }
  for (const auto k : map.primary_key) {
    if (k < desc.columns.size()) desc.columns[k].is_key = true;
  }

  const auto [info, change] = relations_.apply(desc);
  if (change == RelationChange::evolved) {
    // A shape change seals whatever is open for that relation, the same contract as
    // a re-sent pgoutput Relation message.
    open_.erase(info->oid);
  }
  return info;
}

std::expected<source::StartInfo, Error> MySqlSource::start(const Position& resume_from,
                                                           const std::atomic<bool>& stop) {
  (void)stop;
  ConnConfig conn_cfg;
  conn_cfg.host = cfg_.host;
  conn_cfg.port = cfg_.port;
  conn_cfg.user = cfg_.user;
  conn_cfg.password = cfg_.password;
  conn_cfg.database = cfg_.database;
  if (const auto mode = net::parse_tls_mode(cfg_.tls)) conn_cfg.tls = *mode;
  conn_cfg.tls_ca_file = cfg_.tls_ca_file;

  auto conn = Conn::connect(conn_cfg);
  if (!conn) return std::unexpected(conn.error());

  source::StartInfo info;
  if (conn->is_mariadb()) {
    return std::unexpected(Error{
        ErrorClass::source_connectivity,
        "this server reports itself as MariaDB (" + conn->server_version() +
            "), whose GTID model and binlog dialect differ from MySQL's. MySQL 8.0 or "
            "newer is required."});
  }
  if (conn->server_version_num() < 80000) {
    return std::unexpected(Error{ErrorClass::source_connectivity,
                                 "MySQL " + conn->server_version() +
                                     " is below the supported minimum (8.0), which is where "
                                     "binlog_row_metadata=FULL became available"});
  }

  // Where the log ends now: the target for --until-caught-up.
  auto executed = conn->query("SELECT @@GLOBAL.gtid_executed");
  if (!executed) return std::unexpected(executed.error());
  const auto executed_text = executed->scalar().value_or("");

  // Resume from what the destination has, not from the server's idea of anything.
  GtidSet from;
  if (!resume_from.unset()) {
    const auto parsed = GtidSet::parse(resume_from.detail());
    if (!parsed) {
      return std::unexpected(Error{ErrorClass::source_connectivity,
                                   "the destination's recorded position is not a GTID set: '" +
                                       resume_from.detail() + "'"});
    }
    from = *parsed;
    applied_ = from;
  }

  // Is the history we need still on the server? This is the MySQL analogue of a
  // slot invalidation, and it is a set operation rather than a guess about files.
  auto purged = conn->query("SELECT @@GLOBAL.gtid_purged");
  if (purged) {
    const auto purged_set = GtidSet::parse(purged->scalar().value_or(""));
    if (purged_set && !from.empty() && !from.contains_all(*purged_set)) {
      const auto missing = from.difference(*purged_set);
      return std::unexpected(Error{
          ErrorClass::slot,
          "the binlogs this pipeline needs have been purged: " + missing.to_string() +
              " is gone from the source but was never applied to the destination. Rebuild "
              "with `resync --table <name>` per table, or set [recovery] "
              "on_slot_invalidation = \"resnapshot\"."});
    }
  }

  if (verbose_) {
    char line[256];
    std::snprintf(line, sizeof(line), "mysql %s, tls %s, resuming from %s",
                  conn->server_version().c_str(), conn->tls_description().c_str(),
                  from.empty() ? "the start of the binlog" : from.to_string().c_str());
    info.notes.emplace_back(line);
  }

  auto server_id = cfg_.server_id != 0 ? cfg_.server_id : 999001u;
  if (for_resync_) {
    // A resync's catch-up runs alongside the live pipeline, so it needs its own id: MySQL
    // drops the existing dump connection the instant a second one claims the same
    // server_id, and the live pipeline dies with error 1236. The high bit is flipped rather
    // than adding 1, because ids are usually allocated sequentially and +1 is the value most
    // likely to belong to someone else. Reserve both values when provisioning.
    server_id ^= 0x8000'0000u;
    if (verbose_) {
      std::printf("resync catch-up using server_id %u (the configured id with the high bit "
                  "flipped, so it cannot evict the live pipeline's dump)\n",
                  server_id);
    }
  }
  auto stream = BinlogStream::start(std::move(*conn), server_id, from, std::chrono::seconds(30));
  if (!stream) return std::unexpected(stream.error());
  stream_ = std::move(*stream);

  // The end position is expressed as the executed set: "caught up" means having
  // applied everything the server had executed when we started.
  info.end_position = Position::mysql(0, executed_text);
  return info;
}

std::expected<void, Error> MySqlSource::stage(const RelationInfo& rel,
                                              const mysql_binlog::RowsEvent& rows,
                                              mysql_binlog::EventType type) {
  auto& batch = open_[rel.oid];
  if (!batch) batch = std::make_unique<ColumnBatch>(rel, next_batch_id_++);

  const auto append = [&](const mysql_binlog::Row& row, Op op) {
    std::vector<Cell> cells;
    cells.reserve(row.size());
    // The values are owned strings in `row`, so the spans stay valid until the batch
    // has copied them into its arena — which append() does before returning.
    for (const auto& value : row) {
      if (!value) {
        cells.push_back({.kind = CellKind::null, .data = {}});
      } else {
        cells.push_back({.kind = CellKind::text,
                         .data = std::span<const std::byte>(
                             reinterpret_cast<const std::byte*>(value->data()), value->size())});
      }
    }
    // The position is stamped at commit: a row's ordering key is its transaction's
    // commit position, which is not known until the XID arrives.
    batch->append(op, Lsn{0}, commit_ts_us_, txn_seq_++, cells);
  };

  for (const auto& change : rows.rows) {
    switch (type) {
      case mysql_binlog::EventType::write_rows:
        if (change.after) append(*change.after, Op::insert);
        break;
      case mysql_binlog::EventType::update_rows:
        // MySQL sends both images. Only the after image is applied, because the
        // destination is keyed and an upsert does not need the old values — and the
        // before image is what would be needed only if the key itself changed.
        if (change.after) append(*change.after, Op::update);
        break;
      case mysql_binlog::EventType::delete_rows:
        if (change.before) append(*change.before, Op::del);
        break;
      default:
        break;
    }
  }
  return {};
}

void MySqlSource::commit_transaction(std::vector<BatchPtr>& out) {
  if (!pending_uuid_.empty() && pending_gno_ != 0) {
    applied_.add(pending_uuid_, pending_gno_);
  } else if (verbose_) {
    // A commit boundary with no GTID means gtid_mode was not ON for it, which `check`
    // is supposed to have refused. Say so rather than silently leaving a hole.
    std::printf("commit boundary with no GTID at ordinal %llu\n",
                static_cast<unsigned long long>(stream_ ? stream_->ordinal() : 0));
  }
  // The ordering ordinal: the stream's current position, which after the XID is the
  // offset just past the commit. Everything staged in this transaction gets it, so
  // rows from one transaction sort together and after everything before them.
  // File sequence packed above the offset: an offset alone repeats on every rotation,
  // so position 100 in a new file would sort below position 5000 in the old one and the
  // sink's replay guard would silently discard live rows.
  const auto ordinal = stream_ ? stream_->ordinal() : 0;
  for (auto& [oid, batch] : open_) {
    if (!batch || batch->empty()) continue;
    batch->stamp_transaction(Lsn{ordinal}, commit_ts_us_);
    // The sink records progress, and only this source knows that a MySQL position is
    // an ordinal plus a GTID set — row ordinals alone cannot rebuild the set.
    batch->set_commit_position(Position::mysql(ordinal, applied_.to_string()));
    batch->seal();
    out.push_back(BatchPtr(batch.release()));
  }
  open_.clear();
  in_transaction_ = false;
  txn_seq_ = 0;
  pending_uuid_.clear();
  pending_gno_ = 0;
}

std::expected<source::SourceEvent, Error> MySqlSource::poll(std::chrono::milliseconds timeout) {
  source::SourceEvent out;
  if (!stream_) return std::unexpected(Error{ErrorClass::internal, "poll before start"});

  // Honouring the deadline is what keeps the pipeline's cadence: its flush timer,
  // idle-watermark advance and caught-up check all run between polls, so a source that
  // blocked here until the next event would stall all three on a quiet source.
  auto maybe = stream_->next(timeout);
  if (!maybe) return std::unexpected(maybe.error());
  if (!maybe->has_value()) return out;  // nothing arrived; the caller does its idle work
  auto& ev = *maybe;
  out.frames = 1;

  if (ev->heartbeat) return out;  // liveness only; the position already moved

  if (ev->gtid) {
    // A transaction begins. Its number is recorded now and applied at commit, so a
    // transaction that never commits never advances the position.
    pending_uuid_ = ev->gtid->uuid;
    pending_gno_ = ev->gtid->number;
    in_transaction_ = true;
    commit_ts_us_ = static_cast<std::int64_t>(ev->header.timestamp) * 1000000;
    return out;
  }

  if (ev->table_map) {
    table_maps_[ev->table_map->table_id] = *ev->table_map;
    return out;
  }

  if (ev->xid) {
    commit_transaction(out.sealed);
    return out;
  }

  if (ev->query) {
    const auto& sql = ev->query->sql;
    if (sql == "BEGIN") {
      in_transaction_ = true;
    } else {
      // COMMIT for a non-transactional engine — and every DDL statement, which MySQL
      // auto-commits and writes as a bare Query with its own GTID and no XID.
      //
      // Recording that GTID matters even though DDL stages no rows: the applied set is
      // what `COM_BINLOG_DUMP_GTID` is given on resume, and a hole in it makes the
      // server resend everything in the hole on every single restart. With most tables
      // unselected — the normal case — the holes are the bulk of the binlog.
      commit_transaction(out.sealed);
    }
    // DDL arrives here too. It is not applied — the destination's schema evolves from
    // the next TABLE_MAP, exactly as it evolves from a re-sent pgoutput Relation
    // message — but a destructive statement is worth surfacing later.
    return out;
  }

  if (!ev->rows_payload.empty()) {
    const auto phl =
        stream_->context().post_header_length(mysql_binlog::EventType::table_map);
    // The table id is the payload's first field.
    std::uint64_t table_id = 0;
    for (std::size_t i = 0; i < (phl == 6 ? 4u : 6u) && i < ev->rows_payload.size(); ++i) {
      table_id |= static_cast<std::uint64_t>(
                      std::to_integer<std::uint8_t>(ev->rows_payload[i])) << (8 * i);
    }
    const auto it = table_maps_.find(table_id);
    if (it == table_maps_.end()) {
      // A row event for a table whose map we never saw means the stream started mid
      // transaction, which GTID positioning is supposed to prevent.
      return std::unexpected(Error{ErrorClass::decode,
                                   "row event for an unmapped table id " +
                                       std::to_string(table_id)});
    }
    if (!selected(it->second.database, it->second.table)) return out;

    const auto* rel = resolve_relation(it->second);
    if (rel == nullptr) return out;
    if (rel->key_indices().empty()) {
      return std::unexpected(Error{
          ErrorClass::source_privilege,
          rel->qualified_name() +
              " has no primary key, so a change to it cannot be identified. Add a primary "
              "key, or exclude the table with [tables]."});
    }
    auto rows = mysql_binlog::decode_rows(ev->rows_payload, ev->header.type, it->second, phl);
    if (!rows) return std::unexpected(rows.error());
    if (auto r = stage(*rel, *rows, ev->header.type); !r) return std::unexpected(r.error());
  }
  return out;
}

source::SourceEvent MySqlSource::flush() {
  // Nothing is sealed outside a commit boundary: invariant 4 is not negotiable for a
  // linger timer. A long transaction stays buffered, which `buffered_rows()` reports.
  return {};
}

void MySqlSource::acknowledge(const Position&) {
  // MySQL has no slot to advance: the server retains binlogs on its own schedule, so
  // there is nothing to tell it. Retention is watched by `doctor` instead.
}

void MySqlSource::on_idle(std::chrono::steady_clock::time_point) {
  // The server's own heartbeat keeps an idle stream moving, so there is no need to
  // write anything into the source the way the Postgres heartbeat does.
}

Position MySqlSource::end_position() const {
  const auto ordinal = stream_ ? stream_->ordinal() : 0;
  return Position::mysql(ordinal, applied_.to_string());
}

std::uint64_t MySqlSource::buffered_rows() const {
  std::uint64_t n = 0;
  for (const auto& [oid, batch] : open_) {
    if (batch) n += batch->rows();
  }
  return n;
}

std::expected<void, Error> MySqlSource::finish() { return {}; }

}  // namespace lb::mysql
