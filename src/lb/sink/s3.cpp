#include "lb/sink/s3.hpp"

#include <algorithm>
#include <ctime>
#include <map>
#include <utility>

#include "lb/format/json.hpp"

namespace lb::sink {
namespace {

std::string hex16(std::uint64_t v) {
  static const char* kHex = "0123456789abcdef";
  std::string out(16, '0');
  for (int i = 15; i >= 0; --i) {
    out[static_cast<std::size_t>(i)] = kHex[v & 0xF];
    v >>= 4;
  }
  return out;
}

// Keys are flat namespaces; a name with a slash or a space in it would silently
// create directories or break a listing.
std::string key_safe(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (const char ch : s) {
    const auto c = static_cast<unsigned char>(ch);
    const bool plain = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                       c == '-' || c == '_' || c == '.';
    if (plain) {
      out.push_back(ch);
    } else {
      static const char* kHex = "0123456789ABCDEF";
      out.push_back('_');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0F]);
    }
  }
  return out;
}

std::string with_slash(std::string_view prefix) {
  if (prefix.empty()) return "";
  std::string out(prefix);
  if (out.back() != '/') out.push_back('/');
  return out;
}

std::string iso8601_now() {
  const std::time_t now = std::time(nullptr);
  std::tm tm{};
  gmtime_r(&now, &tm);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tm);
  return buf;
}

}  // namespace

std::string schema_fingerprint(const RelationInfo& rel) {
  // Name and source type of every column, in order. Renames, type changes,
  // reorderings and additions all change the digest; nothing else does.
  std::string material;
  material.reserve(rel.columns.size() * 32);
  for (const auto& col : rel.columns) {
    material += col.name;
    material.push_back('\x01');
    material += std::to_string(col.source_type_id);
    material.push_back('\x01');
    material += std::to_string(col.source_type_mod);
    material.push_back('\x02');
  }
  return sha256_hex(material).substr(0, 8);
}

std::string relation_prefix(std::string_view prefix, const RelationInfo& rel) {
  // `key=value` is Hive partition syntax, and that is deliberate: pyarrow, Spark
  // and DuckDB all surface the fingerprint as a queryable column, so a reader can
  // filter or group by shape without opening files. It also means the key becomes
  // a COLUMN NAME in the dataset, which is why it is prefixed — a source table with
  // a column called `schema` would otherwise collide with the partition column.
  // Not `_lb_schema`: Spark ignores paths beginning with an underscore.
  return with_slash(prefix) + key_safe(rel.ns) + "." + key_safe(rel.name) + "/lb_schema=" +
         schema_fingerprint(rel) + "/";
}

std::string journal_key(std::string_view prefix, const RelationInfo& rel, Lsn first, Lsn last,
                        std::uint64_t batch_id) {
  return relation_prefix(prefix, rel) + hex16(first.value) + "-" + hex16(last.value) + "-" +
         hex16(batch_id) + ".parquet";
}

std::string progress_key(std::string_view prefix, std::string_view pipeline_id) {
  return with_slash(prefix) + "_lb/progress/" + key_safe(pipeline_id) + ".json";
}

std::string progress_json(std::string_view pipeline_id, Lsn lsn, std::uint64_t batch_id,
                          std::string_view updated_at) {
  // The position is written as a decimal string, and again in the Postgres
  // "X/X" form for a human reading the object. A string because a 64-bit
  // position is not safe as a JSON number: many readers put it through a double.
  return std::string("{\"format_version\":1,\"pipeline_id\":\"") +
         format::escape(pipeline_id) + "\",\"last_applied_commit_lsn\":\"" +
         std::to_string(lsn.value) + "\",\"last_applied_commit_lsn_text\":\"" + lsn.to_string() +
         "\",\"last_batch_id\":\"" + std::to_string(batch_id) + "\",\"updated_at\":\"" +
         format::escape(updated_at) + "\"}\n";
}

std::expected<Lsn, Error> parse_progress_json(std::string_view body) {
  auto doc = format::parse(body);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the progress object is not readable JSON (" +
                                     doc.error().message +
                                     "); refusing to guess a position, because starting from zero "
                                     "would republish the entire history"});
  }
  const auto* field = doc->find("last_applied_commit_lsn");
  if (field == nullptr) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the progress object has no last_applied_commit_lsn"});
  }
  const auto value = field->as_u64();
  if (!value) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the progress object's last_applied_commit_lsn is not a position"});
  }
  return Lsn{*value};
}

std::expected<S3Sink, Error> S3Sink::open(S3Config s3, std::string prefix,
                                          std::string pipeline_id) {
  auto client = S3Client::open(std::move(s3));
  if (!client) return std::unexpected(client.error());
  return S3Sink(std::move(*client), std::move(prefix), std::move(pipeline_id));
}

std::expected<void, Error> S3Sink::ensure_metadata() {
  const auto key = progress_key(prefix_, pipeline_id_);
  auto existing = client_.get_object(key);
  if (!existing) return std::unexpected(existing.error());
  if (existing->has_value()) return {};
  // Absent: write the initial object. This doubles as the write-access check, so
  // read-only credentials fail at startup rather than after the first batch has
  // been encoded.
  return client_.put_object(key, progress_json(pipeline_id_, Lsn{0}, 0, iso8601_now()));
}

std::expected<Position, Error> S3Sink::read_watermark() {
  auto body = client_.get_object(progress_key(prefix_, pipeline_id_));
  if (!body) return std::unexpected(body.error());
  if (!body->has_value()) return Position();  // nothing applied yet
  auto lsn = parse_progress_json(**body);
  if (!lsn) return std::unexpected(lsn.error());
  watermark_ = *lsn;
  // A recorded zero means the initial object written by ensure_metadata: nothing
  // has been applied, which is a different statement from position zero.
  if (watermark_.value == 0) return Position();
  return Position::pg(watermark_);
}

std::expected<void, Error> S3Sink::write_progress(Lsn lsn, std::uint64_t batch_id) {
  auto r = client_.put_object(progress_key(prefix_, pipeline_id_),
                              progress_json(pipeline_id_, lsn, batch_id, iso8601_now()));
  if (!r) return std::unexpected(r.error());
  watermark_ = lsn;
  last_batch_id_ = batch_id;
  return {};
}

std::expected<void, Error> S3Sink::ensure_target_table(const RelationInfo&) {
  // Nothing to prepare: a key prefix springs into existence when something is
  // written under it, and the journal is self-describing.
  return {};
}

std::expected<ApplyStats, Error> S3Sink::apply(const std::vector<BatchPtr>& batches) {
  ApplyStats stats;
  stats.watermark = watermark_.value == 0 ? Position() : Position::pg(watermark_);
  if (batches.empty()) return stats;

  // Both file-staged and ClickHouse progress are Postgres-LSN-shaped throughout: the
  // object keys, the version column and the progress record all hold a bare 64-bit
  // ordinal. A MySQL position is an ordinal *plus* a GTID set, and the ordinal alone is
  // not resumable — writing it here would look like progress and lose the resume
  // information. Refuse by name rather than accept a position we cannot honour.
  for (const auto& b : batches) {
    if (b->relation().source != SourceKind::postgres) {
      return std::unexpected(Error{ErrorClass::config,
                                   "the S3 sink supports a Postgres source only: its object keys "
                                   "and progress record are Postgres-LSN-shaped, and no other "
                                   "position kind has been verified through them"});
    }
  }

  // Replay guard, same as the Postgres sink: anything at or below the recorded
  // watermark has already been published.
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
      if (auto r = write_progress(stream_watermark, last_batch_id_); !r) {
        return std::unexpected(r.error());
      }
      stats.watermark = Position::pg(watermark_);
    }
    return stats;
  }

  // Group by relation, preserving arrival order within each.
  std::vector<std::uint32_t> order;
  std::map<std::uint32_t, std::vector<const ColumnBatch*>> by_relation;
  for (const auto* b : live) {
    const auto oid = b->relation().oid;
    if (by_relation.find(oid) == by_relation.end()) order.push_back(oid);
    by_relation[oid].push_back(b);
    stats.rows_in += b->rows();
  }
  // Every row is published: the journal carries history, so there is no dedup
  // here. That is the reader's job, per the contract in the header.
  stats.rows_applied = stats.rows_in;

  Lsn new_watermark = stream_watermark;
  std::uint64_t batch_id = last_batch_id_;

  for (const auto oid : order) {
    const auto& group = by_relation[oid];
    const RelationInfo& rel = group.front()->relation();
    const auto body = journal_parquet(rel, group, NameCase::as_is);
    const auto key = journal_key(prefix_, rel, group.front()->first_lsn(),
                                 group.back()->last_lsn(), group.front()->batch_id());
    if (auto r = client_.put_object(key, body); !r) return std::unexpected(r.error());
    batch_id = group.back()->batch_id();
    for (const auto* b : group) {
      if (b->last_lsn().value > new_watermark.value) new_watermark = b->last_lsn();
    }
    ++stats.batches;
  }

  // Progress LAST. Everything above still needs to be readable as "possibly
  // duplicated, possibly incomplete" until this lands, which is exactly what the
  // reader contract says about rows above the watermark.
  if (auto r = write_progress(new_watermark, batch_id); !r) return std::unexpected(r.error());
  stats.watermark = Position::pg(new_watermark);
  return stats;
}

std::expected<void, Error> S3Sink::advance_watermark(const Position& pos) {
  if (pos.kind() != PositionKind::pg_lsn) {
    // Never silently: as_lsn() answers 0 for another kind, and 0 <= watermark_ makes
    // that a no-op that reports success.
    return std::unexpected(Error{ErrorClass::config,
                                 "the S3 sink can only record a Postgres LSN as its watermark"});
  }
  const Lsn lsn = pos.as_lsn();
  if (lsn.value <= watermark_.value) return {};
  return write_progress(lsn, last_batch_id_);
}

std::string S3Sink::describe() const {
  const auto& cfg = client_.config();
  return "S3 journal s3://" + cfg.bucket + "/" + prefix_ +
         (cfg.endpoint.empty() ? "" : " via " + cfg.endpoint);
}

}  // namespace lb::sink
