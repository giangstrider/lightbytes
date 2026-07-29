// `status`, `doctor` and the resume assessment for a MySQL source.
//
// The whole file turns on one question, which is the exact analogue of "has this
// replication slot been invalidated": **is every transaction the destination has applied
// still present in the source's binlog?** MySQL answers it with two sets rather than a
// boolean — `gtid_executed` and `gtid_purged` — and the answer is set containment, not a
// comparison, because after a failover the applied set names several servers with gaps
// and no single number can express it.
//
// The failure is also less forgiving than Postgres'. A slot holds WAL until we
// acknowledge, so a stalled pipeline shows up as retention growing on the source and
// there are intermediate states (`extended`, `unreserved`) to warn on. A binlog expires
// on a timer whatever we do: there is "fine" and there is "the transactions are gone".

#include <cstdlib>

#include "lb/mysql/binlog_stream.hpp"
#include "lb/mysql/gtid.hpp"
#include "lb/mysql/preflight.hpp"
#include "lb/sink/sink.hpp"
#include "lb/status.hpp"

namespace lb::mysql {
namespace {

ConnConfig conn_config(const SourceMysql& cfg) {
  ConnConfig c;
  c.host = cfg.host;
  c.port = cfg.port;
  c.user = cfg.user;
  c.password = cfg.password;
  c.database = cfg.database;
  c.tls = net::parse_tls_mode(cfg.tls).value_or(net::TlsMode::preferred);
  c.tls_ca_file = cfg.tls_ca_file;
  return c;
}

}  // namespace

// Is `watermark` still resumable? Pure, so it is unit-testable without a server — the
// same reason `assess_slot` is pure on the Postgres side.
//
// The condition is **gtid_purged ⊆ applied**, and the direction is worth stating because
// the plausible-sounding opposite is wrong. The server has to send us everything in
// `executed - applied`; if anything in there has been purged, that data is gone and MySQL
// refuses the dump outright. Whether transactions we ALREADY applied were since purged is
// irrelevant — we have them. So the set to look at is what is purged and not yet applied,
// never the intersection.
BinlogAssessment assess_binlog(const std::string& watermark_gtids,
                               const std::string& gtid_executed,
                               const std::string& gtid_purged) {
  BinlogAssessment out;
  if (watermark_gtids.empty()) {
    out.health = BinlogHealth::fresh;
    out.reason = "no position recorded yet; this pipeline has not applied anything";
    return out;
  }
  auto applied = GtidSet::parse(watermark_gtids);
  if (!applied) {
    out.health = BinlogHealth::history_lost;
    out.reason = "the recorded position '" + watermark_gtids +
                 "' is not a GTID set. Reading it as empty would replay all history as "
                 "duplicates, so it is refused instead";
    return out;
  }
  auto purged = GtidSet::parse(gtid_purged);
  auto executed = GtidSet::parse(gtid_executed);
  if (!purged || !executed) {
    out.health = BinlogHealth::history_lost;
    out.reason = "the server's own gtid_executed/gtid_purged did not parse";
    return out;
  }

  // Purged and not applied: the transactions the server would have to send us and no
  // longer has. `difference` yields everything in its argument that is not in the
  // receiver, so this reads as "everything purged that `applied` does not cover".
  const auto lost = applied->difference(*purged);
  if (!lost.empty()) {
    out.health = BinlogHealth::history_lost;
    out.reason = "the source has purged transactions this pipeline has not applied (" +
                 lost.to_string() +
                 "). Those changes no longer exist anywhere, and MySQL refuses a dump "
                 "that would have to skip them";
    return out;
  }
  // A position claiming transactions the server never executed is a different failure:
  // it means this destination was fed by a *different* source. Resuming would interleave
  // two histories.
  const auto unknown = executed->difference(*applied);
  if (!unknown.empty()) {
    out.health = BinlogHealth::foreign;
    out.reason = "the recorded position names transactions this server never executed (" +
                 unknown.to_string() +
                 "). The destination was populated from a different source, or the source "
                 "was restored from a backup and lost its history";
    return out;
  }
  out.health = BinlogHealth::ok;
  return out;
}

std::expected<PipelineStatus, Error> read_status(const Config& cfg) {
  PipelineStatus st;
  st.source = SourceKind::mysql;
  st.capture_label = "binlog";

  auto conn = Conn::connect(conn_config(cfg.mysql_source()));
  if (!conn) return std::unexpected(conn.error());
  auto facts = read_server_facts(*conn);
  if (!facts) return std::unexpected(facts.error());

  // PACKED, not the bare within-file offset. This field is the end of the source's
  // log, and the Postgres path fills it with something directly comparable to
  // `sink_watermark`; storing an offset here put the two in different spaces, so any
  // consumer that compared them would have concluded a rotating pipeline was ahead of
  // its own source. Nothing compared them yet — which is exactly how the previous three
  // instances of this stayed silent until something did.
  st.current_wal_end = Lsn{binlog_ordinal(facts->current_file, facts->current_position)};
  st.source_end_text = facts->current_file + ":" + std::to_string(facts->current_position);
  st.capture_floor_text = facts->gtid_purged.empty() ? "nothing purged" : facts->gtid_purged;
  st.published_tables = cfg.tables.include.size();

  // The destination is the authority on what has been applied — invariant 1 — so the
  // watermark is read from the sink, never inferred from the source.
  auto sink = sink::make_sink(cfg, cfg.pipeline_id());
  if (!sink) {
    st.sink_reachable = false;
    st.capture_state = "unknown: the destination could not be read";
    return st;
  }
  auto watermark = (*sink)->read_watermark();
  if (!watermark) {
    st.sink_reachable = false;
    st.capture_state = "unknown: the destination could not be read";
    return st;
  }
  st.sink_reachable = true;
  st.sink_watermark_text = watermark->unset() ? "none" : watermark->to_string();
  st.sink_watermark = Lsn{watermark->ordinal()};

  const auto verdict =
      assess_binlog(watermark->detail(), facts->gtid_executed, facts->gtid_purged);
  switch (verdict.health) {
    case BinlogHealth::ok:
      st.slot_exists = true;
      st.wal_status = "reserved";
      st.capture_state = "position still within the binlog";
      break;
    case BinlogHealth::fresh:
      // Not a failure and not health either: there is nothing to resume from yet. Saying
      // "PURGED" here would send an operator to resnapshot a pipeline that has simply
      // not started.
      st.slot_exists = true;
      st.wal_status = "reserved";
      st.capture_state = "no position recorded yet";
      break;
    case BinlogHealth::history_lost:
    case BinlogHealth::foreign:
      st.slot_exists = false;
      st.wal_status = "lost";
      st.invalidation_reason = verdict.reason;
      st.capture_state = "PURGED";
      break;
  }

  // Lag in bytes, from the total size of the files at or after the one we are reading.
  // Not (end - watermark): those are offsets into different files, and subtracting them
  // is the same category error as comparing positions of different kinds.
  if (auto logs = conn->query("SHOW BINARY LOGS")) {
    const auto our_seq = static_cast<std::uint32_t>(watermark->ordinal() >> 40);
    std::uint64_t behind = 0;
    for (std::size_t r = 0; r < logs->size(); ++r) {
      const auto name = logs->at(r, 0).value_or("");
      const auto size = std::strtoull(logs->at(r, 1).value_or("0").c_str(), nullptr, 10);
      const auto seq = binlog_file_sequence(name);
      if (seq > our_seq) {
        behind += size;
      } else if (seq == our_seq) {
        // Only the part of our own file we have not read.
        const auto offset = watermark->ordinal() & ((1ULL << 40) - 1);
        behind += size > offset ? size - offset : 0;
      }
    }
    st.lag_bytes = behind;
    st.retained_wal_bytes = facts->total_binlog_bytes;
  }
  return st;
}

}  // namespace lb::mysql
