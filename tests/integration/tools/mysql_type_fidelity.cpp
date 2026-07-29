// Every value decoded from the binlog must equal the same value read through a text
// query. That is the claim that matters: the snapshot path reads rows with SELECT and
// the CDC path decodes them from the binlog, so if the two disagree the halves of a
// pipeline disagree about their own data. MySQL's own text rendering is the authority.
#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>
#include <vector>

#include "lb/mysql/binlog_stream.hpp"
#include "lb/mysql_binlog/rows.hpp"
#include "lb/mysql_binlog/types.hpp"

int main(int argc, char** argv) {
  lb::mysql::ConnConfig cfg;
  cfg.port = static_cast<std::uint16_t>(std::atoi(argc > 1 ? argv[1] : "3306"));
  cfg.user = argc > 2 ? argv[2] : "root";
  cfg.password = argc > 3 ? argv[3] : "";
  cfg.database = "app";

  // One connection reads rows as text; another streams the binlog.
  auto text_conn = lb::mysql::Conn::connect(cfg);
  if (!text_conn) {
    std::printf("connect failed: %s\n", text_conn.error().message.c_str());
    return 1;
  }
  // Start from where the server is NOW, then write the rows: otherwise the dump
  // replays MySQL's own timezone-table load first, which is ~14000 events of noise.
  auto before_rs = text_conn->query("SELECT @@GLOBAL.gtid_executed");
  if (!before_rs) return 1;
  const auto before_text = before_rs->scalar().value_or("");
  const auto before = lb::mysql::GtidSet::parse(before_text);
  if (!before) {
    std::printf("cannot parse gtid_executed '%s'\n", before_text.c_str());
    return 1;
  }

  // Write the rows now, so everything the dump sees is ours. Rendering timestamps in
  // UTC on the text side too, since that is what the binlog decoder does — a
  // TIMESTAMP is stored as UTC seconds and applying a session zone would make the same
  // row read differently depending on who asked.
  if (auto r = text_conn->exec("SET @@SESSION.time_zone = '+00:00'"); !r) {
    std::printf("cannot set the session time zone: %s\n", r.error().message.c_str());
    return 1;
  }
  for (const char* sql : {
           "INSERT INTO t VALUES (1, -128, -32768, -8388608, -2147483648, "
           "-9223372036854775808, 255, 4294967295, 18446744073709551615, -12.34, "
           "-12345678901.123456789, 1.5, -2.718281828459045, 'short text', 'chr', "
           "'a text value', '2026-07-28', '2026-07-28 01:02:03.456', "
           "'2026-07-28 01:02:03.456789', '-12:34:56.78')",
           "INSERT INTO t VALUES (2, 127, 32767, 8388607, 2147483647, 9223372036854775807, "
           "0, 0, 0, 0.00, 0.000000000, 0, 0, REPEAT('x',300), 'abcdefghij', REPEAT('y',5000), "
           "'1000-01-01', '1000-01-01 00:00:00.000', '1970-01-02 00:00:00.000001', "
           "'00:00:00.00')",
           "INSERT INTO t VALUES (3, NULL,NULL,NULL,NULL,NULL, NULL,NULL,NULL, NULL,NULL, "
           "NULL,NULL, NULL,NULL,NULL, NULL,NULL,NULL,NULL)",
           "INSERT INTO t VALUES (4, 1,1,1,1,1, 1,1,1, 99999999.99, 99999999999.999999999, "
           "3.4e38, 1.7976931348623157e308, '', '', '', '2026-01-01', "
           "'2026-01-01 12:00:00.000', '2026-01-01 12:00:00.000000', '838:59:59.00')",
           "UPDATE t SET c_int = 4242 WHERE id = 4",
       }) {
    if (auto r = text_conn->exec(sql); !r) {
      std::printf("write failed: %s\n  %s\n", r.error().message.c_str(), sql);
      return 1;
    }
  }

  // What the server itself says each row is.
  auto expected = text_conn->query(
      "SELECT id, c_tiny, c_small, c_medium, c_int, c_big, c_utiny, c_uint, c_ubig, "
      "c_dec, c_dec2, c_float, c_double, c_varchar, c_char, c_text, c_date, c_dt, "
      "c_ts, c_time FROM t ORDER BY id");
  if (!expected) {
    std::printf("text query failed: %s\n", expected.error().message.c_str());
    return 1;
  }

  auto stream_conn = lb::mysql::Conn::connect(cfg);
  if (!stream_conn) return 1;
  auto stream = lb::mysql::BinlogStream::start(std::move(*stream_conn), 99992, *before,
                                              std::chrono::seconds(0));
  if (!stream) {
    std::printf("dump failed: %s\n", stream.error().message.c_str());
    return 1;
  }

  std::map<std::uint64_t, lb::mysql_binlog::TableMapEvent> tables;
  // id -> decoded row, taking the newest image for each id.
  std::map<std::string, lb::mysql_binlog::Row> decoded;
  std::vector<std::string> column_names;
  int events = 0, row_events = 0, decode_errors = 0;

  while (events < 3000) {
    auto ev = stream->next();
    if (!ev) {
      // The stream ends when it catches up in non-blocking terms; a read error here
      // just stops the sample.
      break;
    }
    ++events;
    if (ev->table_map) {
      tables[ev->table_map->table_id] = *ev->table_map;
      continue;
    }
    if (ev->rows_payload.empty()) continue;
    const auto type = ev->header.type;

    // The table id is the first field of the payload, so read it directly rather
    // than decoding against a guessed table map.
    const auto phl = stream->context().post_header_length(lb::mysql_binlog::EventType::table_map);
    std::uint64_t table_id = 0;
    for (std::size_t i = 0; i < (phl == 6 ? 4u : 6u); ++i) {
      table_id |= static_cast<std::uint64_t>(
                      std::to_integer<std::uint8_t>(ev->rows_payload[i])) << (8 * i);
    }
    const auto it = tables.find(table_id);
    if (it == tables.end()) continue;
    if (it->second.database != "app" || it->second.table != "t") continue;

    auto rows = lb::mysql_binlog::decode_rows(ev->rows_payload, type, it->second, phl);
    if (!rows) {
      std::printf("DECODE ERROR (%s): %s\n",
                  std::string(lb::mysql_binlog::to_string(type)).c_str(),
                  rows.error().message.c_str());
      ++decode_errors;
      continue;
    }
    ++row_events;
    if (column_names.empty()) column_names = it->second.column_names;
    for (const auto& change : rows->rows) {
      const auto& image = change.after ? change.after : change.before;
      if (!image || image->empty() || !(*image)[0]) continue;
      if (change.after) {
        decoded[*(*image)[0]] = *image;
      } else {
        decoded.erase(*(*image)[0]);
      }
    }
    // Five row events: four inserts and the update.
    if (row_events >= 5 && decoded.size() >= 3) break;
  }

  std::printf("events=%d row_events=%d decode_errors=%d decoded_rows=%zu\n", events, row_events,
              decode_errors, decoded.size());
  if (decoded.empty()) {
    std::printf("NO-ROWS-DECODED\n");
    return 1;
  }

  int mismatches = 0, compared = 0;
  for (std::size_t r = 0; r < expected->size(); ++r) {
    const auto id = expected->at(r, 0);
    if (!id) continue;
    const auto it = decoded.find(*id);
    if (it == decoded.end()) {
      std::printf("  row id=%s was never decoded from the binlog\n", id->c_str());
      ++mismatches;
      continue;
    }
    for (std::size_t c = 0; c < expected->columns.size(); ++c) {
      ++compared;
      const auto want = expected->at(r, c);
      const auto got = c < it->second.size() ? it->second[c] : std::nullopt;
      const bool same = want.has_value() == got.has_value() && (!want || *want == *got);
      if (!same) {
        ++mismatches;
        std::printf("  id=%s %-10s text='%s' binlog='%s'\n", id->c_str(),
                    expected->columns[c].c_str(), want ? want->c_str() : "<NULL>",
                    got ? got->c_str() : "<NULL>");
      }
    }
  }
  std::printf("compared %d cell(s): %s (%d mismatch(es))\n", compared,
              mismatches == 0 ? "BINLOG-MATCHES-TEXT" : "MISMATCH", mismatches);
  return mismatches == 0 ? 0 : 1;
}
