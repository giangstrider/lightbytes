#include "lb/check.hpp"

#include <string>
#include <vector>

#include "lb/pg/conn.hpp"

namespace lb {

namespace {

void add(std::vector<CheckResult>& out, CheckStatus status, std::string name,
         std::string detail = {}, ErrorClass cls = ErrorClass::ok) {
  out.push_back(CheckResult{status, std::move(name), std::move(detail), cls});
}

// --- source checks (each takes the already-open connection) -----------------

void check_wal_level(const pg::Conn& conn, std::vector<CheckResult>& out) {
  const auto wal_level = conn.query_value("SHOW wal_level");
  if (!wal_level) {
    add(out, CheckStatus::fail, "wal_level=logical", wal_level.error().message,
        ErrorClass::source_privilege);
    return;
  }
  if (*wal_level == "logical") {
    add(out, CheckStatus::pass, "wal_level=logical");
  } else {
    add(out, CheckStatus::fail, "wal_level=logical",
        "wal_level is '" + *wal_level +
            "' — set wal_level=logical (requires restart); on RDS set rds.logical_replication=1",
        ErrorClass::source_privilege);
  }
}

void check_replication_privilege(const pg::Conn& conn, std::vector<CheckResult>& out) {
  const auto res = conn.query(
      "SELECT rolsuper OR rolreplication, "
      "       EXISTS (SELECT 1 FROM pg_roles r WHERE r.rolname = 'rds_replication' "
      "               AND pg_has_role(current_user, r.oid, 'member')) "
      "FROM pg_roles WHERE rolname = current_user");
  if (!res || res->rows() < 1) {
    add(out, CheckStatus::fail, "replication privilege",
        res ? "current_user not found in pg_roles" : res.error().message,
        ErrorClass::source_privilege);
    return;
  }
  const bool direct = res->get(0, 0) == "t";
  const bool via_rds = res->get(0, 1) == "t";
  if (direct || via_rds) {
    add(out, CheckStatus::pass, "replication privilege", via_rds ? "via rds_replication" : "");
  } else {
    add(out, CheckStatus::fail, "replication privilege",
        "grant with: ALTER ROLE <user> REPLICATION (or GRANT rds_replication on RDS)",
        ErrorClass::source_privilege);
  }
}

void check_publication(const pg::Conn& conn, const Config& cfg, std::vector<CheckResult>& out) {
  const auto pub = conn.query(
      "SELECT puballtables, pubinsert, pubupdate, pubdelete "
      "FROM pg_publication WHERE pubname = $1",
      {cfg.pg_source().publication});
  if (!pub) {
    add(out, CheckStatus::fail, "publication exists", pub.error().message,
        ErrorClass::source_privilege);
    return;
  }
  if (pub->rows() == 0) {
    add(out, CheckStatus::fail, "publication exists",
        "publication '" + cfg.pg_source().publication +
            "' not found — create it or run `lightbytes setup-source` (v0.4)",
        ErrorClass::source_privilege);
    return;
  }
  add(out, CheckStatus::pass, "publication exists", cfg.pg_source().publication);

  // Coverage: every selected table that exists on the source should be in the
  // publication. (Column-list/row-filter reconciliation lands with setup-source.)
  const auto tables = conn.query(
      "SELECT n.nspname || '.' || c.relname "
      "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
      "WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema') "
      "  AND n.nspname NOT LIKE 'pg_%'");
  const auto published = conn.query(
      "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = $1",
      {cfg.pg_source().publication});
  if (!tables || !published) {
    add(out, CheckStatus::warn, "publication covers [tables]", "could not enumerate tables");
    return;
  }
  std::vector<std::string> published_set;
  for (int i = 0; i < published->rows(); ++i) published_set.emplace_back(published->get(i, 0));

  std::vector<std::string> missing;
  for (int i = 0; i < tables->rows(); ++i) {
    const std::string table(tables->get(i, 0));
    if (!table_selected(cfg.tables, table)) continue;
    bool found = false;
    for (const auto& p : published_set) {
      if (p == table) {
        found = true;
        break;
      }
    }
    if (!found) missing.push_back(table);
  }
  if (missing.empty()) {
    add(out, CheckStatus::pass, "publication covers [tables]",
        std::to_string(published_set.size()) + " table(s) published");
  } else {
    std::string detail = "missing: ";
    for (std::size_t i = 0; i < missing.size() && i < 5; ++i) {
      if (i > 0) detail += ", ";
      detail += missing[i];
    }
    if (missing.size() > 5) detail += ", … (" + std::to_string(missing.size()) + " total)";
    add(out, CheckStatus::fail, "publication covers [tables]", detail,
        ErrorClass::source_privilege);
  }
}

void check_replica_identities(const pg::Conn& conn, const Config& cfg,
                              std::vector<CheckResult>& out) {
  // A published table with publish update/delete but no usable replica
  // identity makes UPDATE/DELETE fail on the SOURCE — this check protects the
  // customer's production writes, not just replication.
  const auto res = conn.query(
      "SELECT pt.schemaname || '.' || pt.tablename, c.relreplident::text, "
      "       EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary), "
      "       p.pubupdate OR p.pubdelete "
      "FROM pg_publication_tables pt "
      "JOIN pg_publication p ON p.pubname = pt.pubname "
      "JOIN pg_namespace n ON n.nspname = pt.schemaname "
      "JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename "
      "WHERE pt.pubname = $1",
      {cfg.pg_source().publication});
  if (!res) {
    add(out, CheckStatus::warn, "replica identities valid", res.error().message);
    return;
  }
  std::vector<std::string> broken;
  for (int i = 0; i < res->rows(); ++i) {
    const auto ident = res->get(i, 1);   // d(efault)/f(ull)/i(ndex)/n(othing)
    const bool has_pk = res->get(i, 2) == "t";
    const bool needs_ident = res->get(i, 3) == "t";
    if (!needs_ident) continue;
    if ((ident == "d" && !has_pk) || ident == "n") {
      broken.emplace_back(res->get(i, 0));
    }
  }
  if (broken.empty()) {
    add(out, CheckStatus::pass, "replica identities valid",
        std::to_string(res->rows()) + " published table(s) checked");
  } else {
    std::string detail = "UPDATE/DELETE will FAIL ON THE SOURCE for: ";
    for (std::size_t i = 0; i < broken.size() && i < 5; ++i) {
      if (i > 0) detail += ", ";
      detail += broken[i];
    }
    detail += " — add a primary key or REPLICA IDENTITY";
    add(out, CheckStatus::fail, "replica identities valid", detail,
        ErrorClass::source_privilege);
  }
}

void check_slot_capacity(const pg::Conn& conn, const Config& cfg,
                         std::vector<CheckResult>& out) {
  const auto existing = conn.query(
      "SELECT slot_name FROM pg_replication_slots WHERE slot_name = $1", {cfg.pg_source().slot});
  if (existing && existing->rows() > 0) {
    add(out, CheckStatus::pass, "replication slot", "slot '" + cfg.pg_source().slot + "' exists");
  } else {
    const auto max_slots = conn.query_value("SHOW max_replication_slots");
    const auto used = conn.query_value("SELECT count(*)::text FROM pg_replication_slots");
    if (max_slots && used && std::stol(std::string(*used)) >= std::stol(std::string(*max_slots))) {
      add(out, CheckStatus::fail, "replication slot",
          "no free slots (" + *used + "/" + *max_slots + " used) — raise max_replication_slots",
          ErrorClass::slot);
    } else {
      add(out, CheckStatus::pass, "replication slot",
          "will be created (" + (used ? *used : "?") + "/" + (max_slots ? *max_slots : "?") +
              " slots used)");
    }
  }
}

void check_wal_keep_size(const pg::Conn& conn, std::vector<CheckResult>& out) {
  const auto v = conn.query_value("SHOW max_slot_wal_keep_size");
  if (!v) {
    add(out, CheckStatus::warn, "max_slot_wal_keep_size", v.error().message);
    return;
  }
  if (*v == "-1") {
    add(out, CheckStatus::warn, "max_slot_wal_keep_size",
        "unlimited — a stalled pipeline can fill the source disk; consider a bound "
        "(LightBytes alerts on slot lag either way)");
  } else {
    add(out, CheckStatus::pass, "max_slot_wal_keep_size", std::string(*v));
  }
}

// Everything in the destination is keyed by pipeline_id, and that key defaults
// to the slot name. Setting `pipeline.name` on a pipeline that has already run
// therefore points it at a key that does not exist yet, and "no progress row"
// reads as "fresh pipeline, needs a snapshot" — a silent full re-copy rather than
// an error. Cheap to detect, so detect it.
void check_pipeline_identity(const pg::Conn& sink, const Config& cfg,
                             std::vector<CheckResult>& out) {
  if (cfg.pipeline.name.empty() || cfg.pipeline.name == cfg.pg_source().slot) {
    add(out, CheckStatus::skip, "pipeline identity", "keyed by the slot name");
    return;
  }
  auto res = sink.query(
      "SELECT pipeline_id FROM lightbytes.apply_progress WHERE pipeline_id = ANY($1::text[])",
      {"{" + cfg.pipeline.name + "," + cfg.pg_source().slot + "}"});
  if (!res) {
    // No metadata schema yet is the normal state before the first run.
    add(out, CheckStatus::skip, "pipeline identity", "no progress table yet");
    return;
  }
  bool has_name = false, has_slot = false;
  for (int i = 0; i < res->rows(); ++i) {
    const auto id = res->get(i, 0);
    if (id == cfg.pipeline.name) has_name = true;
    if (id == cfg.pg_source().slot) has_slot = true;
  }
  if (!has_name && has_slot) {
    add(out, CheckStatus::fail, "pipeline identity",
        "pipeline.name = '" + cfg.pipeline.name + "' has no progress row, but '" +
            cfg.pg_source().slot +
            "' does: this pipeline has run under the slot name and renaming it now "
            "would be read as a fresh pipeline and re-snapshot everything. Either drop "
            "pipeline.name, or rename the existing row's pipeline_id to match",
        ErrorClass::config);
    return;
  }
  add(out, CheckStatus::pass, "pipeline identity", cfg.pipeline_id());
}

void check_heartbeat(const pg::Conn& conn, const Config& cfg, std::vector<CheckResult>& out) {
  const auto interval = parse_duration(cfg.heartbeat.interval, "heartbeat.interval");
  if (!interval || interval->count() == 0) {
    add(out, CheckStatus::skip, "heartbeat can write to the source",
        "heartbeat.interval = " + cfg.heartbeat.interval);
    return;
  }
  // Deliberately read-only: `check` must not leave WAL records behind just for
  // having been run. This asks the two questions that make the heartbeat
  // disable itself at runtime, so the operator learns about it here instead of
  // from WAL retention later.
  //
  // Looked up by name rather than by signature on purpose. PG17 added a fourth
  // `flush` parameter, so has_function_privilege() with a hardcoded
  // '(boolean,text,text)' finds no such function and raises — which surfaced as
  // a preflight warning quoting a raw server error.
  const auto res = conn.query(
      "SELECT pg_is_in_recovery()::text, "
      "       coalesce((SELECT bool_or(has_function_privilege(current_user, p.oid, 'execute')) "
      "                 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
      "                 WHERE n.nspname = 'pg_catalog' "
      "                   AND p.proname = 'pg_logical_emit_message'), false)::text");
  if (!res || res->rows() < 1) {
    add(out, CheckStatus::warn, "heartbeat can write to the source",
        res ? "could not determine" : res.error().message);
    return;
  }
  if (res->get(0, 0) == "true") {
    add(out, CheckStatus::warn, "heartbeat can write to the source",
        "source is a standby — the heartbeat will disable itself; the primary's own "
        "traffic has to keep the slot moving");
    return;
  }
  if (res->get(0, 1) != "true") {
    add(out, CheckStatus::warn, "heartbeat can write to the source",
        "no EXECUTE on pg_logical_emit_message — grant it, or set heartbeat.interval = 0 "
        "and accept that a quiet publication pins WAL");
    return;
  }
  add(out, CheckStatus::pass, "heartbeat can write to the source",
      "every " + std::to_string(interval->count()) + "s");
}

}  // namespace

std::vector<CheckResult> run_preflights(const Config& cfg, bool offline) {
  std::vector<CheckResult> out;

  // -- config level (always) --
  if (auto ok = cfg.validate(); !ok) {
    add(out, CheckStatus::fail, "config is semantically valid", ok.error().message,
        ok.error().cls);
    return out;  // nothing else is meaningful
  }
  add(out, CheckStatus::pass, "config is semantically valid");

  // The Iceberg delete mode is pure config with a permanent consequence, so it is surfaced even
  // offline — that is precisely when a config is being reviewed before it runs against anything.
  check_iceberg_delete_mode(cfg, out);

  if (offline) {
    add(out, CheckStatus::skip, "live source/sink checks", "--offline");
    return out;
  }

  // -- source --
  auto source = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
  if (!source) {
    add(out, CheckStatus::fail, "source reachable", source.error().message,
        ErrorClass::source_connectivity);
    return out;
  }
  const int version = source->server_version_num();
  if (version < 130000) {
    add(out, CheckStatus::fail, "source version >= 13",
        "server_version_num=" + std::to_string(version), ErrorClass::source_privilege);
    return out;
  }
  add(out, CheckStatus::pass, "source reachable",
      "PostgreSQL " + std::to_string(version / 10000));

  check_wal_level(*source, out);
  check_replication_privilege(*source, out);
  check_publication(*source, cfg, out);
  check_replica_identities(*source, cfg, out);
  check_slot_capacity(*source, cfg, out);
  check_wal_keep_size(*source, out);
  check_heartbeat(*source, cfg, out);

  check_sinks(cfg, out);

  return out;
}

void check_iceberg_delete_mode(const Config& cfg, std::vector<CheckResult>& out) {
  if (!cfg.sink_iceberg) return;
  // Its own check rather than a line in config validation, because it is the one choice here
  // that cannot be changed later: readers resolve whatever delete files they find, so a table
  // written one way stays that way.
  const auto mode = iceberg_delete_mode_support(cfg.sink_iceberg->delete_mode);
  if (!mode.known) {
    add(out, CheckStatus::fail, "iceberg delete mode",
        "'" + cfg.sink_iceberg->delete_mode +
            "' is not a delete mode. Choose 'equality', 'position' or 'copy-on-write'",
        ErrorClass::config);
    return;
  }
  if (!mode.implemented) {
    add(out, CheckStatus::fail, "iceberg delete mode",
        "'" + cfg.sink_iceberg->delete_mode + "' is not implemented. " + mode.note,
        ErrorClass::config);
    return;
  }
  // A WARN, not a PASS. The mode works; the operator still has to have chosen it deliberately,
  // because an equality-delete table that a downstream reader cannot read is a silent failure
  // discovered by somebody else, later.
  add(out, CheckStatus::warn, "iceberg delete mode",
      "using '" + cfg.sink_iceberg->delete_mode + "'. " + mode.note +
          " This cannot be changed once the table has data.");
}

void check_sinks(const Config& cfg, std::vector<CheckResult>& out) {
  if (cfg.sink_postgres) {
    auto sink = pg::Conn::connect(cfg.sink_postgres->dsn, ErrorClass::sink_connectivity);
    if (!sink) {
      add(out, CheckStatus::fail, "postgres sink reachable", sink.error().message,
          ErrorClass::sink_connectivity);
    } else {
      const int sink_version = sink->server_version_num();
      add(out, CheckStatus::pass, "postgres sink reachable",
          "PostgreSQL " + std::to_string(sink_version / 10000) +
              (sink_version >= 150000 ? " (MERGE fast path)"
                                      : " (PG13/14: ON CONFLICT fallback path)"));
      check_pipeline_identity(*sink, cfg, out);
    }
  }
  if (cfg.sink_snowflake) {
    add(out, CheckStatus::skip, "snowflake sink reachable",
        "EXPERIMENTAL: never run against a live account, so there is nothing to reach");
  }
  // The S3 and ClickHouse sinks have no preflight yet. Saying so is the point: a
  // silently-absent check reads as a passing one.
  if (cfg.sink_s3) {
    add(out, CheckStatus::skip, "s3 sink reachable",
        "no preflight yet; `run` fails loudly on unreachable or read-only credentials "
        "when it writes the initial progress object");
  }
  if (cfg.sink_iceberg) {
    add(out, CheckStatus::skip, "iceberg sink reachable",
        "no live preflight yet; `run` fails loudly if the store rejects the credentials or does "
        "not honour If-None-Match, which the atomic commit depends on");
  }
  if (cfg.sink_clickhouse) {
    add(out, CheckStatus::skip, "clickhouse sink reachable",
        "no preflight yet; `run` fails loudly if the server is unreachable or older than "
        "23.2 (ReplacingMergeTree's is_deleted column)");
  }
}

int exit_code_for(const std::vector<CheckResult>& results) {
  for (const auto& r : results) {
    if (r.status == CheckStatus::fail) return exit_code(r.error_class);
  }
  return exit_code(ErrorClass::ok);
}

bool matches_pattern(std::string_view name, std::string_view pattern) {
  // Iterative glob with '*' only (backtracking, linear for our inputs).
  std::size_t n = 0, p = 0, star = std::string_view::npos, star_n = 0;
  while (n < name.size()) {
    if (p < pattern.size() && (pattern[p] == name[n])) {
      ++n, ++p;
    } else if (p < pattern.size() && pattern[p] == '*') {
      star = p++;
      star_n = n;
    } else if (star != std::string_view::npos) {
      p = star + 1;
      n = ++star_n;
    } else {
      return false;
    }
  }
  while (p < pattern.size() && pattern[p] == '*') ++p;
  return p == pattern.size();
}

bool table_selected(const TablesConfig& tables, std::string_view table) {
  for (const auto& pattern : tables.exclude) {
    if (matches_pattern(table, pattern)) return false;
  }
  if (tables.include.empty()) return true;
  for (const auto& pattern : tables.include) {
    if (matches_pattern(table, pattern)) return true;
  }
  return false;
}

}  // namespace lb
