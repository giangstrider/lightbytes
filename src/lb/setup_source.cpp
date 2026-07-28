#include "lb/setup_source.hpp"

#include <algorithm>
#include <map>
#include <set>

#include "lb/check.hpp"
#include "lb/pg/conn.hpp"

namespace lb {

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

// "public.users" -> quoted "public"."users"
std::string quote_qualified(const std::string& qualified) {
  const auto dot = qualified.find('.');
  if (dot == std::string::npos) return quote_ident(qualified);
  return quote_ident(qualified.substr(0, dot)) + "." + quote_ident(qualified.substr(dot + 1));
}

}  // namespace

std::expected<SetupResult, Error> setup_source(const Config& cfg, bool dry_run) {
  SetupResult result;
  result.dry_run = dry_run;

  auto conn = pg::Conn::connect(cfg.pg_source().dsn, ErrorClass::source_connectivity);
  if (!conn) return std::unexpected(conn.error());
  const int version = conn->server_version_num();

  // Which tables does [tables] select?
  auto all = conn->query(
      "SELECT n.nspname || '.' || c.relname "
      "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
      "WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema') "
      "  AND n.nspname NOT LIKE 'pg_%' AND n.nspname <> 'lightbytes' "
      "ORDER BY 1");
  if (!all) return std::unexpected(all.error());

  std::vector<std::string> wanted;
  for (int i = 0; i < all->rows(); ++i) {
    const std::string table(all->get(i, 0));
    if (table_selected(cfg.tables, table)) wanted.push_back(table);
  }
  if (wanted.empty()) {
    return std::unexpected(Error{ErrorClass::config,
                                 "[tables] selects no existing table on the source"});
  }

  const auto column_clause = [&](const std::string& table) -> std::expected<std::string, Error> {
    const auto it = cfg.tables.column_excludes.find(table);
    if (it == cfg.tables.column_excludes.end() || it->second.empty()) return std::string{};
    if (version < 150000) {
      return std::unexpected(Error{
          ErrorClass::source_privilege,
          "column lists for " + table + " need PostgreSQL 15+; this source is " +
              std::to_string(version / 10000) + ". Remove [tables.columns] or upgrade."});
    }
    auto cols = conn->query(
        "SELECT a.attname, "
        "       EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid "
        "               AND i.indisprimary AND a.attnum = ANY(i.indkey)) "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped "
        "ORDER BY a.attnum",
        {table.substr(0, table.find('.')), table.substr(table.find('.') + 1)});
    if (!cols) return std::unexpected(cols.error());

    const auto& excluded = it->second;
    std::string list;
    for (int i = 0; i < cols->rows(); ++i) {
      const std::string name(cols->get(i, 0));
      const bool is_key = cols->get(i, 1) == "t";
      const bool drop = std::find(excluded.begin(), excluded.end(), name) != excluded.end();
      if (drop) {
        // Replica-identity columns are mandatory in a column list, or
        // UPDATE/DELETE on the published table fail on the SOURCE.
        if (is_key) {
          return std::unexpected(Error{
              ErrorClass::config,
              "cannot exclude replica-identity column " + table + "." + name +
                  ": UPDATE/DELETE would fail on the source itself"});
        }
        continue;
      }
      if (!list.empty()) list += ", ";
      list += quote_ident(name);
    }
    return " (" + list + ")";
  };

  auto existing = conn->query("SELECT pubname FROM pg_publication WHERE pubname = $1",
                              {cfg.pg_source().publication});
  if (!existing) return std::unexpected(existing.error());

  const auto run = [&](std::string sql, std::string reason) -> std::expected<void, Error> {
    SetupAction action{std::move(sql), std::move(reason), false};
    if (!dry_run) {
      if (auto r = conn->query(action.sql); !r) return std::unexpected(r.error());
      action.applied = true;
    }
    result.actions.push_back(std::move(action));
    return {};
  };

  if (existing->rows() == 0) {
    std::string tables_clause;
    for (const auto& t : wanted) {
      auto clause = column_clause(t);
      if (!clause) return std::unexpected(clause.error());
      if (!tables_clause.empty()) tables_clause += ", ";
      tables_clause += quote_qualified(t) + *clause;
    }
    if (auto r = run("CREATE PUBLICATION " + quote_ident(cfg.pg_source().publication) +
                         " FOR TABLE " + tables_clause,
                     "publication does not exist");
        !r) {
      return std::unexpected(r.error());
    }
    return result;
  }

  // Reconcile: add what is selected but unpublished, drop what is published
  // but no longer selected.
  auto published = conn->query(
      "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = $1",
      {cfg.pg_source().publication});
  if (!published) return std::unexpected(published.error());
  std::set<std::string> published_set;
  for (int i = 0; i < published->rows(); ++i) published_set.insert(std::string(published->get(i, 0)));

  for (const auto& t : wanted) {
    if (published_set.count(t) > 0) {
      published_set.erase(t);
      continue;
    }
    auto clause = column_clause(t);
    if (!clause) return std::unexpected(clause.error());
    if (auto r = run("ALTER PUBLICATION " + quote_ident(cfg.pg_source().publication) +
                         " ADD TABLE " + quote_qualified(t) + *clause,
                     "selected by [tables] but not published");
        !r) {
      return std::unexpected(r.error());
    }
  }
  for (const auto& t : published_set) {
    if (auto r = run("ALTER PUBLICATION " + quote_ident(cfg.pg_source().publication) +
                         " DROP TABLE " + quote_qualified(t),
                     "published but excluded by [tables]");
        !r) {
      return std::unexpected(r.error());
    }
  }
  return result;
}

}  // namespace lb
