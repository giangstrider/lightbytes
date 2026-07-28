#include <string>
#include <utility>
#include <vector>

#include "lb/net/http.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/native_types.hpp"

namespace lb::recon {
namespace {

std::string ch_quote(std::string_view s) {
  std::string out = "'";
  for (const char c : s) {
    if (c == '\'' || c == '\\') out.push_back('\\');
    out.push_back(c);
  }
  out.push_back('\'');
  return out;
}

// TabSeparated is ClickHouse's default output format, and it escapes rather than
// quotes: a tab inside a value arrives as `\t`, a newline as `\n`, NULL as `\N`.
// Splitting on raw tabs without unescaping would silently truncate any column
// containing one — which for `system.columns.type` is never, but this parser is
// the one the data path will inherit.
std::vector<std::vector<std::string>> parse_tsv(std::string_view body) {
  std::vector<std::vector<std::string>> rows;
  std::vector<std::string> row;
  std::string cell;
  bool escaped = false;
  for (const char c : body) {
    if (escaped) {
      switch (c) {
        case 't': cell.push_back('\t'); break;
        case 'n': cell.push_back('\n'); break;
        case 'r': cell.push_back('\r'); break;
        case '0': cell.push_back('\0'); break;
        case 'N': break;  // NULL renders as the empty string here
        default: cell.push_back(c);
      }
      escaped = false;
      continue;
    }
    if (c == '\\') {
      escaped = true;
    } else if (c == '\t') {
      row.push_back(std::move(cell));
      cell.clear();
    } else if (c == '\n') {
      row.push_back(std::move(cell));
      cell.clear();
      rows.push_back(std::move(row));
      row.clear();
    } else {
      cell.push_back(c);
    }
  }
  if (!cell.empty() || !row.empty()) {
    row.push_back(std::move(cell));
    rows.push_back(std::move(row));
  }
  return rows;
}

class ClickHouseEndpoint final : public IEndpoint {
 public:
  ClickHouseEndpoint(EndpointSpec spec, std::string label)
      : spec_(std::move(spec)), label_(std::move(label)) {}

  EndpointKind kind() const override { return EndpointKind::clickhouse; }
  std::string describe() const override { return label_; }

  Capabilities capabilities() const override {
    return {.describes_types = true,
            .digest_pushdown = true,
            .ordered_scan = true,
            .arbitrary_sql = true};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    auto body = query(
        "SELECT database, name FROM system.tables "
        "WHERE database NOT IN ('system','INFORMATION_SCHEMA','information_schema') "
        "ORDER BY 1, 2");
    if (!body) return std::unexpected(body.error());
    std::vector<QualifiedName> out;
    for (const auto& r : parse_tsv(*body)) {
      if (r.size() >= 2) out.push_back({r[0], r[1]});
    }
    return out;
  }

  std::expected<RelationSchema, Error> describe_relation(const QualifiedName& name) override {
    const std::string ns = name.ns.empty() ? spec_.default_ns : name.ns;
    auto body = query("SELECT name, type, position FROM system.columns WHERE database = " +
                      ch_quote(ns) + " AND table = " + ch_quote(name.name) + " ORDER BY position");
    if (!body) return std::unexpected(body.error());
    const auto rows = parse_tsv(*body);
    if (rows.empty()) {
      return std::unexpected(Error{ErrorClass::config,
                                   "table " + ns + "." + name.name + " does not exist, or this "
                                   "user cannot see system.columns"});
    }

    RelationSchema schema;
    schema.engine = EndpointKind::clickhouse;
    schema.name = {ns, name.name};
    for (const auto& r : rows) {
      if (r.size() < 3) continue;
      ColumnInfo ci;
      ci.name = r[0];
      ci.native_type = r[1];
      // Nullability is carried by the type itself — Nullable(T) — rather than by
      // a separate flag, so the parser sets it.
      ci.nullable = false;
      ci.logical = logical_from_clickhouse(r[1], ci.nullable);
      ci.position = std::atoi(r[2].c_str());
      schema.columns.push_back(std::move(ci));
    }

    // A MergeTree has no primary key in the relational sense: it has a sorting
    // key, which is what the sink writes the replica identity into and what a
    // ReplacingMergeTree deduplicates on. That is the honest analogue, and the
    // report says so rather than calling it a primary key.
    auto keys = query("SELECT primary_key FROM system.tables WHERE database = " + ch_quote(ns) +
                      " AND table = " + ch_quote(name.name));
    if (!keys) return std::unexpected(keys.error());
    const auto krows = parse_tsv(*keys);
    if (!krows.empty() && !krows[0].empty() && !krows[0][0].empty()) {
      std::string_view list = krows[0][0];
      std::size_t pos = 0;
      while (pos <= list.size()) {
        const auto comma = list.find(',', pos);
        auto piece = list.substr(pos, comma == std::string_view::npos ? std::string_view::npos
                                                                      : comma - pos);
        while (!piece.empty() && piece.front() == ' ') piece.remove_prefix(1);
        while (!piece.empty() && piece.back() == ' ') piece.remove_suffix(1);
        if (!piece.empty()) schema.key_columns.emplace_back(piece);
        if (comma == std::string_view::npos) break;
        pos = comma + 1;
      }
      schema.key_source = "ORDER BY";
      for (auto& c : schema.columns) {
        for (const auto& k : schema.key_columns) {
          if (c.name == k) c.is_key = true;
        }
      }
    }
    return schema;
  }

 private:
  std::expected<std::string, Error> query(const std::string& sql) {
    net::HttpRequest req;
    req.method = "POST";
    req.url = spec_.url + "/";
    req.body = sql;
    // Credentials as headers, never in the URL: a query string ends up in the
    // server log and in ClickHouse's own query_log.
    req.headers = {"X-ClickHouse-User: " + spec_.user, "X-ClickHouse-Key: " + spec_.password,
                   "Content-Type: text/plain; charset=utf-8"};
    auto res = net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
    if (!res) return std::unexpected(res.error());
    if (!res->ok()) {
      return std::unexpected(Error{ErrorClass::sink_connectivity,
                                   "clickhouse rejected a query (" + std::to_string(res->status) +
                                       "): " + res->body.substr(0, 400)});
    }
    return res->body;
  }

  EndpointSpec spec_;
  std::string label_;
  net::HttpClient http_;
};

}  // namespace

std::expected<std::unique_ptr<IEndpoint>, Error> make_clickhouse_endpoint(
    const EndpointSpec& spec) {
  EndpointSpec s = spec;
  if (s.default_ns.empty()) s.default_ns = s.database.empty() ? "default" : s.database;
  if (s.user.empty()) s.user = "default";

  auto ep = std::make_unique<ClickHouseEndpoint>(s, "ClickHouse (" + s.url + ")");
  // Prove reachability here rather than at the first describe_relation, so a
  // connectivity failure is reported as one.
  if (auto r = ep->list_relations(); !r) return std::unexpected(r.error());
  return ep;
}

}  // namespace lb::recon
