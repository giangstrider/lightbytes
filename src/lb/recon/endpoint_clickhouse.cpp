#include <cstddef>
#include <cstdlib>
#include <string>
#include <utility>
#include <vector>

#include "lb/net/http.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/native_types.hpp"
#include "lb/recon/scan.hpp"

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
using Cell = std::optional<std::string>;
using Row = std::vector<Cell>;

std::vector<Row> parse_tsv(std::string_view body) {
  std::vector<Row> rows;
  Row row;
  std::string cell;
  bool escaped = false;
  bool is_null = false;   // the cell was exactly \N
  bool any_char = false;  // ... and nothing else
  const auto end_cell = [&] {
    row.push_back(is_null && !any_char ? Cell{} : Cell{cell});
    cell.clear();
    is_null = false;
    any_char = false;
  };
  for (const char c : body) {
    if (escaped) {
      switch (c) {
        case 't': cell.push_back('\t'); any_char = true; break;
        case 'n': cell.push_back('\n'); any_char = true; break;
        case 'r': cell.push_back('\r'); any_char = true; break;
        case '0': cell.push_back('\0'); any_char = true; break;
        // NULL and the empty string are different values, and a comparison that
        // conflated them would silently agree with a destination that had lost
        // one — invariant 3's distinction, in the transport this time.
        case 'N': is_null = true; break;
        default: cell.push_back(c); any_char = true;
      }
      escaped = false;
      continue;
    }
    if (c == '\\') {
      escaped = true;
    } else if (c == '\t') {
      end_cell();
    } else if (c == '\n') {
      end_cell();
      rows.push_back(std::move(row));
      row.clear();
    } else {
      cell.push_back(c);
      any_char = true;
    }
  }
  if (!cell.empty() || !row.empty() || is_null) {
    end_cell();
    rows.push_back(std::move(row));
  }
  return rows;
}

// Schema probes want plain strings and never see NULL.
std::string at(const Row& r, std::size_t i) {
  return i < r.size() && r[i].has_value() ? *r[i] : std::string{};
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
            .arbitrary_sql = true,
            .declares_keys = true};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    auto body = query(
        "SELECT database, name FROM system.tables "
        "WHERE database NOT IN ('system','INFORMATION_SCHEMA','information_schema') "
        "ORDER BY 1, 2");
    if (!body) return std::unexpected(body.error());
    std::vector<QualifiedName> out;
    for (const auto& r : parse_tsv(*body)) {
      if (r.size() >= 2) out.push_back({at(r, 0), at(r, 1)});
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
      ci.name = at(r, 0);
      ci.native_type = at(r, 1);
      // Nullability is carried by the type itself — Nullable(T) — rather than by
      // a separate flag, so the parser sets it.
      ci.nullable = false;
      ci.logical = logical_from_clickhouse(ci.native_type, ci.nullable);
      ci.position = std::atoi(at(r, 2).c_str());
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
    const std::string primary = krows.empty() ? std::string{} : at(krows[0], 0);
    if (!primary.empty()) {
      std::string_view list = primary;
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

  std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) override {
    return make_keyset_cursor(EndpointKind::clickhouse, plan, pager());
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    auto sql = build_fetch_sql(EndpointKind::clickhouse, plan, keys);
    if (!sql) return std::unexpected(sql.error());
    return pager()(*sql);
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> query_rows(
      const std::string& sql) override {
    return pager()(sql);
  }

 private:
  PageFn pager() {
    return [this](const std::string& sql)
               -> std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> {
      auto body = query(sql);
      if (!body) return std::unexpected(body.error());
      return parse_tsv(*body);
    };
  }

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
