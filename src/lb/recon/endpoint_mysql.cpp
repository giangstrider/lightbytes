#include <cstddef>
#include <map>
#include <string>
#include <utility>

#include "lb/mysql/conn.hpp"
#include "lb/mysql/snapshot.hpp"
#include "lb/net/tls.hpp"
#include "lb/recon/endpoints_impl.hpp"
#include "lb/recon/native_types.hpp"
#include "lb/recon/scan.hpp"

namespace lb::recon {
namespace {

// MySQL has no parameter binding on COM_QUERY, so catalog probes quote by hand.
// The same helper the snapshot uses, kept local rather than exported: it escapes
// for a single-quoted literal and nothing else.
std::string quote(std::string_view s) {
  std::string out = "'";
  for (const char c : s) {
    if (c == '\'' || c == '\\') out.push_back('\\');
    out.push_back(c);
  }
  out.push_back('\'');
  return out;
}

class MysqlEndpoint final : public IEndpoint {
 public:
  MysqlEndpoint(mysql::Conn conn, std::string default_ns, std::string label)
      : conn_(std::move(conn)), default_ns_(std::move(default_ns)), label_(std::move(label)) {}

  EndpointKind kind() const override { return EndpointKind::mysql; }
  std::string describe() const override { return label_; }

  Capabilities capabilities() const override {
    return {.describes_types = true,
            .digest_pushdown = true,
            .ordered_scan = true,
            .arbitrary_sql = true,
            .declares_keys = true};
  }

  std::expected<std::vector<QualifiedName>, Error> list_relations() override {
    auto res = conn_.query(
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA NOT IN ('mysql','sys','performance_schema','information_schema') "
        "ORDER BY 1, 2");
    if (!res) return std::unexpected(res.error());
    std::vector<QualifiedName> out;
    out.reserve(res->size());
    for (std::size_t r = 0; r < res->size(); ++r) {
      out.push_back({res->at(r, 0).value_or(""), res->at(r, 1).value_or("")});
    }
    return out;
  }

  std::expected<RelationSchema, Error> describe_relation(const QualifiedName& name) override {
    const std::string ns = name.ns.empty() ? default_ns_ : name.ns;
    if (ns.empty()) {
      return std::unexpected(Error{ErrorClass::config,
                                   "table '" + name.name +
                                       "' needs a database: give it as db.table, or set the "
                                       "endpoint's database"});
    }

    // Reused rather than reimplemented, because this is where the
    // DATETIME_PRECISION trap is already handled: information_schema reports
    // NUMERIC_SCALE as NULL for temporal columns, and reading the fractional
    // precision from `scale` silently gives 0.
    auto cols = mysql::read_table_columns(conn_, ns, name.name);
    if (!cols) return std::unexpected(cols.error());
    if (cols->empty()) {
      return std::unexpected(Error{ErrorClass::config,
                                   "table " + ns + "." + name.name + " does not exist, or this "
                                   "user cannot see its columns"});
    }

    auto colls = conn_.query(
        "SELECT COLUMN_NAME, COALESCE(COLLATION_NAME, '') FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = " + quote(ns) + " AND TABLE_NAME = " + quote(name.name));
    if (!colls) return std::unexpected(colls.error());
    std::map<std::string, std::string> collation;
    for (std::size_t r = 0; r < colls->size(); ++r) {
      collation[colls->at(r, 0).value_or("")] = colls->at(r, 1).value_or("");
    }

    RelationSchema schema;
    schema.engine = EndpointKind::mysql;
    schema.name = {ns, name.name};
    int position = 1;
    for (const auto& c : *cols) {
      ColumnInfo ci;
      ci.name = c.name;
      ci.logical = logical_from_mysql(c.data_type, c.column_type, c.precision, c.scale,
                                      c.datetime_precision, c.char_length);
      ci.native_type = c.column_type;
      ci.nullable = c.nullable;
      ci.is_key = c.is_key;
      if (const auto it = collation.find(c.name); it != collation.end()) ci.collation = it->second;
      ci.position = position++;
      schema.columns.push_back(std::move(ci));
    }

    // COLUMN_KEY = 'PRI' says a column is in the primary key but not where; the
    // order is the index's, and a composite key compared in the wrong order joins
    // nothing.
    auto keys = conn_.query(
        "SELECT COLUMN_NAME FROM information_schema.STATISTICS "
        "WHERE TABLE_SCHEMA = " + quote(ns) + " AND TABLE_NAME = " + quote(name.name) +
        " AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX");
    if (!keys) return std::unexpected(keys.error());
    for (std::size_t r = 0; r < keys->size(); ++r) {
      schema.key_columns.push_back(keys->at(r, 0).value_or(""));
    }
    if (!schema.key_columns.empty()) schema.key_source = "primary key";
    return schema;
  }

  std::expected<std::unique_ptr<IDigestCursor>, Error> scan(const ScanPlan& plan) override {
    return make_keyset_cursor(EndpointKind::mysql, plan, pager());
  }

  std::expected<std::vector<std::vector<std::optional<std::string>>>, Error> fetch(
      const ScanPlan& plan, const std::vector<std::vector<std::string>>& keys) override {
    auto sql = build_fetch_sql(EndpointKind::mysql, plan, keys);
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
      auto res = conn_.query(sql);
      if (!res) return std::unexpected(res.error());
      std::vector<std::vector<std::optional<std::string>>> out;
      out.reserve(res->size());
      for (std::size_t r = 0; r < res->size(); ++r) {
        std::vector<std::optional<std::string>> row;
        row.reserve(res->columns.size());
        for (std::size_t c = 0; c < res->columns.size(); ++c) row.push_back(res->at(r, c));
        out.push_back(std::move(row));
      }
      return out;
    };
  }

  mysql::Conn conn_;
  std::string default_ns_;
  std::string label_;
};

}  // namespace

std::expected<std::unique_ptr<IEndpoint>, Error> make_mysql_endpoint(const EndpointSpec& spec) {
  mysql::ConnConfig cc;
  cc.host = spec.host.empty() ? "127.0.0.1" : spec.host;
  cc.port = spec.port == 0 ? 3306 : spec.port;
  cc.user = spec.user;
  cc.password = spec.password;
  cc.database = spec.database;
  cc.tls = net::parse_tls_mode(spec.tls).value_or(net::TlsMode::preferred);
  cc.tls_ca_file = spec.tls_ca_file;

  auto conn = mysql::Conn::connect(cc, ErrorClass::source_connectivity);
  if (!conn) return std::unexpected(conn.error());
  // Both of these are correctness, not hygiene: TIMESTAMP renders in the session
  // zone, and MD5 hashes the bytes of whatever charset the connection is in —
  // which the handshake takes from the server's default, not from utf8mb4.
  for (const auto& stmt : session_setup(EndpointKind::mysql)) {
    if (auto r = conn->exec(stmt); !r) return std::unexpected(r.error());
  }

  std::string label = "MySQL";
  if (auto v = conn->query("SELECT VERSION()"); v && v->size() > 0) {
    label += " " + v->at(0, 0).value_or("");
  }
  label += " (" + cc.host + ":" + std::to_string(cc.port) + ")";

  const std::string ns = spec.default_ns.empty() ? spec.database : spec.default_ns;
  return std::make_unique<MysqlEndpoint>(std::move(*conn), ns, std::move(label));
}

}  // namespace lb::recon
