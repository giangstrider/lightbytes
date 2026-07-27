#include "lb/pg/conn.hpp"

#include <libpq-fe.h>

namespace lb::pg {

namespace {

std::string trimmed_error(const char* msg) {
  std::string out = msg ? msg : "unknown libpq error";
  while (!out.empty() && (out.back() == '\n' || out.back() == '\r')) out.pop_back();
  return out;
}

}  // namespace

Result& Result::operator=(Result&& other) noexcept {
  if (this != &other) {
    if (res_ != nullptr) PQclear(res_);
    res_ = other.res_;
    other.res_ = nullptr;
  }
  return *this;
}

Result::~Result() {
  if (res_ != nullptr) PQclear(res_);
}

int Result::rows() const { return res_ ? PQntuples(res_) : 0; }
int Result::cols() const { return res_ ? PQnfields(res_) : 0; }

bool Result::is_null(int row, int col) const { return PQgetisnull(res_, row, col) != 0; }

std::string_view Result::get(int row, int col) const {
  const char* v = PQgetvalue(res_, row, col);
  return v ? std::string_view(v, static_cast<std::size_t>(PQgetlength(res_, row, col)))
           : std::string_view{};
}

std::expected<Conn, Error> Conn::connect(const std::string& dsn, ErrorClass error_class) {
  PGconn* conn = PQconnectdb(dsn.c_str());
  if (conn == nullptr || PQstatus(conn) != CONNECTION_OK) {
    Error err{error_class, trimmed_error(conn ? PQerrorMessage(conn) : nullptr)};
    if (conn != nullptr) PQfinish(conn);
    return std::unexpected(std::move(err));
  }
  Conn out(conn, error_class);
  // Preflights and DDL use IF NOT EXISTS heavily; NOTICEs would drown the
  // signal in logs without adding information.
  (void)out.query("SET client_min_messages = warning");
  return out;
}

Conn& Conn::operator=(Conn&& other) noexcept {
  if (this != &other) {
    if (conn_ != nullptr) PQfinish(conn_);
    conn_ = other.conn_;
    error_class_ = other.error_class_;
    other.conn_ = nullptr;
  }
  return *this;
}

Conn::~Conn() {
  if (conn_ != nullptr) PQfinish(conn_);
}

std::expected<Result, Error> Conn::query(const std::string& sql,
                                         const std::vector<std::string>& params) const {
  std::vector<const char*> values;
  values.reserve(params.size());
  for (const auto& p : params) values.push_back(p.c_str());

  PGresult* res =
      PQexecParams(conn_, sql.c_str(), static_cast<int>(values.size()),
                   /*paramTypes=*/nullptr, values.data(), /*paramLengths=*/nullptr,
                   /*paramFormats=*/nullptr, /*resultFormat=*/0);
  const auto status = PQresultStatus(res);
  if (status != PGRES_TUPLES_OK && status != PGRES_COMMAND_OK) {
    Error err{error_class_, trimmed_error(PQresultErrorMessage(res))};
    PQclear(res);
    return std::unexpected(std::move(err));
  }
  return Result(res);
}

std::expected<std::string, Error> Conn::query_value(const std::string& sql,
                                                    const std::vector<std::string>& params) const {
  auto res = query(sql, params);
  if (!res) return std::unexpected(std::move(res.error()));
  if (res->rows() < 1 || res->cols() < 1) {
    return std::unexpected(Error{error_class_, "query returned no rows: " + sql});
  }
  return std::string(res->get(0, 0));
}

int Conn::server_version_num() const { return conn_ ? PQserverVersion(conn_) : 0; }

}  // namespace lb::pg
