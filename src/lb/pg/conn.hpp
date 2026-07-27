#pragma once

#include <cstddef>
#include <expected>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"

// Forward-declare libpq handles so the header stays libpq-free for includers.
struct pg_conn;
struct pg_result;

namespace lb::pg {

// One query result, fully materialized. Fine for preflights and metadata;
// the replication data path never goes through this (it uses CopyBoth
// streaming on its own connection).
class Result {
 public:
  Result() = default;
  explicit Result(pg_result* res) : res_(res) {}
  Result(Result&& other) noexcept : res_(other.res_) { other.res_ = nullptr; }
  Result& operator=(Result&& other) noexcept;
  Result(const Result&) = delete;
  Result& operator=(const Result&) = delete;
  ~Result();

  int rows() const;
  int cols() const;
  bool is_null(int row, int col) const;
  // View into the result's storage; valid while the Result lives.
  std::string_view get(int row, int col) const;

 private:
  pg_result* res_ = nullptr;
};

// RAII libpq connection for ordinary (non-replication) SQL.
class Conn {
 public:
  // error_class controls how a failure is classified (source vs sink).
  static std::expected<Conn, Error> connect(const std::string& dsn, ErrorClass error_class);

  Conn(Conn&& other) noexcept : conn_(other.conn_), error_class_(other.error_class_) {
    other.conn_ = nullptr;
  }
  Conn& operator=(Conn&& other) noexcept;
  Conn(const Conn&) = delete;
  Conn& operator=(const Conn&) = delete;
  ~Conn();

  // Parameterized query ($1, $2, ... bound as text).
  std::expected<Result, Error> query(const std::string& sql,
                                     const std::vector<std::string>& params = {}) const;

  // Single-value convenience: first row, first column.
  std::expected<std::string, Error> query_value(const std::string& sql,
                                                const std::vector<std::string>& params = {}) const;

  int server_version_num() const;

  // Escape hatch for protocol-level work libpq only exposes directly (COPY
  // FROM STDIN streaming). Ordinary SQL should go through query().
  pg_conn* raw() const { return conn_; }
  ErrorClass error_class() const { return error_class_; }

 private:
  Conn(pg_conn* conn, ErrorClass error_class) : conn_(conn), error_class_(error_class) {}

  pg_conn* conn_ = nullptr;
  ErrorClass error_class_ = ErrorClass::internal;
};

}  // namespace lb::pg
