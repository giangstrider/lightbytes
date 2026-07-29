#include "lb/recon/duckdb_api.hpp"

#include <dlfcn.h>

#include <cstdint>
#include <cstring>

namespace lb::recon {
namespace {

// The slice of duckdb.h this needs, declared here so the build has no
// compile-time dependency on the header being installed.
using duckdb_database = void*;
using duckdb_connection = void*;
struct duckdb_result_raw {
  // Opaque in the versioned C API: the struct is larger than anything declared
  // here, so it is only ever handled through a byte buffer of a generous fixed
  // size and the library's own accessors. Never member-accessed.
  char opaque[512];
};

using fn_open = int (*)(const char*, duckdb_database*);
using fn_close = void (*)(duckdb_database*);
using fn_connect = int (*)(duckdb_database, duckdb_connection*);
using fn_disconnect = void (*)(duckdb_connection*);
using fn_query = int (*)(duckdb_connection, const char*, void*);
using fn_destroy_result = void (*)(void*);
using fn_result_error = const char* (*)(void*);
using fn_column_count = std::uint64_t (*)(void*);
using fn_row_count = std::uint64_t (*)(void*);
using fn_column_name = const char* (*)(void*, std::uint64_t);
using fn_value_varchar = char* (*)(void*, std::uint64_t, std::uint64_t);
using fn_value_is_null = bool (*)(void*, std::uint64_t, std::uint64_t);
using fn_free = void (*)(void*);
using fn_library_version = const char* (*)();

struct Api {
  void* handle = nullptr;
  fn_open open = nullptr;
  fn_close close = nullptr;
  fn_connect connect = nullptr;
  fn_disconnect disconnect = nullptr;
  fn_query query = nullptr;
  fn_destroy_result destroy_result = nullptr;
  fn_result_error result_error = nullptr;
  fn_column_count column_count = nullptr;
  fn_row_count row_count = nullptr;
  fn_column_name column_name = nullptr;
  fn_value_varchar value_varchar = nullptr;
  fn_value_is_null value_is_null = nullptr;
  fn_free free = nullptr;
  fn_library_version library_version = nullptr;
};

const char* const kCandidates[] = {
    "libduckdb.dylib", "libduckdb.so", "libduckdb.so.1",
    "/opt/homebrew/lib/libduckdb.dylib", "/usr/local/lib/libduckdb.dylib",
    "/usr/lib/libduckdb.so", "/usr/local/lib/libduckdb.so",
};

Api& api() {
  static Api a;
  static bool tried = false;
  if (tried) return a;
  tried = true;
  for (const char* name : kCandidates) {
    a.handle = ::dlopen(name, RTLD_LAZY | RTLD_LOCAL);
    if (a.handle != nullptr) break;
  }
  if (a.handle == nullptr) return a;

  const auto sym = [&](const char* n) { return ::dlsym(a.handle, n); };
  a.open = reinterpret_cast<fn_open>(sym("duckdb_open"));
  a.close = reinterpret_cast<fn_close>(sym("duckdb_close"));
  a.connect = reinterpret_cast<fn_connect>(sym("duckdb_connect"));
  a.disconnect = reinterpret_cast<fn_disconnect>(sym("duckdb_disconnect"));
  a.query = reinterpret_cast<fn_query>(sym("duckdb_query"));
  a.destroy_result = reinterpret_cast<fn_destroy_result>(sym("duckdb_destroy_result"));
  a.result_error = reinterpret_cast<fn_result_error>(sym("duckdb_result_error"));
  a.column_count = reinterpret_cast<fn_column_count>(sym("duckdb_column_count"));
  a.row_count = reinterpret_cast<fn_row_count>(sym("duckdb_row_count"));
  a.column_name = reinterpret_cast<fn_column_name>(sym("duckdb_column_name"));
  a.value_varchar = reinterpret_cast<fn_value_varchar>(sym("duckdb_value_varchar"));
  a.value_is_null = reinterpret_cast<fn_value_is_null>(sym("duckdb_value_is_null"));
  a.free = reinterpret_cast<fn_free>(sym("duckdb_free"));
  a.library_version = reinterpret_cast<fn_library_version>(sym("duckdb_library_version"));

  // A partial load is worse than none: it would fail at the first call with a
  // null dereference rather than a message anyone can act on.
  if (a.open == nullptr || a.connect == nullptr || a.query == nullptr ||
      a.value_varchar == nullptr || a.column_count == nullptr || a.row_count == nullptr ||
      a.column_name == nullptr || a.value_is_null == nullptr || a.free == nullptr) {
    ::dlclose(a.handle);
    a.handle = nullptr;
  }
  return a;
}

Error unavailable() {
  return Error{ErrorClass::config,
               "this endpoint needs DuckDB, and libduckdb could not be loaded. Install it "
               "(brew install duckdb, or apt install libduckdb-dev) and make sure the shared "
               "library is on the loader path. Note that a fully static musl build cannot "
               "dlopen anything, so it supports only the built-in csv and tsv formats"};
}

}  // namespace

struct DuckDb::Impl {
  duckdb_database db = nullptr;
  duckdb_connection con = nullptr;
};

bool DuckDb::available() { return api().handle != nullptr; }

std::expected<DuckDb, Error> DuckDb::open() {
  Api& a = api();
  if (a.handle == nullptr) return std::unexpected(unavailable());

  auto* impl = new Impl();
  if (a.open(nullptr, &impl->db) != 0) {
    delete impl;
    return std::unexpected(Error{ErrorClass::internal, "duckdb_open failed"});
  }
  if (a.connect(impl->db, &impl->con) != 0) {
    a.close(&impl->db);
    delete impl;
    return std::unexpected(Error{ErrorClass::internal, "duckdb_connect failed"});
  }
  DuckDb d;
  d.impl_ = impl;
  return d;
}

DuckDb::DuckDb(DuckDb&& o) noexcept : impl_(o.impl_) { o.impl_ = nullptr; }

DuckDb& DuckDb::operator=(DuckDb&& o) noexcept {
  if (this != &o) {
    this->~DuckDb();
    impl_ = o.impl_;
    o.impl_ = nullptr;
  }
  return *this;
}

DuckDb::~DuckDb() {
  if (impl_ == nullptr) return;
  Api& a = api();
  if (impl_->con != nullptr && a.disconnect != nullptr) a.disconnect(&impl_->con);
  if (impl_->db != nullptr && a.close != nullptr) a.close(&impl_->db);
  delete impl_;
  impl_ = nullptr;
}

std::string DuckDb::version() const {
  Api& a = api();
  return a.library_version != nullptr ? a.library_version() : "unknown";
}

std::expected<DuckDb::Rows, Error> DuckDb::query(const std::string& sql) const {
  Api& a = api();
  if (impl_ == nullptr || a.handle == nullptr) return std::unexpected(unavailable());

  duckdb_result_raw res{};
  const int rc = a.query(impl_->con, sql.c_str(), &res);
  if (rc != 0) {
    std::string msg = "duckdb rejected a statement";
    if (a.result_error != nullptr) {
      if (const char* e = a.result_error(&res); e != nullptr) msg += ": " + std::string(e);
    }
    if (a.destroy_result != nullptr) a.destroy_result(&res);
    return std::unexpected(Error{ErrorClass::config, msg});
  }

  Rows out;
  const std::uint64_t cols = a.column_count(&res);
  const std::uint64_t rows = a.row_count(&res);
  for (std::uint64_t c = 0; c < cols; ++c) {
    const char* n = a.column_name(&res, c);
    out.columns.emplace_back(n != nullptr ? n : "");
  }
  out.rows.reserve(rows);
  for (std::uint64_t r = 0; r < rows; ++r) {
    std::vector<std::optional<std::string>> row;
    row.reserve(cols);
    for (std::uint64_t c = 0; c < cols; ++c) {
      if (a.value_is_null(&res, c, r)) {
        row.emplace_back(std::nullopt);
        continue;
      }
      char* v = a.value_varchar(&res, c, r);
      row.emplace_back(v != nullptr ? std::string(v) : std::string());
      if (v != nullptr) a.free(v);
    }
    out.rows.push_back(std::move(row));
  }
  if (a.destroy_result != nullptr) a.destroy_result(&res);
  return out;
}

std::string duckdb_iceberg_scan(const std::string& uri) {
  std::string quoted = "'";
  for (const char c : uri) {
    if (c == '\'') quoted.push_back('\'');
    quoted.push_back(c);
  }
  quoted += "'";
  // allow_moved_paths lets a table read after its files were relocated — a MinIO
  // fixture and a production bucket rarely share a path, and refusing on that
  // would make the endpoint useless for exactly the checking it exists to do.
  return "iceberg_scan(" + quoted + ", allow_moved_paths = true)";
}

std::vector<std::string> duckdb_s3_setup(const std::string& region, const std::string& endpoint,
                                         const std::string& key, const std::string& secret,
                                         const std::string& token, bool path_style) {
  std::vector<std::string> out = {"INSTALL httpfs", "LOAD httpfs", "INSTALL iceberg",
                                  "LOAD iceberg"};
  // No credentials configured means DuckDB's own resolution — environment,
  // ~/.aws — which is what a caller relying on an instance role expects.
  if (key.empty() && secret.empty()) return out;

  const auto lit = [](const std::string& v) {
    std::string s = "'";
    for (const char c : v) {
      if (c == '\'') s.push_back('\'');
      s.push_back(c);
    }
    return s + "'";
  };
  std::string secret_stmt = "CREATE OR REPLACE SECRET lb_recon_s3 (TYPE s3";
  if (!key.empty()) secret_stmt += ", KEY_ID " + lit(key);
  if (!secret.empty()) secret_stmt += ", SECRET " + lit(secret);
  if (!token.empty()) secret_stmt += ", SESSION_TOKEN " + lit(token);
  if (!region.empty()) secret_stmt += ", REGION " + lit(region);
  if (!endpoint.empty()) {
    // DuckDB wants the endpoint without a scheme, and told separately whether to
    // speak plain HTTP — a MinIO fixture is almost always http on a bare host.
    std::string host = endpoint;
    bool ssl = true;
    for (const char* p : {"http://", "https://"}) {
      if (host.rfind(p, 0) == 0) {
        ssl = std::string(p) == "https://";
        host = host.substr(std::string(p).size());
        break;
      }
    }
    while (!host.empty() && host.back() == '/') host.pop_back();
    secret_stmt += ", ENDPOINT " + lit(host);
    secret_stmt += std::string(", USE_SSL ") + (ssl ? "true" : "false");
  }
  if (path_style) secret_stmt += ", URL_STYLE 'path'";
  secret_stmt += ")";
  out.push_back(secret_stmt);
  return out;
}

std::expected<std::string, Error> duckdb_table_function(const std::string& path) {
  const auto ends = [&](const char* s) { return path.size() > std::strlen(s) && path.ends_with(s); };
  std::string quoted = "'";
  for (const char c : path) {
    if (c == '\'') quoted.push_back('\'');
    quoted.push_back(c);
  }
  quoted += "'";

  // An Iceberg table is a directory, not a file, so it is routed by scheme
  // rather than extension — see `duckdb_iceberg_scan`.
  if (ends(".parquet")) return "read_parquet(" + quoted + ")";
  // allow_quoted_nulls=false is not a preference. DuckDB defaults it TRUE, which
  // reads a quoted empty field as NULL — collapsing the one distinction a CSV
  // can express and recon exists to preserve, and making the same file read
  // differently through DuckDB than through the built-in reader. It cost 80
  // phantom differences the first time this ran.
  if (ends(".csv") || ends(".csv.gz")) {
    return "read_csv_auto(" + quoted + ", allow_quoted_nulls=false)";
  }
  if (ends(".tsv")) {
    return "read_csv_auto(" + quoted + ", delim='\\t', allow_quoted_nulls=false)";
  }
  if (ends(".json") || ends(".ndjson") || ends(".jsonl")) return "read_json_auto(" + quoted + ")";
  // The excel extension is autoloaded from extensions.duckdb.org unless the
  // build bundled it, which is why an offline host may see this fail at query
  // time rather than here. Named in the design rather than discovered.
  if (ends(".xlsx")) return "read_xlsx(" + quoted + ")";
  return std::unexpected(Error{
      ErrorClass::config,
      "no reader for '" + path +
          "'; recognised extensions are .parquet, .csv, .tsv, .json, .ndjson and .xlsx"});
}

}  // namespace lb::recon
